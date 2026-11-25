package runkit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"time"
	"uuid"

	"github.com/dogmatiq/cosyne"
	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/enginekit/envelope"
	"github.com/dogmatiq/protobuf/configpb"
	"github.com/dogmatiq/runkit/internal/cluster"
	"github.com/dogmatiq/runkit/internal/commandexecutor"
	"github.com/dogmatiq/runkit/internal/contexthook"
	"github.com/dogmatiq/runkit/internal/eventstream"
	"github.com/dogmatiq/runkit/internal/eventstream/source"
	"github.com/dogmatiq/runkit/internal/failure"
	"github.com/dogmatiq/runkit/internal/grpcserver"
	"github.com/dogmatiq/runkit/internal/grpcserver/metrics"
	"github.com/dogmatiq/runkit/internal/messagequeue"
	"github.com/dogmatiq/runkit/internal/remoteengine"
	"github.com/dogmatiq/runkit/internal/schema"
	"github.com/dogmatiq/runkit/internal/x/xconfig"
	"github.com/dogmatiq/runkit/internal/x/xslog"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/jackc/pgx/v5/stdlib"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

const (
	// joinClusterTimeout is the maximum time given to join the cluster that
	// uses the database when the engine starts.
	joinClusterTimeout = 15 * time.Second

	// schemaLockTimeout is the longest that a step of a schema migration waits
	// for a lock while engines may be running.
	schemaLockTimeout = 5 * time.Second

	// schemaStatementTimeout is the longest that a statement of a schema
	// migration's transaction runs while engines may be running.
	schemaStatementTimeout = 30 * time.Second

	// heartbeatInterval is the time between the heartbeats that each engine
	// sends to the others in the cluster.
	heartbeatInterval = 1 * time.Second

	// heartbeatTimeout is the amount of time an engine can go without sending
	// a heartbeat before the others consider it offline.
	heartbeatTimeout = 5 * heartbeatInterval

	// connectionMaxIdleTime is how long a database connection can sit idle in
	// the pool before the pool closes it.
	//
	// The pool keeps every idle connection until then, so this is what shrinks
	// the pool after a burst of work. A burst that begins within this time of
	// the previous one reuses its connections. It is short enough that an
	// unusually large burst doesn't keep its connections open for long.
	//
	// The value is a judgment. It isn't derived from the engine's options,
	// because the bursts that open many connections come from the application's
	// commands and events, and no option says how far apart those bursts are.
	connectionMaxIdleTime = 1 * time.Minute

	// metricsMinInterval is the shortest time between the starts of two
	// measurements of the same group of the engine's metrics, while a client is
	// watching them.
	metricsMinInterval = time.Second

	// metricsMaxDutyCycle is the largest fraction of the time during which the
	// engine measures a group of its metrics, while a client is watching them.
	metricsMaxDutyCycle = 0.1

	// eventStreamCacheSize is the number of recent events cached per event
	// stream for delivery to consumers that are keeping up with the stream.
	eventStreamCacheSize = 100

	// eventStreamSegmentSize is the maximum number of events in one segment
	// read from the database.
	eventStreamSegmentSize = 100

	// eventStreamBufferSize is the number of segments that [source.Local]
	// buffers for each call to [source.Local.Watch]. A call that falls further
	// behind ends with [source.ErrNotContiguous].
	eventStreamBufferSize = 100

	// eventStreamMaxSegmentBytes is the maximum combined size, in bytes, of the
	// events in each segment that the gRPC server sends to a remote engine. If
	// a single event is larger than this, it is sent on its own. It is well
	// under the 4 MiB message size that gRPC clients accept by default.
	eventStreamMaxSegmentBytes = 2 << 20
)

// Engine is a Dogma engine backed by a single PostgreSQL database.
//
// It implements [dogma.CommandExecutor].
//
// It must be created with [New]; the zero value is not usable.
type Engine struct {
	// app is the Dogma application to run.
	app dogma.Application

	// db is the database connection to use.
	db *sql.DB

	// nodeID is the unique identifier for this engine instance.
	nodeID uuid.UUID

	// compactInterval is the minimum time between successful projection
	// compactions.
	compactInterval time.Duration

	// compactTimeout is the maximum time a projection is given to compact its
	// data in a single attempt.
	compactTimeout time.Duration

	// handleTimeout is the maximum time an application message handler is
	// given to handle a single message.
	handleTimeout time.Duration

	// routeTimeout is the maximum time an application message handler is
	// given to decide where a message is delivered, or where consumption of an
	// event stream resumes.
	routeTimeout time.Duration

	// messageQueueConcurrency is the maximum number of commands and deadlines
	// that the engine attempts to deliver at once.
	messageQueueConcurrency int

	// messageQueueContentionDelay is how long the engine waits before it
	// attempts to deliver a command or deadline again, if the delivery needs a
	// lock while something else holds it.
	messageQueueContentionDelay time.Duration

	// engineFailurePolicy is how the engine responds to failures of its own
	// work.
	engineFailurePolicy failure.Policy

	// messageQueueDeliveryFailurePolicy is how the engine responds to failures
	// to deliver a command or deadline to its handler.
	messageQueueDeliveryFailurePolicy failure.Policy

	// eventStreamDispatchFailurePolicy is how the engine responds to failures
	// to dispatch events from event streams to process and projection message
	// handlers.
	eventStreamDispatchFailurePolicy failure.Policy

	// projectionCompactionFailurePolicy is how the engine responds to failures
	// of a projection message handler to compact its data.
	projectionCompactionFailurePolicy failure.Policy

	// listenAddress is the address to listen on for gRPC requests from other
	// engines. If it is empty, the engine does not listen for gRPC requests.
	listenAddress string

	// grpcOptions are the options used to create the engine's gRPC server.
	grpcOptions []grpc.ServerOption

	// remoteEngineDiscoverers are the discoverers that the engine uses to find
	// remote engines.
	remoteEngineDiscoverers []RemoteEngineDiscoverer

	// engineLogger is the target for the engine's own log records.
	engineLogger *slog.Logger

	// appLogger is the target for the application's log records.
	appLogger *slog.Logger

	// ready is a latch that is set when the engine is ready to accept commands
	// for execution. It is used to block ExecuteCommand() from proceeding until
	// the engine is ready.
	ready cosyne.Latch

	// stopped is a latch that is set when Run() returns.
	stopped cosyne.Latch

	// listenAddr is the address the engine is listening on for gRPC requests
	// from other engines. If the engine listens for gRPC requests, it is
	// populated before the ready latch is set; otherwise, it is nil.
	listenAddr net.Addr

	// appConfig is the application configuration derived from e.app.
	appConfig *config.Application

	// appConfigPB is appConfig in the protobuf form that gRPC clients receive.
	appConfigPB *configpb.Application

	// clusterID is the ID of the cluster that this engine's node belongs to.
	clusterID uuid.UUID

	// node represents this engine's node in the cluster.
	node *cluster.Node

	// queues keeps track of which queues have messages.
	queues *messagequeue.Catalog

	// queueRouter chooses the queue for each new message.
	queueRouter *messagequeue.Router

	// queueSinks maps the ID of each command and deadline type to the sink for
	// messages of that type.
	queueSinks map[uuid.UUID]messagequeue.Sink

	// eventStreams is the catalog from which event streams are consumed.
	eventStreams *eventstream.Catalog

	// packer is used to pack messages into envelopes for persistence.
	packer *envelope.Packer

	// commandExecutor executes the commands passed to [Engine.ExecuteCommand].
	commandExecutor *commandexecutor.Executor

	// group runs the engine's components. If any of them fails, the others are
	// stopped.
	group *errgroup.Group
}

// New returns a new engine that runs the given application.
//
// db must use the [pgx] driver. New panics if db is nil or uses any other
// driver.
//
// [Engine.Run] replaces the database's limits on open and idle connections. It
// removes the limit on open connections, and retains idle connections so that
// the engine reuses them, closing each one after a minute without use.
//
// [pgx]: https://pkg.go.dev/github.com/jackc/pgx/v5/stdlib
func New(
	app dogma.Application,
	db *sql.DB,
	options ...EngineOption,
) *Engine {
	if db == nil {
		panic("database must not be nil")
	}

	if _, ok := db.Driver().(*stdlib.Driver); !ok {
		panic(fmt.Sprintf(
			"database must use the pgx driver (github.com/jackc/pgx/v5/stdlib), got %T",
			db.Driver(),
		))
	}

	e := &Engine{
		app:             app,
		db:              db,
		nodeID:          uuid.New(),
		compactInterval: DefaultProjectionCompactInterval(),
		compactTimeout:  DefaultProjectionCompactTimeout(),
		handleTimeout:   DefaultHandleTimeout(),
		routeTimeout:    DefaultRouteTimeout(),

		messageQueueConcurrency:     DefaultMessageQueueConcurrency(),
		messageQueueContentionDelay: DefaultMessageQueueContentionDelay(),

		engineFailurePolicy:               DefaultFailurePolicy(),
		messageQueueDeliveryFailurePolicy: DefaultFailurePolicy(),
		eventStreamDispatchFailurePolicy:  DefaultFailurePolicy(),
		projectionCompactionFailurePolicy: DefaultFailurePolicy(),

		engineLogger: slog.Default(),
		appLogger:    slog.Default(),

		queueSinks: map[uuid.UUID]messagequeue.Sink{},
	}

	for _, option := range options {
		option(e)
	}

	return e
}

// Run runs the engine until ctx is canceled or the engine is unable to
// continue.
//
// It first applies the engine's database schema, as [ApplySchemaOnline] does,
// then starts the engine.
//
// If applying the schema fails, and the engine can't run on the schema as it
// is, Run returns the error. If the engine can run on it, Run logs the failure
// and starts the engine anyway.
//
// It must be called at most once.
func (e *Engine) Run(ctx context.Context) error {
	defer e.stopped.Set()

	// There is no limit on open connections. Each message queue delivery
	// attempt holds a connection until its handler returns, so a limit would
	// let attempts starve the engine's other work. The heartbeat in particular
	// must not wait for an attempt to finish, or the node is considered
	// offline.
	e.db.SetMaxOpenConns(0)

	// There is no limit on idle connections either, so the pool keeps as many
	// connections as the engine has used at once, instead of closing them and
	// opening new ones for the next burst of work. How many the engine uses at
	// once depends on values that it can't know when it starts, such as the
	// number of event streams. The pool shrinks only when a connection has
	// been idle for [connectionMaxIdleTime].
	//
	// A limit of zero or less retains no idle connections, so the largest limit
	// stands for "no limit".
	e.db.SetMaxIdleConns(math.MaxInt)
	e.db.SetConnMaxIdleTime(connectionMaxIdleTime)

	var err error

	e.appConfig, e.appConfigPB, err = xconfig.FromApplication(e.app)
	if err != nil {
		return fmt.Errorf("invalid application configuration: %w", err)
	}

	e.engineLogger = e.engineLogger.With(
		xslog.UUID("node_id", e.nodeID),
		xslog.Identity("application", e.appConfig.Identity()),
		slog.String("layer", "engine"),
	)

	e.appLogger = e.appLogger.With(
		xslog.UUID("node_id", e.nodeID),
		xslog.Identity("application", e.appConfig.Identity()),
		slog.String("layer", "application"),
	)

	if err := e.applySchema(ctx); err != nil {
		return err
	}

	if err := e.joinCluster(ctx); err != nil {
		return err
	}

	e.packer = &envelope.Packer{
		Application: e.appConfig.Identity(),
	}

	e.queueRouter = &messagequeue.Router{
		NodeID:          e.nodeID,
		CommandHandlers: commandHandlersForQueueRouter(e.appConfig),
	}

	e.node = &cluster.Node{
		DB:                  e.db,
		ID:                  e.nodeID,
		HeartbeatInterval:   heartbeatInterval,
		HeartbeatTimeout:    heartbeatTimeout,
		EngineFailurePolicy: e.engineFailurePolicy,
		EngineLogger:        e.engineLogger,
	}

	contexthook.Invoke(ctx, contexthook.Node{
		Node: e.node,
	})

	e.commandExecutor = &commandexecutor.Executor{
		DB:            e.db,
		Node:          e.node,
		EngineStopped: e.stopped.Chan(),
		Packer:        e.packer,
		QueueRouter:   e.queueRouter,
		CommandTypes:  executableCommandTypes(e.appConfig),
		EngineLogger:  e.engineLogger,
		AppLogger:     e.appLogger,
	}

	e.queues = &messagequeue.Catalog{
		DB:                  e.db,
		Node:                e.node,
		EngineFailurePolicy: e.engineFailurePolicy,
		EngineLogger:        e.engineLogger,
	}

	e.eventStreams = &eventstream.Catalog{
		CacheSize:           eventStreamCacheSize,
		EngineFailurePolicy: e.engineFailurePolicy,
		EngineLogger:        e.engineLogger,
	}

	localEventStreams := &source.Local{
		DB:                  e.db,
		Node:                e.node,
		SegmentSize:         eventStreamSegmentSize,
		BufferSize:          eventStreamBufferSize,
		EngineFailurePolicy: e.engineFailurePolicy,
		EngineLogger:        e.engineLogger,
	}

	var server *grpcserver.Server

	if e.listenAddress != "" {
		server = &grpcserver.Server{
			ListenAddress: e.listenAddress,
			EventStreamConsumerAPI: &grpcserver.EventStreamConsumerService{
				// The server provides only the application's own streams, so
				// that it never relays events recorded by a remote engine's
				// application.
				EventStreams:    localEventStreams,
				MaxSegmentBytes: eventStreamMaxSegmentBytes,
			},
			MetricsAPI: &grpcserver.MetricsService{
				ClusterGroups: metrics.ClusterGroups(
					e.db,
					commandHandlerKeys(e.queueRouter.CommandHandlers),
				),
				NodeID:              e.nodeID,
				ClusterID:           e.clusterID,
				Application:         e.appConfigPB,
				MinInterval:         metricsMinInterval,
				MaxDutyCycle:        metricsMaxDutyCycle,
				EngineFailurePolicy: e.engineFailurePolicy,
				EngineLogger:        e.engineLogger,
			},
			Options:             e.grpcOptions,
			EngineFailurePolicy: e.engineFailurePolicy,
			EngineLogger:        e.engineLogger,
		}
	}

	e.group, ctx = errgroup.WithContext(ctx)

	e.group.Go(func() error {
		return e.node.Run(ctx)
	})

	e.group.Go(func() error {
		return e.queues.Run(ctx)
	})

	eventTypeIDs := consumedEventTypeIDs(e.appConfig)

	// The application's own streams are watched only if the catalog consumes
	// them for projections or processes, or the gRPC server serves them remotely.
	if !eventTypeIDs.IsEmpty() || server != nil {
		e.group.Go(func() error {
			return localEventStreams.Run(ctx)
		})
	}

	// Watch local streams if any enabled projection or process consumes events.
	if !eventTypeIDs.IsEmpty() {
		e.group.Go(func() error {
			return e.eventStreams.Watch(ctx, localEventStreams, eventTypeIDs.R())
		})
	}

	for _, d := range e.remoteEngineDiscoverers {
		connector := &remoteengine.Connector{
			EventStreams:        e.eventStreams,
			Discover:            d,
			EventTypeIDs:        eventTypeIDs.R(),
			EngineFailurePolicy: e.engineFailurePolicy,
			EngineLogger:        e.engineLogger,
		}

		e.group.Go(func() error {
			return connector.Run(ctx)
		})
	}

	for _, handlerConfig := range e.appConfig.Handlers() {
		if !handlerConfig.IsDisabled() {
			e.runHandler(ctx, handlerConfig)
		}
	}

	queueConsumer := &messagequeue.Consumer{
		DB:                    e.db,
		Node:                  e.node,
		Queues:                e.queues,
		Sinks:                 e.queueSinks,
		SerialQueueIDs:        e.queueRouter.SerialQueueIDs(),
		ConcurrencyLimit:      e.messageQueueConcurrency,
		ContentionDelay:       e.messageQueueContentionDelay,
		EngineFailurePolicy:   e.engineFailurePolicy,
		DeliveryFailurePolicy: e.messageQueueDeliveryFailurePolicy,
		EngineLogger:          e.engineLogger,
		AppLogger:             e.appLogger,
	}

	e.group.Go(func() error {
		return queueConsumer.Run(ctx)
	})

	if server == nil {
		e.ready.Set()

		e.engineLogger.InfoContext(ctx, "engine started")
	} else {
		e.group.Go(func() error {
			return server.Run(ctx)
		})

		// The engine is not ready until it is listening for gRPC requests. If
		// the server failed to listen, ctx is canceled and the failure is
		// reported by the group.
		if addr, err := server.ListenAddr(ctx); err == nil {
			e.listenAddr = addr
			e.ready.Set()

			e.engineLogger.InfoContext(
				ctx,
				"engine started",
				slog.String("grpc_listen_address", addr.String()),
			)
		}
	}

	err = e.group.Wait()

	// A canceled context is how the engine is asked to stop, so it isn't
	// reported as the reason it stopped.
	var attrs []slog.Attr
	if !errors.Is(err, ctx.Err()) {
		attrs = append(attrs, xslog.Error(err))
	}

	// The context may already be canceled, but the record must still be
	// written.
	e.engineLogger.LogAttrs(
		context.WithoutCancel(ctx),
		slog.LevelInfo,
		"engine stopped",
		attrs...,
	)

	return err
}

// joinCluster joins the cluster that uses the database, and records the
// cluster's ID in e.clusterID.
//
// It returns an error if the cluster runs a different application.
func (e *Engine) joinCluster(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, joinClusterTimeout)
	defer cancel()

	id, err := cluster.Join(ctx, e.db, e.appConfig.Identity())
	if err != nil {
		return fmt.Errorf("unable to join the cluster: %w", err)
	}

	e.clusterID = id

	return nil
}

// applySchema creates or upgrades the engine's database schema, as
// [ApplySchemaOnline] does, before the engine starts.
//
// If the upgrade fails, but the engine can run on the existing schema,
// applySchema logs the failure and returns nil. Otherwise, it tries again, with
// a backoff, after an upgrade step that times out waiting for a lock, because
// another engine's transaction is probably holding it.
func (e *Engine) applySchema(ctx context.Context) error {
	var streak failure.Streak

	for {
		err := schema.Apply(
			ctx,
			e.db,
			false,
			schemaLockTimeout,
			schemaStatementTimeout,
		)
		if err == nil {
			streak.End(ctx, "apply the database schema", e.engineLogger)
			return nil
		}

		if ctx.Err() != nil {
			return err
		}

		if failed, ok := errors.AsType[schema.UpgradeFailedError](err); ok {
			if failed.Required.CanRunOn(failed.Current) {
				e.engineLogger.ErrorContext(
					ctx,
					"unable to upgrade the database schema, running on its current schema version instead",
					slog.String("schema_version", failed.Current.String()),
					slog.String("required_schema_version", failed.Required.String()),
					xslog.Error(err),
				)
				return nil
			}
		}

		if !xsql.IsLockNotAvailableError(ctx, err) {
			return err
		}

		nextAttemptAt := streak.Extend(
			ctx,
			"apply the database schema",
			e.engineFailurePolicy,
			e.engineLogger,
			err,
		)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(nextAttemptAt)):
		}
	}
}

// Ready returns a channel that is closed when the engine is ready to accept
// commands for execution.
//
// It is exposed as an operational signal. For example, to signal readiness to a
// load balancer. It is not an error to attempt command execution before the
// engine is ready.
func (e *Engine) Ready() <-chan struct{} {
	return e.ready.Chan()
}

// ListenAddr returns the address that the engine is listening on for gRPC
// requests from other engines.
//
// It returns an error immediately if the engine was created without
// [WithListenAddress]. Otherwise, it blocks until the engine is ready. It
// returns an error if ctx is canceled before then, or if the engine has
// stopped.
func (e *Engine) ListenAddr(ctx context.Context) (net.Addr, error) {
	if e.listenAddress == "" {
		return nil, errors.New("engine does not listen for gRPC requests")
	}

	if err := e.waitUntilReady(ctx); err != nil {
		return nil, err
	}
	return e.listenAddr, nil
}

// ExecuteCommand submits a [Command] for execution.
//
// It returns once the engine has taken ownership of the command. By
// default, it doesn't wait for handling to finish.
//
// See [dogma.CommandExecutor] for more details.
func (e *Engine) ExecuteCommand(
	ctx context.Context,
	command dogma.Command,
	options ...dogma.ExecuteCommandOption,
) error {
	// A context that is already done gets its own error without any other
	// work. Otherwise, waitUntilReady could choose the ready latch, and the
	// call would pack, validate and try to enqueue the command before failing.
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := e.waitUntilReady(ctx); err != nil {
		return err
	}

	if err := e.commandExecutor.ExecuteCommand(ctx, command, options...); err != nil {
		// If ctx is done, the call probably failed because ctx ended, such as
		// by interrupting a query, so ctx's error is the reason to report.
		if ctx.Err() != nil {
			return ctx.Err()
		}

		return err
	}

	return nil
}

// waitUntilReady blocks until the engine is ready or ctx is canceled.
//
// It returns an error if the engine has stopped, even if it was ready
// beforehand.
func (e *Engine) waitUntilReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ready.Chan():
	case <-e.stopped.Chan():
	}

	// Once the engine has stopped, both latches are set, and select chooses
	// between ready cases at random. Checking stopped afterwards, rather than
	// before the select, ensures a stopped engine is always reported, even if
	// it stops while waiting.
	if e.stopped.IsSet() {
		return errors.New("engine is not running")
	}

	return nil
}
