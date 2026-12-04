package runkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/protobuf/envelopepb"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/aggregate"
	"github.com/dogmatiq/runkit/internal/x/xmessage"
	"github.com/dogmatiq/runkit/internal/x/xslog"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ErrAggregateInstanceExists is returned by [Engine.ImportAggregateInstance]
// when the aggregate instance already has events.
var ErrAggregateInstanceExists = errors.New("aggregate instance already exists")

// ImportAggregateInstance records the history of an aggregate instance that
// existed outside the engine.
//
// This method is experimental. It may change or be removed in a later release.
//
// It calls fn with a new aggregate root, from the aggregate's New() method, and
// a scope through which fn records the instance's events. When fn returns, it
// records the events and a snapshot of the root in one transaction. If fn
// returns an error, or doesn't record any events, it records nothing.
//
// It returns an error that wraps [ErrAggregateInstanceExists] if the instance
// already has events, including events that an earlier call imported.
//
// Handlers receive the imported events as they receive any other event, on
// every engine. That includes process handlers that are already running, which
// act on the events as if they were new.
//
// Nothing guarantees that the engine performs its other work well while an
// import runs. The import holds one database transaction open until it has
// recorded every event, so a long history can delay other work in the engine.
//
// aggregateName is the name in the aggregate's identity. R is the aggregate's
// root type.
func (e *Engine) ImportAggregateInstance[R dogma.AggregateRoot](
	ctx context.Context,
	aggregateName string,
	instanceID string,
	fn func(R, AggregateImportScope[R]) error,
) error {
	if err := e.waitUntilReady(ctx); err != nil {
		return err
	}

	handlerConfig, _ := e.appConfig.HandlerByName(aggregateName)
	aggregateConfig, ok := handlerConfig.(*config.Aggregate)
	if !ok {
		return fmt.Errorf("the application has no aggregate named %q", aggregateName)
	}

	if instanceID == "" {
		return errors.New("aggregate instance ID must not be empty")
	}

	root, ok := aggregateConfig.Interface().New().(R)
	if !ok {
		return fmt.Errorf(
			"the root of the %q aggregate is not a %s",
			aggregateName,
			reflect.TypeFor[R](),
		)
	}

	handlerLogger := e.newLoggerForHandler(aggregateConfig)

	source := envelopepb.NewSourceBuilder().
		WithApplication(e.appConfig.Identity()).
		WithHandler(aggregateConfig.Identity()).
		WithInstanceId(instanceID).
		Build()

	instanceLogger := handlerLogger.With(
		slog.Group(
			"aggregate_instance",
			slog.String("id", instanceID),
		),
	)

	scope := &aggregateImportScope{
		source:     source,
		root:       root,
		eventTypes: e.outboundMessageTypesForHandler(aggregateConfig),
		appLogger:  instanceLogger,
	}

	if err := fn(root, scope); err != nil {
		return fmt.Errorf(
			"unable to import instance %q of the %q aggregate: %w",
			instanceID,
			aggregateName,
			err,
		)
	}

	if err := aggregate.ImportInstance(
		ctx,
		handlerLogger,
		e.db,
		aggregateConfig.Identity(),
		instanceID,
		scope.Envelopes,
		root,
	); err != nil {
		if errors.Is(err, aggregate.ErrInstanceExists) {
			err = ErrAggregateInstanceExists
		}

		return fmt.Errorf(
			"unable to import instance %q of the %q aggregate: %w",
			instanceID,
			aggregateName,
			err,
		)
	}

	return nil
}

// AggregateImportScope represents the context within which
// [Engine.ImportAggregateInstance] imports the history of an aggregate
// instance.
//
// R is the application-defined [dogma.AggregateRoot] type for the instance's
// handler.
type AggregateImportScope[R dogma.AggregateRoot] interface {
	// InstanceID returns the ID of the aggregate instance being imported.
	InstanceID() string

	// RecordEvent records e as one of the instance's events. Handlers see now
	// as the time at which e was recorded.
	//
	// Call it once for each event in the instance's history, in the order in
	// which the events occurred. It applies e to the aggregate root
	// immediately.
	//
	// It panics if the handler isn't configured to record events of e's type,
	// if e is invalid, or if e can't be marshaled.
	RecordEvent(now time.Time, e dogma.Event)

	// Log records an informational message using [fmt.Printf]-style
	// formatting.
	Log(format string, args ...any)
}

// aggregateImportScope implements [AggregateImportScope].
type aggregateImportScope struct {
	// Envelopes are the envelopes of the events recorded through the scope, in
	// the order in which they were recorded.
	Envelopes []*envelopepb.Envelope

	// source is the source of each event: the application, the aggregate
	// handler and the instance being imported.
	source *envelopepb.Source

	// root is the aggregate root to which each event is applied.
	root dogma.AggregateRoot

	// eventTypes is the set of event types that the handler records.
	eventTypes map[reflect.Type]struct{}

	// appLogger is the target for the log messages about the instance.
	appLogger *slog.Logger
}

func (s *aggregateImportScope) InstanceID() string {
	return s.source.GetInstanceId()
}

func (s *aggregateImportScope) RecordEvent(now time.Time, e dogma.Event) {
	if _, ok := s.eventTypes[reflect.TypeOf(e)]; !ok {
		panic(fmt.Sprintf("this handler is not configured to record events of type %T", e))
	}

	env := s.pack(now, e)

	if err := e.Validate(
		xmessage.ValidationScope{
			IsNewMessage: true,
			Envelope:     env,
		},
	); err != nil {
		panic(fmt.Sprintf("event of type %T is invalid: %s", e, err))
	}

	s.root.ApplyEvent(e)
	s.Envelopes = append(s.Envelopes, env)

	s.appLogger.Info(
		e.MessageDescription(),
		xslog.Envelope("event", env),
	)
}

func (s *aggregateImportScope) Log(format string, args ...any) {
	s.appLogger.Info(fmt.Sprintf(format, args...))
}

// pack returns an envelope containing e, recorded at the given time.
//
// No message caused the event. The event's message ID is therefore also its
// causation ID and its correlation ID.
func (s *aggregateImportScope) pack(now time.Time, e dogma.Event) *envelopepb.Envelope {
	mt, ok := dogma.RegisteredMessageTypeOf(e)
	if !ok {
		panic(fmt.Sprintf("%T is not a registered message type", e))
	}

	data, err := e.MarshalBinary()
	if err != nil {
		panic(fmt.Sprintf("unable to marshal %T: %s", e, err))
	}

	id := uuidpb.Generate()
	typeID := uuidpb.MustParse(mt.ID())
	createdAt := timestamppb.New(now)

	header := envelopepb.NewHeaderBuilder().
		WithCausationId(id).
		WithCorrelationId(id).
		WithSource(s.source).
		Build()

	message := envelopepb.NewMessageBuilder().
		WithTypeId(typeID).
		WithDescription(e.MessageDescription()).
		WithData(data).
		Build()

	body := envelopepb.NewBodyBuilder().
		WithMessageId(id).
		WithCreatedAt(createdAt).
		WithMessage(message).
		Build()

	env := envelopepb.NewEnvelopeBuilder().
		WithHeader(header).
		WithBody(body).
		Build()

	if err := env.Validate(); err != nil {
		panic(fmt.Sprintf("invalid envelope for %T: %s", e, err))
	}

	return env
}
