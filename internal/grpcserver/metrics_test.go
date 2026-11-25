package grpcserver_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/enginetest/stubs"
	"github.com/dogmatiq/protobuf/configpb"
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/failure"
	. "github.com/dogmatiq/runkit/internal/grpcserver"
	"github.com/dogmatiq/runkit/internal/grpcserver/metrics"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"github.com/dogmatiq/spruce"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMetricsService(t *testing.T) {
	var (
		clusterID   = uuid.New()
		application = configpb.NewApplicationBuilder().
				WithGoType("<application>").
				Build()
	)

	// newClient starts a server that serves a metrics service of the given
	// database, and returns a client of it. The service gives the nodeID in the
	// preamble.
	newClient := func(
		t testing.TB,
		db *sql.DB,
		nodeID uuid.UUID,
		policy failure.Policy,
	) (metricsgrpc.MetricsAPIClient, context.Context) {
		t.Helper()

		server := &Server{
			ListenAddress: ":0",
			MetricsAPI: &MetricsService{
				ClusterGroups:       metrics.ClusterGroups(db, nil),
				NodeID:              nodeID,
				ClusterID:           clusterID,
				Application:         application,
				MinInterval:         time.Hour,
				MaxDutyCycle:        0.1,
				EngineFailurePolicy: policy,
				EngineLogger:        spruce.NewTestLogger(t),
			},
			EngineFailurePolicy: xtesting.FailurePolicy(),
			EngineLogger:        spruce.NewTestLogger(t),
		}

		ctx, cancel := context.WithTimeout(t.Context(), xtesting.WaitTimeout)
		t.Cleanup(cancel)

		go server.Run(ctx)

		addr, err := server.ListenAddr(ctx)
		if err != nil {
			t.Fatal(err)
		}

		return metricsgrpc.NewMetricsAPIClient(
			xtesting.DialGRPCAddr(t, addr.String()),
		), ctx
	}

	t.Run("func WatchClusterMetrics()", func(t *testing.T) {
		t.Run("it sends a preamble that identifies the node and the cluster, gives the application's configuration and lists the cluster's metrics", func(t *testing.T) {
			nodeID := uuid.New()

			client, ctx := newClient(
				t,
				xtesting.NewDatabase(t),
				nodeID,
				xtesting.FailurePolicy(),
			)

			responses := watchClusterMetrics(t, ctx, client)
			preamble := responses.receive().GetPreamble()

			if preamble == nil {
				t.Fatal("expected the first response to be a preamble")
			}

			if got := preamble.GetId().AsStd(); got != nodeID {
				t.Fatalf("unexpected ID: got %s, want %s", got, nodeID)
			}

			if got := preamble.GetClusterId().AsStd(); got != clusterID {
				t.Fatalf("unexpected cluster ID: got %s, want %s", got, clusterID)
			}

			if !proto.Equal(preamble.GetApplication(), application) {
				t.Fatalf("unexpected application: got %v, want %v", preamble.GetApplication(), application)
			}

			want := clusterMetricNames()
			got := slices.Sorted(slices.Values(preamble.GetSupportedMetrics()))
			if !slices.Equal(got, want) {
				t.Fatalf("unexpected supported metrics: got %v, want %v", got, want)
			}
		})

		t.Run("it ends the call with UNAVAILABLE when measuring fails", func(t *testing.T) {
			// Measuring queries the database, so it fails when the database is
			// closed.
			db := xtesting.NewDatabase(t)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// The service publishes the error when the failures reach the
			// threshold for an ERROR, so the threshold is short.
			client, ctx := newClient(
				t,
				db,
				uuid.New(),
				failure.Policy{
					RetryDelay:                   time.Millisecond,
					TransientRetryDelayLimit:     time.Millisecond,
					DeterministicRetryDelayLimit: time.Millisecond,
					ErrorLogThreshold:            time.Millisecond,
				},
			)

			responses := watchClusterMetrics(t, ctx, client)

			// The preamble comes first, and then the call ends.
			responses.receive()

			_, err := responses.Responses.Recv()
			if got, want := status.Code(err), codes.Unavailable; got != want {
				t.Fatalf("unexpected status code: got %s, want %s: %v", got, want, err)
			}
		})
	})

	t.Run("func WatchNodeMetrics()", func(t *testing.T) {
		t.Run("it sends a preamble that lists no metrics, and then waits for the call to end", func(t *testing.T) {
			nodeID := uuid.New()

			client, ctx := newClient(
				t,
				xtesting.NewDatabase(t),
				nodeID,
				xtesting.FailurePolicy(),
			)

			ctx, cancel := context.WithCancel(ctx)
			defer cancel()

			responses, err := client.WatchNodeMetrics(
				ctx,
				metricsgrpc.NewWatchNodeMetricsRequestBuilder().Build(),
			)
			if err != nil {
				t.Fatal(err)
			}

			res, err := responses.Recv()
			if err != nil {
				t.Fatal(err)
			}

			preamble := res.GetPreamble()

			if got := preamble.GetId().AsStd(); got != nodeID {
				t.Fatalf("unexpected ID: got %s, want %s", got, nodeID)
			}

			if got := preamble.GetSupportedMetrics(); len(got) != 0 {
				t.Fatalf("unexpected supported metrics: got %v, want none", got)
			}

			// The call stays open until the client ends it.
			cancel()

			_, err = responses.Recv()
			if got, want := status.Code(err), codes.Canceled; got != want {
				t.Fatalf("unexpected status code: got %s, want %s: %v", got, want, err)
			}
		})
	})
}

func TestMetricsService_preamble(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			client, ctx := newMetricsClient(t, cluster)
			responses := watchClusterMetrics(t, ctx, client)

			preamble := responses.receive().GetPreamble()

			if err := preamble.GetId().Validate(); err != nil {
				t.Fatal(err)
			}

			xtesting.ExpectQueryResult(
				t,
				"the cluster ID is the one that the database stores",
				preamble.GetClusterId().AsStd().String(),
				db,
				`SELECT id
				FROM runkit.cluster`,
			)

			app := preamble.GetApplication()

			if got, want := app.GetIdentity().GetName(), t.Name(); got != want {
				t.Fatalf("unexpected application name: got %q, want %q", got, want)
			}

			if got, want := len(app.GetHandlers()), 1; got != want {
				t.Fatalf("unexpected number of handlers: got %d, want %d", got, want)
			}

			if got, want := app.GetHandlers()[0].GetIdentity().GetName(), "<handler>"; got != want {
				t.Fatalf("unexpected handler name: got %q, want %q", got, want)
			}
		},
		consumerAPIApp(),
	)
}

func TestMetricsService_eventStreamLength(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			client, ctx := newMetricsClient(t, cluster)
			responses := watchClusterMetrics(t, ctx, client)

			// The preamble shows that the call has begun.
			responses.receive()

			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandA1)
			first := responses.expectTotalLength(1)

			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandB1, stubs.CommandC1)
			second := responses.expectTotalLength(3)

			if bytes.Compare(second, first) <= 0 {
				t.Fatalf("the revision of a later measurement is not greater: got %x after %x", second, first)
			}
		},
		consumerAPIApp(),
	)
}

func TestMetricsService_newCallsStartWithTheLatestMeasurements(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			client, ctx := newMetricsClient(t, cluster)

			// While another call is in progress, the service is measuring.
			first := watchClusterMetrics(t, ctx, client)
			first.receive()

			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandA1, stubs.CommandB1)
			first.expectTotalLength(2)

			second := watchClusterMetrics(t, ctx, client)
			second.receive()
			second.expectTotalLength(2)
		},
		consumerAPIApp(),
	)
}

func TestMetricsService_measuresAgainAfterTheLastCallEnds(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			client, _ := newMetricsClient(t, cluster)

			firstCtx, endFirst := context.WithCancel(t.Context())
			defer endFirst()

			first := watchClusterMetrics(t, firstCtx, client)
			first.receive()

			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandA1)
			first.expectTotalLength(1)

			// Ending the only call stops the measuring.
			endFirst()
			first.expectEnd()

			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandB1)

			// A new call starts it again, and begins with the current lengths.
			second := watchClusterMetrics(t, t.Context(), client)
			second.receive()
			second.expectTotalLength(2)
		},
		consumerAPIApp(),
	)
}

func TestMetricsService_queuedCommands(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			client, ctx := newMetricsClient(t, cluster)
			responses := watchClusterMetrics(t, ctx, client)

			preamble := responses.receive().GetPreamble()
			names := preamble.GetSupportedMetrics()
			handlerKey := preamble.GetApplication().GetHandlers()[0].GetIdentity().GetKey().AsStd()

			// The handler fails every command, so the command stays in its queue
			// and is counted as failing.
			xtesting.ExecuteCommand(t, cluster, stubs.CommandA1)

			want := map[string]uint64{
				"dogma.metrics.v1alpha1.HandlerCommandsPending": 1,
				"dogma.metrics.v1alpha1.HandlerCommandsFailing": 1,
			}
			got := map[string]uint64{}

			for {
				match := true
				for name, count := range want {
					match = match && got[name] == count
				}

				if match {
					return
				}

				sample := responses.receive().GetSample()
				if sample == nil {
					continue
				}

				name := names[sample.GetMetricIndex()]
				if _, ok := want[name]; !ok || !bytes.Equal(sample.GetSubject(), handlerKey[:]) {
					continue
				}

				var count uint64

				switch name {
				case "dogma.metrics.v1alpha1.HandlerCommandsPending":
					value := &metricsgrpc.HandlerCommandsPending{}
					if err := proto.Unmarshal(sample.GetValue(), value); err != nil {
						t.Fatal(err)
					}
					count = value.GetCurrentCount()

				case "dogma.metrics.v1alpha1.HandlerCommandsFailing":
					value := &metricsgrpc.HandlerCommandsFailing{}
					if err := proto.Unmarshal(sample.GetValue(), value); err != nil {
						t.Fatal(err)
					}
					count = value.GetCurrentCount()
				}

				got[name] = count
			}
		},
		failingHandlerApp(),
	)
}

// failingHandlerApp returns a handler route for an integration that fails every
// command that it handles.
func failingHandlerApp() dogma.HandlerRoute {
	return dogma.ViaIntegration(
		&stubs.IntegrationMessageHandlerStub{
			ConfigureFunc: func(c dogma.IntegrationConfigurer) {
				c.Identity("<failing>", "7d3a1c52-4b8e-4f60-9a2d-6e1b0c8f5a74")
				c.Routes(
					dogma.HandlesCommand[*stubs.CommandStub[stubs.TypeA]](),
				)
			},
			HandleCommandFunc: func(
				context.Context,
				dogma.IntegrationCommandScope,
				dogma.Command,
			) error {
				return errors.New("<failure>")
			},
		},
	)
}

func TestMetricsService_aggregateInstanceEventStreamBindings(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			client, ctx := newMetricsClient(t, cluster)
			responses := watchClusterMetrics(t, ctx, client)

			// The preamble shows that the call has begun.
			responses.receive()

			// Each command goes to the instance that its content names. A1 and A2
			// create two instances, a second A1 uses the first again, and A3
			// creates a third.
			xtesting.ExecuteCommandsSequentially(
				t,
				cluster,
				db,
				stubs.CommandA1,
				stubs.CommandA2,
			)
			responses.expectTotalBindings(2)

			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandA1)
			xtesting.ExecuteCommandsSequentially(t, cluster, db, stubs.CommandA3)
			responses.expectTotalBindings(3)
		},
		aggregateApp(),
	)
}

// clusterMetricNames returns the full names of the messages of the metrics that
// WatchClusterMetrics reports, sorted.
func clusterMetricNames() []string {
	const prefix = "dogma.metrics.v1alpha1."

	return []string{
		prefix + "AggregateInstanceEventStreamBindings",
		prefix + "EventStreamLength",
		prefix + "HandlerCommandsDue",
		prefix + "HandlerCommandsFailing",
		prefix + "HandlerCommandsPending",
		prefix + "HandlerDeadlinesDue",
		prefix + "HandlerDeadlinesFailing",
		prefix + "HandlerDeadlinesPending",
		prefix + "ProcessInstanceQueueBindings",
		prefix + "QueueCommandsDue",
		prefix + "QueueCommandsFailing",
		prefix + "QueueCommandsPending",
		prefix + "QueueDeadlinesDue",
		prefix + "QueueDeadlinesFailing",
		prefix + "QueueDeadlinesPending",
	}
}

// aggregateApp returns a handler route for an aggregate that records an event
// for each command, in the instance that the command's content names.
func aggregateApp() dogma.HandlerRoute {
	return dogma.ViaAggregate(
		&stubs.AggregateMessageHandlerStub[*stubs.AggregateRootStub]{
			ConfigureFunc: func(c dogma.AggregateConfigurer) {
				c.Identity("<aggregate>", "9b1d7f3e-2c4a-4e58-8a6d-0f3b5c7e9a11")
				c.Routes(
					dogma.HandlesCommand[*stubs.CommandStub[stubs.TypeA]](),
					dogma.RecordsEvent[*stubs.EventStub[stubs.TypeA]](),
				)
			},
			RouteCommandToInstanceFunc: func(m dogma.Command) string {
				return string(m.(*stubs.CommandStub[stubs.TypeA]).Content)
			},
			HandleCommandFunc: func(
				_ *stubs.AggregateRootStub,
				s dogma.AggregateCommandScope[*stubs.AggregateRootStub],
				_ dogma.Command,
			) {
				s.RecordEvent(stubs.EventA1)
			},
		},
	)
}

// newMetricsClient returns a client for the cluster's metrics API, and a
// context that is canceled when the test's wait timeout elapses.
func newMetricsClient(
	t testing.TB,
	cluster *xtesting.Cluster,
) (metricsgrpc.MetricsAPIClient, context.Context) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), xtesting.WaitTimeout)
	t.Cleanup(cancel)

	conn := xtesting.DialGRPC(t, cluster.Nodes()[0])

	return metricsgrpc.NewMetricsAPIClient(conn), ctx
}

// watchClusterMetrics begins watching the cluster's metrics.
func watchClusterMetrics(
	t testing.TB,
	ctx context.Context,
	client metricsgrpc.MetricsAPIClient,
) *metricsReceiver {
	t.Helper()

	responses, err := client.WatchClusterMetrics(
		ctx,
		metricsgrpc.NewWatchClusterMetricsRequestBuilder().Build(),
	)
	if err != nil {
		t.Fatal(err)
	}

	return &metricsReceiver{
		T:         t,
		Responses: responses,
		Lengths:   map[uuid.UUID]uint64{},
		Bindings:  map[bindingKey]uint64{},
		Revisions: map[string][]byte{},
	}
}

// bindingKey identifies the instances that a sample of
// AggregateInstanceEventStreamBindings counts.
type bindingKey struct {
	HandlerKey uuid.UUID
	StreamID   uuid.UUID
}

// metricsReceiver receives the responses of a call to WatchClusterMetrics.
type metricsReceiver struct {
	T         testing.TB
	Responses metricsgrpc.MetricsAPI_WatchClusterMetricsClient

	// Lengths maps each stream to the length in the sample that the call
	// received last for the stream.
	Lengths map[uuid.UUID]uint64

	// Bindings maps each pair of handler and stream to the number of instances
	// in the sample that the call received last for the pair.
	Bindings map[bindingKey]uint64

	// Revisions maps each pair of metric index and subject to the revision of
	// the sample that the call received last for the pair.
	Revisions map[string][]byte
}

// receive returns the next response, and fails the test if the call ends first.
func (r *metricsReceiver) receive() *metricsgrpc.WatchMetricsResponse {
	r.T.Helper()

	res, err := r.Responses.Recv()
	if err != nil {
		r.T.Fatal(err)
	}

	return res
}

// receiveSample receives responses until one is a sample of a metric that the
// receiver tracks, which are the event stream lengths and the aggregate
// bindings, and records its value. It returns the sample's revision.
//
// It fails the test if the sample's subject differs from the subject that its
// value implies, if its value is lower than an earlier sample's value for the
// same subject, or if the revision of any sample or Tombstone that it receives
// is not greater than the revision of the earlier one for the same metric and
// subject.
func (r *metricsReceiver) receiveSample() []byte {
	r.T.Helper()

	for {
		res := r.receive()

		if tombstone := res.GetTombstone(); tombstone != nil {
			r.expectNewerRevision(
				tombstone.GetMetricIndex(),
				tombstone.GetSubject(),
				tombstone.GetRevision(),
			)

			continue
		}

		sample := res.GetSample()
		if sample == nil {
			r.T.Fatal("expected a sample or a tombstone")
		}

		r.expectNewerRevision(
			sample.GetMetricIndex(),
			sample.GetSubject(),
			sample.GetRevision(),
		)

		switch sample.GetMetricIndex() {
		case 0:
			length := &metricsgrpc.EventStreamLength{}
			if err := proto.Unmarshal(sample.GetValue(), length); err != nil {
				r.T.Fatal(err)
			}

			id := length.GetEventStreamId().AsStd()

			if !bytes.Equal(sample.GetSubject(), id[:]) {
				r.T.Fatalf("the subject %x is not the stream's ID %s", sample.GetSubject(), id)
			}

			if length.GetWatermark() < r.Lengths[id] {
				r.T.Fatalf("the length of stream %s fell from %d to %d", id, r.Lengths[id], length.GetWatermark())
			}

			r.Lengths[id] = length.GetWatermark()

		case 1:
			bindings := &metricsgrpc.AggregateInstanceEventStreamBindings{}
			if err := proto.Unmarshal(sample.GetValue(), bindings); err != nil {
				r.T.Fatal(err)
			}

			key := bindingKey{
				bindings.GetHandlerKey().AsStd(),
				bindings.GetEventStreamId().AsStd(),
			}

			subject := slices.Concat(key.HandlerKey[:], key.StreamID[:])

			if !bytes.Equal(sample.GetSubject(), subject) {
				r.T.Fatalf("the subject %x is not the handler's key and the stream's ID %x", sample.GetSubject(), subject)
			}

			if bindings.GetCurrentCount() < r.Bindings[key] {
				r.T.Fatalf("the instances bound fell from %d to %d", r.Bindings[key], bindings.GetCurrentCount())
			}

			r.Bindings[key] = bindings.GetCurrentCount()

		default:
			continue
		}

		return sample.GetRevision()
	}
}

// expectNewerRevision fails the test unless the revision is greater than that of
// the earlier sample or Tombstone for the same metric and subject, and records
// it.
func (r *metricsReceiver) expectNewerRevision(
	metricIndex uint32,
	subject []byte,
	revision []byte,
) {
	r.T.Helper()

	key := string(binary.BigEndian.AppendUint32(nil, metricIndex)) + string(subject)

	if bytes.Compare(revision, r.Revisions[key]) <= 0 {
		r.T.Fatalf(
			"the revision %x is not greater than %x",
			revision,
			r.Revisions[key],
		)
	}

	r.Revisions[key] = revision
}

// expectTotalLength receives samples until the latest length of each stream
// adds up to the given total, and returns the revision of the last sample.
func (r *metricsReceiver) expectTotalLength(total uint64) []byte {
	r.T.Helper()

	var revision []byte

	for {
		var sum uint64
		for _, length := range r.Lengths {
			sum += length
		}

		if sum == total && revision != nil {
			return revision
		}

		if sum > total {
			r.T.Fatalf("the lengths add up to %d, which is more than %d", sum, total)
		}

		revision = r.receiveSample()
	}
}

// expectTotalBindings receives samples until the latest count of instances for
// each pair of handler and stream adds up to the given total.
func (r *metricsReceiver) expectTotalBindings(total uint64) {
	r.T.Helper()

	for {
		var sum uint64
		for _, instances := range r.Bindings {
			sum += instances
		}

		if sum == total {
			return
		}

		if sum > total {
			r.T.Fatalf("the bindings add up to %d, which is more than %d", sum, total)
		}

		r.receiveSample()
	}
}

// expectEnd fails the test unless the call ends.
func (r *metricsReceiver) expectEnd() {
	r.T.Helper()

	for {
		if _, err := r.Responses.Recv(); err != nil {
			return
		}
	}
}
