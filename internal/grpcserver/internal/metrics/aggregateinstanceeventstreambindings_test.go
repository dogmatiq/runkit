package metrics_test

import (
	"context"
	"slices"
	"testing"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestAggregateInstanceEventStreamBindings(t *testing.T) {
	t.Run("it reports the number of instances bound to each event stream of each handler", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		var (
			streamA = xtesting.CreateEventStream(t, db)
			streamB = xtesting.CreateEventStream(t, db)
			handler = uuid.New()
			other   = uuid.New()
		)

		for _, row := range []struct {
			Handler   uuid.UUID
			Stream    uuid.UUID
			Instances int
		}{
			{handler, streamA, 3},
			{handler, streamB, 1},
			{other, streamA, 2},
		} {
			if _, err := db.ExecContext(
				t.Context(),
				`INSERT INTO runkit.aggregate_stream_binding_counts (
					handler_key,
					stream_id,
					instances
				) VALUES ($1, $2, $3)`,
				xsql.UUID(row.Handler),
				xsql.UUID(row.Stream),
				row.Instances,
			); err != nil {
				t.Fatal(err)
			}
		}

		measurement, err := AggregateInstanceEventStreamBindings(db).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		want := map[string]proto.Message{
			string(slices.Concat(handler[:], streamA[:])): metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithHandlerKey(uuidpb.FromStd(handler)).
				WithEventStreamId(uuidpb.FromStd(streamA)).
				WithCurrentCount(3).
				Build(),
			string(slices.Concat(handler[:], streamB[:])): metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithHandlerKey(uuidpb.FromStd(handler)).
				WithEventStreamId(uuidpb.FromStd(streamB)).
				WithCurrentCount(1).
				Build(),
			string(slices.Concat(other[:], streamA[:])): metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithHandlerKey(uuidpb.FromStd(other)).
				WithEventStreamId(uuidpb.FromStd(streamA)).
				WithCurrentCount(2).
				Build(),
		}

		var zero SampleSet

		next, _ := zero.AfterMeasuring(measurement)
		count := 0

		for message := range next.ChangesSince(zero) {
			sample := message.GetSample()
			count++

			var got metricsgrpc.AggregateInstanceEventStreamBindings
			if err := proto.Unmarshal(sample.GetValue(), &got); err != nil {
				t.Fatal(err)
			}

			if !proto.Equal(&got, want[string(sample.GetSubject())]) {
				t.Fatalf(
					"subject %x: got %v, want %v",
					sample.GetSubject(),
					&got,
					want[string(sample.GetSubject())],
				)
			}
		}

		if count != len(want) {
			t.Fatalf("got %d samples, want %d", count, len(want))
		}
	})

	t.Run("it reports nothing when no instance is bound to a stream", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		measurement, err := AggregateInstanceEventStreamBindings(db).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		var zero SampleSet

		if _, changed := zero.AfterMeasuring(measurement); changed {
			t.Fatal("expected no samples")
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := AggregateInstanceEventStreamBindings(db).Measure(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})
}
