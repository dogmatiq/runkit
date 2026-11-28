package metrics_test

import (
	"context"
	"fmt"
	"testing"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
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
			for i := range row.Instances {
				if _, err := db.ExecContext(
					t.Context(),
					`INSERT INTO runkit.aggregate_instances (
						handler_key,
						instance_id,
						stream_id
					) VALUES ($1, $2, $3)`,
					xsql.UUID(row.Handler),
					fmt.Sprintf("<instance-%s-%d>", row.Stream, i),
					xsql.UUID(row.Stream),
				); err != nil {
					t.Fatal(err)
				}
			}
		}

		// An instance that is bound to no stream is not counted.
		if _, err := db.ExecContext(
			t.Context(),
			`INSERT INTO runkit.aggregate_instances (
				handler_key,
				instance_id
			) VALUES ($1, '<unbound>')`,
			xsql.UUID(handler),
		); err != nil {
			t.Fatal(err)
		}

		measurement, err := AggregateInstanceEventStreamBindings(db).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		bound := func(h, s uuid.UUID, count uint64) proto.Message {
			return metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithSubject(
					metricsgrpc.NewHandlerEventStreamSubjectBuilder().
						WithHandlerKey(uuidpb.FromStd(h)).
						WithEventStreamId(uuidpb.FromStd(s)).
						Build(),
				).
				WithCurrentCount(count).
				Build()
		}

		var zero SampleSet

		next, _ := zero.AfterMeasuring(measurement)

		expectMetrics(
			t,
			next,
			bound(handler, streamA, 3),
			bound(handler, streamB, 1),
			bound(other, streamA, 2),
		)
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

	t.Run("it returns an error if the database fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := AggregateInstanceEventStreamBindings(db).Measure(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})
}
