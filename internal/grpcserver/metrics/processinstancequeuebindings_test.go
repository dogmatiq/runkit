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

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

func TestProcessInstanceQueueBindings(t *testing.T) {
	t.Run("it reports the in-progress instances of each handler bound to each queue, and to none", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		var (
			handler = uuid.New()
			other   = uuid.New()
			queueA  = uuid.New()
			queueB  = uuid.New()
		)

		// Each row is an instance: three of the handler's are bound to queue A,
		// one to queue B and two to none, and one has ended. One instance of the
		// other handler is bound to queue A.
		instances := []struct {
			Handler uuid.UUID
			Queue   uuid.UUID
			Ended   bool
		}{
			{handler, queueA, false},
			{handler, queueA, false},
			{handler, queueA, false},
			{handler, queueB, false},
			{handler, uuid.Nil(), false},
			{handler, uuid.Nil(), false},
			{handler, queueA, true},
			{other, queueA, false},
		}

		for i, instance := range instances {
			if _, err := db.ExecContext(
				t.Context(),
				`INSERT INTO runkit.process_instances (
					handler_key,
					instance_id,
					ended,
					deadline_queue_id
				) VALUES ($1, $2, $3, $4)`,
				xsql.UUID(instance.Handler),
				string(rune('a'+i)),
				instance.Ended,
				xsql.UUID(instance.Queue),
			); err != nil {
				t.Fatal(err)
			}
		}

		measurement, err := ProcessInstanceQueueBindings(db).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		bound := func(h, q uuid.UUID, count uint64) proto.Message {
			return metricsgrpc.NewProcessInstanceQueueBindingsBuilder().
				WithHandlerKey(uuidpb.FromStd(h)).
				WithQueueId(uuidpb.FromStd(q)).
				WithCurrentCount(count).
				Build()
		}

		want := map[string]proto.Message{
			string(slices.Concat(handler[:], queueA[:])): bound(handler, queueA, 3),
			string(slices.Concat(handler[:], queueB[:])): bound(handler, queueB, 1),
			string(handler[:]): metricsgrpc.NewProcessInstanceQueueBindingsBuilder().
				WithHandlerKey(uuidpb.FromStd(handler)).
				WithCurrentCount(2).
				Build(),
			string(slices.Concat(other[:], queueA[:])): bound(other, queueA, 1),
		}

		var zero SampleSet

		next, _ := zero.AfterMeasuring(measurement)
		count := 0

		for message := range next.ChangesSince(zero) {
			sample := message.GetSample()
			count++

			var got metricsgrpc.ProcessInstanceQueueBindings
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

	t.Run("it reports nothing when there are no process instances in progress", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		measurement, err := ProcessInstanceQueueBindings(db).Measure(t.Context())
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

		if _, err := ProcessInstanceQueueBindings(db).Measure(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})
}
