package metrics_test

import (
	"context"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestMeasureEventStreamLengths(t *testing.T) {
	t.Run("it reports the length of each event stream", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		empty := xtesting.CreateEventStream(t, db)
		other := xtesting.CreateEventStream(t, db)

		if _, err := db.ExecContext(
			t.Context(),
			`UPDATE runkit.event_streams SET next_offset = 7 WHERE id = $1`,
			xsql.UUID(other),
		); err != nil {
			t.Fatal(err)
		}

		measurement := NewMeasurement(ClusterManifest)

		if err := MeasureEventStreamLengths(t.Context(), db, measurement); err != nil {
			t.Fatal(err)
		}

		want := map[string]proto.Message{
			string(empty[:]): metricsgrpc.NewEventStreamLengthBuilder().
				WithEventStreamId(uuidpb.FromStd(empty)).
				WithWatermark(0).
				Build(),
			string(other[:]): metricsgrpc.NewEventStreamLengthBuilder().
				WithEventStreamId(uuidpb.FromStd(other)).
				WithWatermark(7).
				Build(),
		}

		var zero Snapshot

		next, _ := zero.AfterMeasuring(measurement)
		count := 0

		for message := range next.ChangesSince(zero) {
			sample := message.GetSample()
			count++

			var got metricsgrpc.EventStreamLength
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

	t.Run("it reports nothing when there are no event streams", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		measurement := NewMeasurement(ClusterManifest)

		if err := MeasureEventStreamLengths(t.Context(), db, measurement); err != nil {
			t.Fatal(err)
		}

		var zero Snapshot

		if _, changed := zero.AfterMeasuring(measurement); changed {
			t.Fatal("expected no samples")
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if err := MeasureEventStreamLengths(ctx, db, NewMeasurement(ClusterManifest)); err == nil {
			t.Fatal("expected an error")
		}
	})
}
