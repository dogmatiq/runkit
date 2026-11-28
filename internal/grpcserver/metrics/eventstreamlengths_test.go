package metrics_test

import (
	"context"
	"testing"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

func TestEventStreamLengths(t *testing.T) {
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

		measurement, err := EventStreamLengths(db).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		length := func(id uuid.UUID, watermark uint64) proto.Message {
			return metricsgrpc.NewEventStreamLengthBuilder().
				WithSubject(
					metricsgrpc.NewEventStreamSubjectBuilder().
						WithEventStreamId(uuidpb.FromStd(id)).
						Build(),
				).
				WithWatermark(watermark).
				Build()
		}

		var zero SampleSet

		next, _ := zero.AfterMeasuring(measurement)

		expectMetrics(t, next, length(empty, 0), length(other, 7))
	})

	t.Run("it reports nothing when there are no event streams", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		measurement, err := EventStreamLengths(db).Measure(t.Context())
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

		if _, err := EventStreamLengths(db).Measure(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})
}
