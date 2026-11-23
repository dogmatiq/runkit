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

// observations holds the values that it observes, by subject.
type observations map[string]proto.Message

func (o observations) Observe(subject []byte, value proto.Message) {
	o[string(subject)] = value
}

func TestMeasureEventStreamLengths(t *testing.T) {
	t.Run("it observes the length of each event stream", func(t *testing.T) {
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

		got := observations{}

		if err := MeasureEventStreamLengths(t.Context(), db, got); err != nil {
			t.Fatal(err)
		}

		want := observations{
			string(empty[:]): metricsgrpc.NewEventStreamLengthBuilder().
				WithEventStreamId(uuidpb.FromStd(empty)).
				WithWatermark(0).
				Build(),
			string(other[:]): metricsgrpc.NewEventStreamLengthBuilder().
				WithEventStreamId(uuidpb.FromStd(other)).
				WithWatermark(7).
				Build(),
		}

		if len(got) != len(want) {
			t.Fatalf("got %d observations, want %d", len(got), len(want))
		}

		for subject, value := range want {
			if !proto.Equal(got[subject], value) {
				t.Fatalf("got %v, want %v", got[subject], value)
			}
		}
	})

	t.Run("it observes nothing when there are no event streams", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		got := observations{}

		if err := MeasureEventStreamLengths(t.Context(), db, got); err != nil {
			t.Fatal(err)
		}

		if len(got) != 0 {
			t.Fatalf("got %v, want no observations", got)
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if err := MeasureEventStreamLengths(ctx, db, observations{}); err == nil {
			t.Fatal("expected an error")
		}
	})
}
