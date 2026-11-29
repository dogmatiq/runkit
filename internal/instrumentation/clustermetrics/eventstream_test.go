package clustermetrics_test

import (
	"context"
	"maps"
	"testing"
	"uuid"

	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"

	. "github.com/dogmatiq/runkit/internal/instrumentation/clustermetrics"
)

func TestEventStreamLengths(t *testing.T) {
	t.Run("it returns the length of each event stream", func(t *testing.T) {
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

		got, err := EventStreamLengths(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}

		want := map[uuid.UUID]uint64{
			empty: 0,
			other: 7,
		}

		if !maps.Equal(got, want) {
			t.Fatalf("unexpected lengths: got %v, want %v", got, want)
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := EventStreamLengths(ctx, db); err == nil {
			t.Fatal("expected an error")
		}
	})
}
