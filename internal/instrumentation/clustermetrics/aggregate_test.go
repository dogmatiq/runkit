package clustermetrics_test

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"uuid"

	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"

	. "github.com/dogmatiq/runkit/internal/instrumentation/clustermetrics"
)

func TestAggregateInstanceBindings(t *testing.T) {
	t.Run("it returns the number of each handler's instances bound to each event stream", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		var (
			streamA = xtesting.CreateEventStream(t, db)
			streamB = xtesting.CreateEventStream(t, db)
			handler = uuid.New()
			other   = uuid.New()
		)

		want := map[HandlerEventStream]uint64{
			{handler, streamA}: 3,
			{handler, streamB}: 1,
			{other, streamA}:   2,
		}

		for binding, instances := range want {
			for i := range instances {
				if _, err := db.ExecContext(
					t.Context(),
					`INSERT INTO runkit.aggregate_instances (
						handler_key,
						instance_id,
						stream_id
					) VALUES ($1, $2, $3)`,
					xsql.UUID(binding.HandlerKey),
					fmt.Sprintf("<instance-%s-%d>", binding.EventStreamID, i),
					xsql.UUID(binding.EventStreamID),
				); err != nil {
					t.Fatal(err)
				}
			}
		}

		// An instance that isn't bound to a stream isn't counted.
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

		got, err := AggregateInstanceBindings(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}

		if !maps.Equal(got, want) {
			t.Fatalf("unexpected bindings: got %v, want %v", got, want)
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := AggregateInstanceBindings(ctx, db); err == nil {
			t.Fatal("expected an error")
		}
	})
}
