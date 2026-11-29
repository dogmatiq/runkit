package clustermetrics_test

import (
	"context"
	"maps"
	"testing"
	"uuid"

	"github.com/dogmatiq/enginekit/optional"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"

	. "github.com/dogmatiq/runkit/internal/instrumentation/clustermetrics"
)

func TestProcessInstanceBindings(t *testing.T) {
	t.Run("it returns the number of each handler's instances that haven't ended, for each queue, and for those that aren't bound to a queue", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		var (
			handler = uuid.New()
			other   = uuid.New()
			queueA  = uuid.New()
			queueB  = uuid.New()
		)

		// Each row is an instance: three of the handler's are bound to queue A,
		// one to queue B, two aren't bound to a queue, and one has ended. One
		// instance of the other handler is bound to queue A.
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

		got, err := ProcessInstanceBindings(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}

		want := map[HandlerQueue]uint64{
			{handler, optional.Some(queueA)}:      3,
			{handler, optional.Some(queueB)}:      1,
			{handler, optional.None[uuid.UUID]()}: 2,
			{other, optional.Some(queueA)}:        1,
		}

		if !maps.Equal(got, want) {
			t.Fatalf("unexpected bindings: got %v, want %v", got, want)
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := ProcessInstanceBindings(ctx, db); err == nil {
			t.Fatal("expected an error")
		}
	})
}
