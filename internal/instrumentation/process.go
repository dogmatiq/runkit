package instrumentation

import (
	"context"
	"fmt"
	"uuid"

	"github.com/dogmatiq/enginekit/optional"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// HandlerQueue identifies one handler and one queue that holds the deadlines of
// some of the handler's instances. For the handler's instances that aren't
// bound to a queue, QueueID is absent.
type HandlerQueue struct {
	HandlerKey uuid.UUID

	// QueueID is the ID of the queue. It is absent for the instances that
	// aren't bound to a queue.
	QueueID optional.Optional[uuid.UUID]
}

// ProcessInstanceBindings returns, for each process handler and queue, the
// number of the handler's instances that are bound to the queue and haven't
// ended. It also counts each handler's instances that aren't bound to a queue.
// The result has an entry for a handler and queue only if at least one such
// instance exists.
func ProcessInstanceBindings(
	ctx context.Context,
	q xsql.Querier,
) (map[HandlerQueue]uint64, error) {
	rows, err := q.QueryContext(
		ctx,
		`SELECT
			handler_key,
			deadline_queue_id,
			COUNT(*)
		FROM runkit.process_instances
		WHERE NOT ended
		GROUP BY handler_key, deadline_queue_id`,
	)
	if err != nil {
		return nil, fmt.Errorf("unable to query process instance bindings: %w", err)
	}
	defer rows.Close()

	bindings := map[HandlerQueue]uint64{}

	for rows.Next() {
		var (
			binding   HandlerQueue
			queueID   uuid.UUID
			instances uint64
		)

		if err := rows.Scan(
			xsql.UUID(&binding.HandlerKey),
			xsql.UUID(&queueID),
			&instances,
		); err != nil {
			return nil, fmt.Errorf("unable to scan process instance bindings: %w", err)
		}

		// An instance that isn't bound to a queue has a NULL queue ID, which is
		// scanned as the nil UUID.
		if queueID != uuid.Nil() {
			binding.QueueID = optional.Some(queueID)
		}

		bindings[binding] = instances
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("unable to iterate process instance bindings: %w", err)
	}

	return bindings, nil
}
