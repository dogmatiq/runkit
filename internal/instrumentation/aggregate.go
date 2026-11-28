package instrumentation

import (
	"context"
	"fmt"
	"uuid"

	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// HandlerEventStream identifies one handler and one event stream.
type HandlerEventStream struct {
	HandlerKey    uuid.UUID
	EventStreamID uuid.UUID
}

// AggregateInstanceBindings returns the number of each aggregate handler's
// instances that are bound to each event stream. An instance is bound to a
// stream when it records its first event, and stays bound to it. The result
// has an entry for a handler and stream only if at least one of the handler's
// instances is bound to the stream.
func AggregateInstanceBindings(
	ctx context.Context,
	q xsql.Querier,
) (map[HandlerEventStream]uint64, error) {
	rows, err := q.QueryContext(
		ctx,
		`SELECT
			handler_key,
			stream_id,
			COUNT(*)
		FROM runkit.aggregate_instances
		WHERE stream_id IS NOT NULL
		GROUP BY handler_key, stream_id`,
	)
	if err != nil {
		return nil, fmt.Errorf("unable to query aggregate instance bindings: %w", err)
	}
	defer rows.Close()

	bindings := map[HandlerEventStream]uint64{}

	for rows.Next() {
		var (
			binding   HandlerEventStream
			instances uint64
		)

		if err := rows.Scan(
			xsql.UUID(&binding.HandlerKey),
			xsql.UUID(&binding.EventStreamID),
			&instances,
		); err != nil {
			return nil, fmt.Errorf("unable to scan aggregate instance bindings: %w", err)
		}

		bindings[binding] = instances
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("unable to iterate aggregate instance bindings: %w", err)
	}

	return bindings, nil
}
