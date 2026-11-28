package instrumentation

import (
	"context"
	"fmt"
	"uuid"

	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// EventStreamLengths returns the number of events on each of the application's
// own event streams, by the ID of the stream. It doesn't include the streams of
// remote engines.
func EventStreamLengths(
	ctx context.Context,
	q xsql.Querier,
) (map[uuid.UUID]uint64, error) {
	rows, err := q.QueryContext(
		ctx,
		`SELECT
			id,
			next_offset
		FROM runkit.event_streams`,
	)
	if err != nil {
		return nil, fmt.Errorf("unable to query event streams: %w", err)
	}
	defer rows.Close()

	lengths := map[uuid.UUID]uint64{}

	for rows.Next() {
		var (
			id     uuid.UUID
			length uint64
		)

		if err := rows.Scan(xsql.UUID(&id), &length); err != nil {
			return nil, fmt.Errorf("unable to scan event stream: %w", err)
		}

		lengths[id] = length
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("unable to iterate event streams: %w", err)
	}

	return lengths, nil
}
