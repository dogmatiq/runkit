package metrics

import (
	"context"
	"fmt"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// MeasureEventStreamLengths reports the [metricsgrpc.EventStreamLength] metric
// for each event stream to the observer. The subject of each report is the
// stream's ID.
func MeasureEventStreamLengths(
	ctx context.Context,
	q xsql.Querier,
	observer Observer,
) error {
	rows, err := q.QueryContext(
		ctx,
		`SELECT
			id,
			next_offset
		FROM runkit.event_streams`,
	)
	if err != nil {
		return fmt.Errorf("unable to query event streams: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id     uuid.UUID
			length uint64
		)

		if err := rows.Scan(xsql.UUID(&id), &length); err != nil {
			return fmt.Errorf("unable to scan event stream: %w", err)
		}

		observer.Observe(
			id[:],
			metricsgrpc.NewEventStreamLengthBuilder().
				WithEventStreamId(uuidpb.FromStd(id)).
				WithWatermark(length).
				Build(),
		)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate event streams: %w", err)
	}

	return nil
}
