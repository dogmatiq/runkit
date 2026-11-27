package metrics

import (
	"context"
	"fmt"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// EventStreamLengths returns the group that reports the
// [metricsgrpc.EventStreamLength] metric for each event stream.
func EventStreamLengths(q xsql.Querier) Group {
	return NewGroup(
		ClusterManifest,
		func(ctx context.Context, m *Measurement) error {
			return measureEventStreamLengths(ctx, q, m)
		},
		nameOf[metricsgrpc.EventStreamLength](),
	)
}

func measureEventStreamLengths(
	ctx context.Context,
	q xsql.Querier,
	m *Measurement,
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

		m.Report(
			metricsgrpc.NewEventStreamLengthBuilder().
				WithSubject(
					metricsgrpc.NewEventStreamSubjectBuilder().
						WithEventStreamId(uuidpb.FromStd(id)).
						Build(),
				).
				WithWatermark(length).
				Build(),
		)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate event streams: %w", err)
	}

	return nil
}
