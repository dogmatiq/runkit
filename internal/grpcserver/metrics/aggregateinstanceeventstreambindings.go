package metrics

import (
	"context"
	"fmt"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// AggregateInstanceEventStreamBindings returns the group that reports the
// [metricsgrpc.AggregateInstanceEventStreamBindings] metric for each pair of
// aggregate handler and event stream.
func AggregateInstanceEventStreamBindings(q xsql.Querier) Group {
	return NewGroup(
		ClusterManifest,
		func(ctx context.Context, m *Measurement) error {
			return measureAggregateInstanceEventStreamBindings(ctx, q, m)
		},
		nameOf[metricsgrpc.AggregateInstanceEventStreamBindings](),
	)
}

func measureAggregateInstanceEventStreamBindings(
	ctx context.Context,
	q xsql.Querier,
	m *Measurement,
) error {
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
		return fmt.Errorf("unable to query aggregate instance bindings: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			handlerKey uuid.UUID
			streamID   uuid.UUID
			instances  uint64
		)

		if err := rows.Scan(
			xsql.UUID(&handlerKey),
			xsql.UUID(&streamID),
			&instances,
		); err != nil {
			return fmt.Errorf("unable to scan aggregate instance bindings: %w", err)
		}

		m.Report(
			metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithSubject(
					metricsgrpc.NewHandlerEventStreamSubjectBuilder().
						WithHandlerKey(uuidpb.FromStd(handlerKey)).
						WithEventStreamId(uuidpb.FromStd(streamID)).
						Build(),
				).
				WithCurrentCount(instances).
				Build(),
		)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate aggregate instance bindings: %w", err)
	}

	return nil
}
