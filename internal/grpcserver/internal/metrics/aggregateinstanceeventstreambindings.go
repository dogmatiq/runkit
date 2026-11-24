package metrics

import (
	"context"
	"fmt"
	"slices"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// AggregateInstanceEventStreamBindings returns the group that reports the
// [metricsgrpc.AggregateInstanceEventStreamBindings] metric for each pair of
// aggregate handler and event stream. The subject of each report is the
// handler's key followed by the stream's ID.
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
			instances
		FROM runkit.aggregate_stream_binding_counts`,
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

		m.Observe(
			slices.Concat(handlerKey[:], streamID[:]),
			metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithHandlerKey(uuidpb.FromStd(handlerKey)).
				WithEventStreamId(uuidpb.FromStd(streamID)).
				WithCurrentCount(instances).
				Build(),
		)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate aggregate instance bindings: %w", err)
	}

	return nil
}
