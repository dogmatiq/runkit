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

// ProcessInstanceQueueBindings returns the [Group] that reports the
// [metricsgrpc.ProcessInstanceQueueBindings] metric for each pair of process
// handler and queue. The subject of each report is the handler's key followed by
// the queue's ID, or the handler's key alone for the instances that are bound
// to no queue.
func ProcessInstanceQueueBindings(q xsql.Querier) Group {
	return NewGroup(
		ClusterManifest,
		func(ctx context.Context, m *Measurement) error {
			return measureProcessInstanceQueueBindings(ctx, q, m)
		},
		nameOf[metricsgrpc.ProcessInstanceQueueBindings](),
	)
}

func measureProcessInstanceQueueBindings(
	ctx context.Context,
	q xsql.Querier,
	m *Measurement,
) error {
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
		return fmt.Errorf("unable to query process instance bindings: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			handlerKey uuid.UUID
			queueID    uuid.UUID
			instances  uint64
		)

		if err := rows.Scan(
			xsql.UUID(&handlerKey),
			xsql.UUID(&queueID),
			&instances,
		); err != nil {
			return fmt.Errorf("unable to scan process instance bindings: %w", err)
		}

		bindings := metricsgrpc.NewProcessInstanceQueueBindingsBuilder().
			WithHandlerKey(uuidpb.FromStd(handlerKey)).
			WithCurrentCount(instances)

		subject := handlerKey[:]

		// An instance that is bound to no queue has a NULL queue ID, which is
		// scanned as the nil UUID.
		if queueID != uuid.Nil() {
			bindings.WithQueueId(uuidpb.FromStd(queueID))
			subject = slices.Concat(handlerKey[:], queueID[:])
		}

		m.Observe(subject, bindings.Build())
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate process instance bindings: %w", err)
	}

	return nil
}
