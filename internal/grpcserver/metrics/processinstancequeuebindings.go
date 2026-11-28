package metrics

import (
	"context"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/instrumentation"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// ProcessInstanceQueueBindings returns the [Group] that reports the
// [metricsgrpc.ProcessInstanceQueueBindings] metric for each pair of process
// handler and queue. The subject of a report for the instances that aren't
// bound to a queue leaves out the queue's ID.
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
	bindings, err := instrumentation.ProcessInstanceBindings(ctx, q)
	if err != nil {
		return err
	}

	for binding, instances := range bindings {
		subject := metricsgrpc.NewHandlerQueueSubjectBuilder().
			WithHandlerKey(uuidpb.FromStd(binding.HandlerKey))

		// The subject of the instances that aren't bound to a queue leaves out
		// the queue's ID.
		if id, ok := binding.QueueID.TryGet(); ok {
			subject.WithQueueId(uuidpb.FromStd(id))
		}

		m.Report(
			metricsgrpc.NewProcessInstanceQueueBindingsBuilder().
				WithSubject(subject.Build()).
				WithCurrentCount(instances).
				Build(),
		)
	}

	return nil
}
