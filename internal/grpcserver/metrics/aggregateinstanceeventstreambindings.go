package metrics

import (
	"context"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/instrumentation"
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
	bindings, err := instrumentation.AggregateInstanceBindings(ctx, q)
	if err != nil {
		return err
	}

	for binding, instances := range bindings {
		m.Report(
			metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
				WithSubject(
					metricsgrpc.NewHandlerEventStreamSubjectBuilder().
						WithHandlerKey(uuidpb.FromStd(binding.HandlerKey)).
						WithEventStreamId(uuidpb.FromStd(binding.EventStreamID)).
						Build(),
				).
				WithCurrentCount(instances).
				Build(),
		)
	}

	return nil
}
