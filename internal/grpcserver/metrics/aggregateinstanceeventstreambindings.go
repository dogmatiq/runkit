package metrics

import (
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/instrumentation/clustermetrics"
)

// ReportAggregateInstanceEventStreamBindings reports an
// [metricsgrpc.AggregateInstanceEventStreamBindings] sample for each pair of
// aggregate handler and event stream, from the counts that
// [clustermetrics.AggregateInstanceBindings] returns.
func ReportAggregateInstanceEventStreamBindings(
	m *Measurement,
	bindings map[clustermetrics.HandlerEventStream]uint64,
) {
	for binding, instances := range bindings {
		m.Report(
			metricsgrpc.NewWatchMetricsResponse_SampleBuilder().
				WithAggregateInstanceEventStreamBindings(
					metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
						WithSubject(
							metricsgrpc.NewHandlerEventStreamSubjectBuilder().
								WithHandlerKey(uuidpb.FromStd(binding.HandlerKey)).
								WithEventStreamId(uuidpb.FromStd(binding.EventStreamID)).
								Build(),
						).
						WithInstances(
							metricsgrpc.NewCurrentCountBuilder().
								WithCount(instances).
								Build(),
						).
						Build(),
				).
				Build(),
		)
	}
}
