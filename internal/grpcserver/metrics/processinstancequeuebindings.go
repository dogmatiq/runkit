package metrics

import (
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/instrumentation/clustermetrics"
)

// ReportProcessInstanceQueueBindings reports a
// [metricsgrpc.ProcessInstanceQueueBindings] sample for each pair of process
// handler and queue, from the counts that
// [clustermetrics.ProcessInstanceBindings] returns.
func ReportProcessInstanceQueueBindings(
	m *Measurement,
	bindings map[clustermetrics.HandlerQueue]uint64,
) {
	for binding, instances := range bindings {
		subject := metricsgrpc.NewHandlerQueueSubjectBuilder().
			WithHandlerKey(uuidpb.FromStd(binding.HandlerKey))

		// The subject of the instances that aren't bound to a queue leaves out
		// the queue's ID.
		if id, ok := binding.QueueID.TryGet(); ok {
			subject.WithQueueId(uuidpb.FromStd(id))
		}

		m.Report(
			metricsgrpc.NewWatchMetricsResponse_SampleBuilder().
				WithProcessInstanceQueueBindings(
					metricsgrpc.NewProcessInstanceQueueBindingsBuilder().
						WithSubject(subject.Build()).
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
