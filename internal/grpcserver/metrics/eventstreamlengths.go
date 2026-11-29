package metrics

import (
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
)

// ReportEventStreamLengths reports an [metricsgrpc.EventStreamLength] sample
// for each event stream, from the lengths that
// [clustermetrics.EventStreamLengths] returns.
func ReportEventStreamLengths(
	m *Measurement,
	lengths map[uuid.UUID]uint64,
) {
	for id, length := range lengths {
		m.Report(
			metricsgrpc.NewWatchMetricsResponse_SampleBuilder().
				WithEventStreamLength(
					metricsgrpc.NewEventStreamLengthBuilder().
						WithSubject(
							metricsgrpc.NewEventStreamSubjectBuilder().
								WithEventStreamId(uuidpb.FromStd(id)).
								Build(),
						).
						WithLength(
							metricsgrpc.NewWatermarkBuilder().
								WithLevel(length).
								Build(),
						).
						Build(),
				).
				Build(),
		)
	}
}
