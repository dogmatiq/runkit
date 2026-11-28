package metrics

import (
	"context"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/instrumentation"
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
	lengths, err := instrumentation.EventStreamLengths(ctx, q)
	if err != nil {
		return err
	}

	for id, length := range lengths {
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

	return nil
}
