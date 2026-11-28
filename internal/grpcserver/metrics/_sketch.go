package metrics

import (
	"context"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

func xxx() {

	m := NewManifest()

	m.Measure(
			func(
				ctx context.Context,
				q xsql.Querier,
				r interface{
					QueueCommandsReady(*metricsgrpc.QueueCommandsReady)
					SomeOtherMetric(*metricsgrpc.SomeOtherMetric)
				}
			) ( error) {
				rows, err := q.QueryContext(ctx, "...")

				r.QueueCommandsReady(
					&metricsgrpc.QueueCommandsReady{
					Total:     m.Total,
					Failing:   m.Failing,
					Scheduled: m.Scheduled,
				},
				)

				r.SomeOtherMetric(
					&metricsgrpc.SomeOtherMetric{
					Total:     m.Total,
					Failing:   m.Failing,
					Scheduled: m.Scheduled,
				})
			},
		)
}
