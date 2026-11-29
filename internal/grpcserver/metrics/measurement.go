package metrics

import (
	"context"
	"fmt"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/instrumentation"
)

// Measurement holds the samples that a [Measurer] makes from one value of its
// poller.
//
// [SampleSet.AfterMeasuring] returns a sample set of these samples.
type Measurement struct {
	samples map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample
}

// Report adds a sample of one metric for one subject to the measurement.
//
// It panics if the measurement already has a sample of the same metric and
// subject.
func (m *Measurement) Report(sample *metricsgrpc.WatchMetricsResponse_Sample) {
	key := sampleKeyOf(sample)

	if m.samples == nil {
		m.samples = map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample{}
	} else if _, ok := m.samples[key]; ok {
		panic(fmt.Sprintf("%s has two samples of subject %x", key.Metric, key.Subject))
	}

	m.samples[key] = sample
}

// A Measurer is a function that publishes a [Measurement] each time the value
// provided by an [instrumentation.Poller] changes.
type Measurer func(
	ctx context.Context,
	publish func(*Measurement, error),
)

// NewMeasurer returns a [Measurer] that reports metrics from the given poller's
// value.
//
// Each time the poller produces a new value, fn is called with a [Measurement]
// and the poller's new value; it reports metrics to the measurement based on
// the poller's value.
func NewMeasurer[T any](
	poller *instrumentation.Poller[T],
	fn func(*Measurement, T),
	metrics ...string,
) Measurer {
	return func(
		ctx context.Context,
		publish func(*Measurement, error),
	) {
		results, release := poller.Acquire()
		defer release()

		for {
			result, changed := results.Load()

			// The poller's result has a value only after its first call succeeds.
			if result.PolledAt.IsZero() {
				if result.Err != nil {
					publish(nil, result.Err)
				}
			} else {
				m := &Measurement{}
				fn(m, result.Value)
				publish(m, result.Err)
			}

			select {
			case <-ctx.Done():
				return
			case <-changed:
			}
		}
	}
}
