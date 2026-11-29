package metrics

import (
	"context"
	"fmt"
	"sync"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// NameOf returns the full name of the metric M, by which the MetricsAPI
// protocol identifies it.
func NameOf[M any, P interface {
	*M
	metricsgrpc.Metric
}]() string {
	return string(proto.MessageName(P(new(M))))
}

// Watch runs the measurers, and sends the samples of their measurements to a
// client until ctx is canceled.
//
// Each time a measurer publishes a measurement, it calls send with the
// responses that replace the client's samples with the latest samples of every
// measurer. It returns an UNAVAILABLE error when a measurer publishes an error.
//
// It panics if a measurer reports a metric that isn't in supportedMetrics,
// which holds the names that [NameOf] returns.
func Watch(
	ctx context.Context,
	supportedMetrics []string,
	measurers []Measurer,
	send func(*metricsgrpc.WatchMetricsResponse) error,
) error {
	supported := make(map[string]struct{}, len(supportedMetrics))
	for _, name := range supportedMetrics {
		supported[name] = struct{}{}
	}

	ctx, cancel := context.WithCancel(ctx)

	var g sync.WaitGroup
	defer g.Wait()
	defer cancel()

	updates := make(chan update)

	for i, measure := range measurers {
		g.Go(func() {
			measure(
				ctx,
				func(m *Measurement, err error) {
					select {
					case <-ctx.Done():
					case updates <- update{
						Index:       i,
						Measurement: m,
						Err:         err,
					}:
					}
				},
			)
		})
	}

	sampleSets := make([]SampleSet, len(measurers))
	var sent SampleSet

	for {
		var u update

		select {
		case <-ctx.Done():
			return ctx.Err()
		case u = <-updates:
		}

		if u.Err != nil {
			// The poller logs the error. The client receives a fixed message
			// instead.
			return status.Error(
				codes.Unavailable,
				"runkit is unable to measure its metrics",
			)
		}

		for key := range u.Measurement.samples {
			if _, ok := supported[key.Metric]; !ok {
				panic(fmt.Sprintf("%s is reported but not supported", key.Metric))
			}
		}

		next, changed := sampleSets[u.Index].AfterMeasuring(u.Measurement)
		if !changed {
			continue
		}

		sampleSets[u.Index] = next
		merged := Merge(sampleSets...)

		for res := range merged.ChangesSince(sent) {
			if err := send(res); err != nil {
				return fmt.Errorf("unable to send sample: %w", err)
			}
		}

		sent = merged
	}
}

// update is a measurement or an error that one measurer published.
type update struct {
	// Index is the position of the measurer in the measurers passed to Watch.
	Index int

	// Measurement is the measurement that the measurer published. It is nil if
	// the poller hasn't kept a value yet.
	Measurement *Measurement

	// Err is the error of the measurer's poller.
	Err error
}
