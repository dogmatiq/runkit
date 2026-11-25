package metrics_test

import (
	"context"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestMeasurement(t *testing.T) {
	var (
		lengthName  = string(proto.MessageName(new(metricsgrpc.EventStreamLength)))
		bindingName = string(proto.MessageName(new(metricsgrpc.AggregateInstanceEventStreamBindings)))
	)

	// measurementOf returns a measurement of a group that reports the metrics with
	// the given names.
	measurementOf := func(t testing.TB, metrics ...string) *Measurement {
		t.Helper()

		group := NewGroup(
			ClusterManifest,
			func(context.Context, *Measurement) error { return nil },
			metrics...,
		)

		m, err := group.Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		return m
	}

	t.Run("func Observe()", func(t *testing.T) {
		t.Run("it builds a sample from each report", func(t *testing.T) {
			var zero SampleSet

			m := measurementOf(t, lengthName, bindingName)
			m.Observe([]byte("a"), new(metricsgrpc.EventStreamLength))
			m.Observe([]byte("b"), new(metricsgrpc.AggregateInstanceEventStreamBindings))

			next, _ := zero.AfterMeasuring(m)
			names := ClusterManifest.Names()
			got := map[string]string{}

			for message := range next.ChangesSince(zero) {
				sample := message.GetSample()
				got[string(sample.GetSubject())] = names[sample.GetMetricIndex()]
			}

			if len(got) != 2 || got["a"] != lengthName || got["b"] != bindingName {
				t.Fatalf("got metrics %v, want a: %q and b: %q", got, lengthName, bindingName)
			}
		})

		t.Run("it panics if the group does not report the metric", func(t *testing.T) {
			m := measurementOf(t, lengthName)

			xtesting.ExpectPanic(t, func() {
				m.Observe(nil, new(metricsgrpc.AggregateInstanceEventStreamBindings))
			})
		})

		t.Run("it panics if the measurement already has a sample of the metric and subject", func(t *testing.T) {
			m := measurementOf(t, lengthName)
			value := new(metricsgrpc.EventStreamLength)
			m.Observe(nil, value)

			xtesting.ExpectPanic(t, func() {
				m.Observe(nil, value)
			})
		})
	})
}
