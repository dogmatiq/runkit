package metrics_test

import (
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/internal/metrics"
)

func TestMeasurement(t *testing.T) {
	t.Run("func Observe()", func(t *testing.T) {
		t.Run("it builds a sample from each report", func(t *testing.T) {
			var (
				zero        Snapshot
				lengthName  = string(proto.MessageName(new(metricsgrpc.EventStreamLength)))
				bindingName = string(proto.MessageName(new(metricsgrpc.AggregateInstanceEventStreamBindings)))
				m           = NewMeasurement(ClusterManifest)
			)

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

		t.Run("it panics if the measurement already has a sample of the metric and subject", func(t *testing.T) {
			m := NewMeasurement(ClusterManifest)
			value := new(metricsgrpc.EventStreamLength)
			m.Observe(nil, value)

			xtesting.ExpectPanic(t, func() {
				m.Observe(nil, value)
			})
		})
	})
}
