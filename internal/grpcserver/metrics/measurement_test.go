package metrics_test

import (
	"context"
	"testing"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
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

	// length returns a length of the event stream with the given ID.
	length := func(id byte, watermark uint64) *metricsgrpc.EventStreamLength {
		return metricsgrpc.NewEventStreamLengthBuilder().
			WithSubject(subjectOf(id)).
			WithWatermark(watermark).
			Build()
	}

	t.Run("func Report()", func(t *testing.T) {
		t.Run("it makes a sample of each metric", func(t *testing.T) {
			var zero SampleSet

			m := measurementOf(t, lengthName, bindingName)
			m.Report(length(1, 10))
			m.Report(
				metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
					WithSubject(
						metricsgrpc.NewHandlerEventStreamSubjectBuilder().
							WithHandlerKey(uuidOf(2)).
							WithEventStreamId(uuidOf(3)).
							Build(),
					).
					WithCurrentCount(5).
					Build(),
			)

			next, _ := zero.AfterMeasuring(m)

			var gotLengths, gotBindings int

			for message := range next.ChangesSince(zero) {
				sample := message.GetSample()

				switch {
				case sample.HasEventStreamLength():
					gotLengths++
				case sample.HasAggregateInstanceEventStreamBindings():
					gotBindings++
				}
			}

			if gotLengths != 1 || gotBindings != 1 {
				t.Fatalf("got %d lengths and %d bindings, want 1 of each", gotLengths, gotBindings)
			}
		})

		t.Run("it panics if the group does not report the metric", func(t *testing.T) {
			m := measurementOf(t, lengthName)

			xtesting.ExpectPanic(t, func() {
				m.Report(
					metricsgrpc.NewAggregateInstanceEventStreamBindingsBuilder().
						WithSubject(
							metricsgrpc.NewHandlerEventStreamSubjectBuilder().
								WithHandlerKey(uuidOf(1)).
								WithEventStreamId(uuidOf(2)).
								Build(),
						).
						WithCurrentCount(1).
						Build(),
				)
			})
		})

		t.Run("it panics if the measurement already has the metric of the subject", func(t *testing.T) {
			m := measurementOf(t, lengthName)
			m.Report(length(1, 10))

			xtesting.ExpectPanic(t, func() {
				m.Report(length(1, 20))
			})
		})

		t.Run("it accepts the same metric of another subject", func(t *testing.T) {
			m := measurementOf(t, lengthName)
			m.Report(length(1, 10))
			m.Report(length(2, 10))
		})

		t.Run("it panics if the metric has no value", func(t *testing.T) {
			m := measurementOf(t, lengthName)

			xtesting.ExpectPanic(t, func() {
				m.Report(
					metricsgrpc.NewEventStreamLengthBuilder().
						WithSubject(subjectOf(1)).
						Build(),
				)
			})
		})

		t.Run("it accepts a metric with a value of zero", func(t *testing.T) {
			m := measurementOf(t, lengthName)
			m.Report(length(1, 0))
		})
	})
}
