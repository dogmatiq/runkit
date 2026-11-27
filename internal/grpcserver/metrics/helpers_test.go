package metrics_test

import (
	"slices"
	"testing"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

// uuidOf returns a UUID that the given byte identifies.
func uuidOf(b byte) *uuidpb.UUID {
	var id uuid.UUID
	id[15] = b

	return uuidpb.FromStd(id)
}

// subjectOf returns the subject of the event stream that the given byte
// identifies.
func subjectOf(b byte) *metricsgrpc.EventStreamSubject {
	return metricsgrpc.NewEventStreamSubjectBuilder().
		WithEventStreamId(uuidOf(b)).
		Build()
}

// labelOf returns, as a string, the byte that identifies the event stream that
// the sample is about. It panics unless the sample is an EventStreamLength or
// an AggregateInstanceEventStreamBindings.
func labelOf(s *metricsgrpc.WatchMetricsResponse_Sample) string {
	var id *uuidpb.UUID

	switch {
	case s.HasEventStreamLength():
		id = s.GetEventStreamLength().GetSubject().GetEventStreamId()
	case s.HasAggregateInstanceEventStreamBindings():
		id = s.GetAggregateInstanceEventStreamBindings().GetSubject().GetEventStreamId()
	default:
		panic("unexpected metric")
	}

	return string(rune(id.AsStd()[15]))
}

// hasValue returns true if the sample is an EventStreamLength or an
// AggregateInstanceEventStreamBindings, and is not a tombstone.
func hasValue(s *metricsgrpc.WatchMetricsResponse_Sample) bool {
	return s.GetEventStreamLength().HasWatermark() ||
		s.GetAggregateInstanceEventStreamBindings().HasCurrentCount()
}

// metricNameOf returns the full name of the message of the sample's metric.
func metricNameOf(s *metricsgrpc.WatchMetricsResponse_Sample) string {
	r := s.ProtoReflect()
	f := r.WhichOneof(r.Descriptor().Oneofs().ByName("metric"))

	return string(f.Message().FullName())
}

// metricOfSample returns the metric's message that the sample holds.
func metricOfSample(s *metricsgrpc.WatchMetricsResponse_Sample) proto.Message {
	r := s.ProtoReflect()
	f := r.WhichOneof(r.Descriptor().Oneofs().ByName("metric"))

	return r.Get(f).Message().Interface()
}

// expectMetrics fails the test unless the sample set holds exactly the given
// metrics' messages, in any order.
func expectMetrics(t testing.TB, samples SampleSet, want ...proto.Message) {
	t.Helper()

	var (
		zero SampleSet
		got  []proto.Message
	)

	for message := range samples.ChangesSince(zero) {
		got = append(got, metricOfSample(message.GetSample()))
	}

	if len(got) != len(want) {
		t.Fatalf("got %d metrics, want %d: got %v", len(got), len(want), got)
	}

	for _, w := range want {
		i := slices.IndexFunc(got, func(g proto.Message) bool { return proto.Equal(g, w) })
		if i < 0 {
			t.Fatalf("the sample set lacks %v, and has %v", w, got)
		}

		got = slices.Delete(got, i, i+1)
	}
}
