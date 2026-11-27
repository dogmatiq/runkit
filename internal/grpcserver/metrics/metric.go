package metrics

import (
	"fmt"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// A metric's message is one of the messages that the MetricsAPI protocol
// defines for its metrics, such as [metricsgrpc.QueueCommandsReady]. Each
// holds the subject that it describes, in its field named "subject", and the
// value of the metric in its other fields. A message with a subject and no
// value is a tombstone.

// subjectFieldName is the name of the field that holds a metric's subject in
// the metric's message.
const subjectFieldName = "subject"

// metricSubject is the name of a metric together with the subject that one of
// its samples is about. A sample replaces the earlier samples that have the same
// metricSubject.
type metricSubject struct {
	// Metric is the full name of the metric's message.
	Metric string

	// Subject is the subject, serialized.
	Subject string
}

// metricSubjectOf returns the metricSubject of the given metric's message.
//
// It panics if the message has no field for a subject.
func metricSubjectOf(metric proto.Message) metricSubject {
	m := metric.ProtoReflect()

	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(
		m.Get(subjectFieldOf(m.Descriptor())).Message().Interface(),
	)
	if err != nil {
		// The subjects hold only UUIDs, so they always marshal.
		panic(err)
	}

	return metricSubject{string(m.Descriptor().FullName()), string(data)}
}

// subjectFieldOf returns the field that holds the subject in the metric's
// message that has the given descriptor.
//
// It panics if the message has no such field.
func subjectFieldOf(d protoreflect.MessageDescriptor) protoreflect.FieldDescriptor {
	f := d.Fields().ByName(subjectFieldName)

	if f == nil || f.Message() == nil {
		panic(fmt.Sprintf("%s has no subject", d.FullName()))
	}

	return f
}

// hasValue returns true if the given metric's message has any field other than
// its subject.
func hasValue(metric proto.Message) bool {
	m := metric.ProtoReflect()
	subject := subjectFieldOf(m.Descriptor())

	found := false

	m.Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if f != subject {
			found = true
		}

		return !found
	})

	return found
}

// tombstoneOf returns a message of the same metric as the given metric's
// message, with the same subject and no value.
func tombstoneOf(metric proto.Message) proto.Message {
	m := metric.ProtoReflect()
	subject := subjectFieldOf(m.Descriptor())

	tombstone := m.New()
	tombstone.Set(subject, m.Get(subject))

	return tombstone.Interface()
}

// sampleOf returns a sample of the given metric's message, with the given
// revision.
//
// It panics if the protocol has no sample of the metric.
func sampleOf(
	metric proto.Message,
	revision []byte,
) *metricsgrpc.WatchMetricsResponse_Sample {
	sample := metricsgrpc.NewWatchMetricsResponse_SampleBuilder().
		WithRevision(revision).
		Build()

	s := sample.ProtoReflect()
	name := metric.ProtoReflect().Descriptor().FullName()

	cases := s.Descriptor().Oneofs().ByName("metric").Fields()
	for i := range cases.Len() {
		if f := cases.Get(i); f.Message().FullName() == name {
			s.Set(f, protoreflect.ValueOfMessage(metric.ProtoReflect()))
			return sample
		}
	}

	panic(fmt.Sprintf("%s has no case in a sample", name))
}

// metricOf returns the metric's message that the given sample holds.
//
// It panics if the sample holds none, which no sample of this package does.
func metricOf(sample *metricsgrpc.WatchMetricsResponse_Sample) proto.Message {
	s := sample.ProtoReflect()

	f := s.WhichOneof(s.Descriptor().Oneofs().ByName("metric"))
	if f == nil {
		panic("sample has no metric")
	}

	return s.Get(f).Message().Interface()
}
