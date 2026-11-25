package metrics

import (
	"fmt"
	"slices"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// Manifest is the list of metrics for one call of the MetricsAPI service. A
// metric's index in the list is the metric_index of its samples, and the
// preamble of the call lists the metrics in the same order.
type Manifest struct {
	names   []string
	indexes map[string]int
}

// nameOf returns the full name of the message type M. The MetricsAPI protocol
// identifies a metric by the full name of its message.
func nameOf[M any, P interface {
	*M
	proto.Message
}]() string {
	return string(proto.MessageName(P(new(M))))
}

// newManifest returns a manifest that lists the metrics with the given names,
// in order. Each name is the full name of a metric's message. [nameOf] gives the
// name of a message type.
//
// It panics if two names are equal.
func newManifest(names ...string) Manifest {
	m := Manifest{
		names:   slices.Clone(names),
		indexes: make(map[string]int, len(names)),
	}

	for index, name := range names {
		if _, ok := m.indexes[name]; ok {
			panic(fmt.Sprintf("%s is listed twice", name))
		}

		m.indexes[name] = index
	}

	return m
}

// Names returns a copy of the list: the full name of each metric's message, in
// order.
func (m Manifest) Names() []string {
	return slices.Clone(m.names)
}

// NewSample returns a sample of the metric that has the type of the given
// message, with the message as its value and the given subject. The sample's
// revision is unset.
//
// It panics if the manifest lacks the metric.
func (m Manifest) NewSample(
	subject []byte,
	value proto.Message,
) *metricsgrpc.WatchMetricsResponse_Sample {
	name := string(proto.MessageName(value))

	index, ok := m.indexes[name]
	if !ok {
		panic(fmt.Sprintf("%s is not in the manifest", name))
	}

	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(value)
	if err != nil {
		// The metric messages hold only UUIDs and numbers, so they always
		// marshal.
		panic(err)
	}

	return metricsgrpc.NewWatchMetricsResponse_SampleBuilder().
		WithMetricIndex(uint32(index)).
		WithSubject(subject).
		WithValue(data).
		Build()
}
