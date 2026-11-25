package metrics

import (
	"fmt"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// Measurement collects the samples that one run of a group's check reports.
// [SampleSet.AfterMeasuring] returns a sample set of these samples.
//
// [Group.Measure] makes a measurement.
type Measurement struct {
	group   Group
	samples map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample
}

// Observe adds the result of [Manifest.NewSample] for the given subject and
// value.
//
// It panics when [Manifest.NewSample] does, if the group does not report the
// value's metric, or if the measurement already has a sample of the same metric
// and subject.
func (m *Measurement) Observe(subject []byte, value proto.Message) {
	sample := m.group.manifest.NewSample(subject, value)
	key := keyOf(sample)

	if !m.group.reports(key.MetricIndex) {
		panic(fmt.Sprintf("%s is not a metric of the group", proto.MessageName(value)))
	}

	if _, ok := m.samples[key]; ok {
		panic(fmt.Sprintf(
			"%s has two reports of subject %x",
			proto.MessageName(value),
			subject,
		))
	}

	m.samples[key] = sample
}
