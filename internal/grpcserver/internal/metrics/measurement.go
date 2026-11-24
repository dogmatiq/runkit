package metrics

import (
	"fmt"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// Measurement collects the samples that one run of a check reports.
// [Snapshot.AfterMeasuring] returns a snapshot of these samples.
type Measurement struct {
	manifest Manifest
	samples  map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample
}

// NewMeasurement returns a measurement with no samples yet. It builds them with
// the given manifest.
func NewMeasurement(manifest Manifest) *Measurement {
	return &Measurement{
		manifest: manifest,
		samples:  map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample{},
	}
}

// Observe adds the result of [Manifest.NewSample] for the given subject and
// value.
//
// It panics when [Manifest.NewSample] does, or if the measurement already has a
// sample of the same metric and subject.
func (m *Measurement) Observe(subject []byte, value proto.Message) {
	sample := m.manifest.NewSample(subject, value)
	key := keyOf(sample)

	if _, ok := m.samples[key]; ok {
		panic(fmt.Sprintf(
			"%s has two reports of subject %x",
			proto.MessageName(value),
			subject,
		))
	}

	m.samples[key] = sample
}
