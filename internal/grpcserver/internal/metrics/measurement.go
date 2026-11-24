package metrics

import (
	"slices"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// Measurement turns the reports of a check into samples, and keeps the samples
// in the order of the reports.
type Measurement struct {
	manifest Manifest
	samples  []*metricsgrpc.WatchMetricsResponse_Sample
}

// NewMeasurement returns a measurement that has no samples. It turns each
// report into a sample with the given manifest.
func NewMeasurement(manifest Manifest) *Measurement {
	return &Measurement{manifest: manifest}
}

// Observe adds the result of [Manifest.NewSample] for the given subject and
// value. It panics when [Manifest.NewSample] does.
func (m *Measurement) Observe(subject []byte, value proto.Message) {
	m.samples = append(m.samples, m.manifest.NewSample(subject, value))
}

// Samples returns a copy of the samples, in the order of the reports.
func (m *Measurement) Samples() []*metricsgrpc.WatchMetricsResponse_Sample {
	return slices.Clone(m.samples)
}
