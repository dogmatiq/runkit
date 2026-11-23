package metrics

import "google.golang.org/protobuf/proto"

// Observer receives the reports of a measurement.
type Observer interface {
	// Observe observes the value of one metric for one subject. The type of
	// the value identifies the metric.
	Observe(subject []byte, value proto.Message)
}
