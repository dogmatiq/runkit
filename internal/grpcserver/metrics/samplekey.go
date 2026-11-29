package metrics

import (
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// sampleKey is the metric and the subject of a sample. A sample replaces the
// earlier samples that have the same sampleKey.
type sampleKey struct {
	// Metric is the full name of the metric's message.
	Metric string

	// Subject is the subject, serialized.
	Subject string
}

// sampleKeyOf returns the sampleKey of the sample.
func sampleKeyOf(sample *metricsgrpc.WatchMetricsResponse_Sample) sampleKey {
	metric := sample.MetricInterface()
	subject := metric.Subject()
	marshaler := proto.MarshalOptions{
		Deterministic: true,
	}

	data, err := marshaler.Marshal(subject)
	if err != nil {
		panic(err)
	}

	return sampleKey{
		Metric:  string(proto.MessageName(metric)),
		Subject: string(data),
	}
}
