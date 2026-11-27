package metrics

import (
	"fmt"

	"google.golang.org/protobuf/proto"
)

// Measurement holds the metrics that one run of a group's check reports.
// [SampleSet.AfterMeasuring] returns a sample set of these metrics.
//
// [Group.Measure] makes a measurement.
type Measurement struct {
	group   Group
	metrics map[metricSubject]proto.Message
}

// Report adds the current value of one metric for one subject to the
// measurement. The argument is one of the metric messages of the protocol, such
// as `EventStreamLength`, with its subject and its value set.
//
// A check stops reporting a subject by leaving it out of the measurement. The
// sample set then sends a tombstone for it, so a check never reports a metric
// without a value.
//
// It panics if the group does not report the message's metric, if the message
// has no value, or if the measurement already has a report for the same metric
// and subject.
func (m *Measurement) Report(metric proto.Message) {
	ms := metricSubjectOf(metric)

	if !m.group.reports(ms.Metric) {
		panic(fmt.Sprintf("%s is not a metric of the group", ms.Metric))
	}

	if !hasValue(metric) {
		panic(fmt.Sprintf("%s has no value, so there is nothing to report", ms.Metric))
	}

	if _, ok := m.metrics[ms]; ok {
		panic(fmt.Sprintf("%s has two reports of subject %x", ms.Metric, ms.Subject))
	}

	m.metrics[ms] = metric
}
