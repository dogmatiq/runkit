package metrics

import (
	"encoding/binary"
	"fmt"
	"iter"
	"time"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// SampleSet holds the samples of the latest measurement that changed anything,
// one for each metric and subject.
//
// The zero value is the sample set before the first measurement.
// [SampleSet.AfterMeasuring] and [Merge] return every other sample set. A
// sample set stays the same after that, so any number of readers can hold the
// same one.
type SampleSet struct {
	samples  map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample
	revision uint64
}

// ChangesSince returns the responses that a client needs to replace the
// samples of an earlier sample set with the samples of s.
func (s SampleSet) ChangesSince(
	earlier SampleSet,
) iter.Seq[*metricsgrpc.WatchMetricsResponse] {
	return func(yield func(*metricsgrpc.WatchMetricsResponse) bool) {
		for key, sample := range s.samples {
			// Two samples with the same metric, subject and revision are the
			// same sample.
			old, ok := earlier.samples[key]
			if !ok || metricsgrpc.CompareRevisions(old.GetRevision(), sample.GetRevision()) != 0 {
				if !yield(
					metricsgrpc.NewWatchMetricsResponseBuilder().
						WithSample(sample).
						Build(),
				) {
					return
				}
			}
		}

		for key, sample := range earlier.samples {
			if _, ok := s.samples[key]; !ok {
				if !yield(
					metricsgrpc.NewWatchMetricsResponseBuilder().
						WithSample(
							tombstoneFor(
								sample,
								encodeRevision(s.revision),
							),
						).
						Build(),
				) {
					return
				}
			}
		}
	}
}

// AfterMeasuring returns a new sample set that holds the samples of m.
//
// The second result is true if the new sample set differs from s. If they
// don't differ, the new sample set is s itself.
func (s SampleSet) AfterMeasuring(m *Measurement) (next SampleSet, changed bool) {
	revision := max(s.revision+1, uint64(time.Now().UnixNano()))
	encoded := encodeRevision(revision)

	samples := make(
		map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample,
		len(m.samples),
	)

	// s and m differ if they have different numbers of samples. Otherwise, the
	// loop below finds whether any sample of m is new or has changed.
	changed = len(m.samples) != len(s.samples)

	for key, sample := range m.samples {
		if old, ok := s.samples[key]; ok {
			// Compare the samples without their revisions.
			sample.SetRevision(old.GetRevision())

			if proto.Equal(old, sample) {
				samples[key] = old
				continue
			}
		}

		sample.SetRevision(encoded)
		samples[key] = sample
		changed = true
	}

	if !changed {
		return s, false
	}

	return SampleSet{samples, revision}, true
}

// Merge returns a sample set that holds the samples of every given sample set.
//
// It panics if two of the sample sets have a sample of the same metric and
// subject.
func Merge(sampleSets ...SampleSet) SampleSet {
	var merged SampleSet

	count := 0
	for _, s := range sampleSets {
		count += len(s.samples)
	}

	merged.samples = make(
		map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample,
		count,
	)

	for _, s := range sampleSets {
		for key, sample := range s.samples {
			if _, ok := merged.samples[key]; ok {
				panic(fmt.Sprintf(
					"two sample sets have a sample of %s and subject %x",
					key.Metric,
					key.Subject,
				))
			}

			merged.samples[key] = sample
		}

		merged.revision = max(merged.revision, s.revision)
	}

	return merged
}

// encodeRevision returns the revision as a fixed-width, big-endian integer.
func encodeRevision(revision uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, revision)
}
