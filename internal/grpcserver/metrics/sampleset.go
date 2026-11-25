package metrics

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"iter"
	"time"

	"github.com/dogmatiq/protobuf/metricsgrpc"
)

// sampleKey identifies the metric and the subject of a sample. A sample
// replaces the earlier samples that have the same key.
type sampleKey struct {
	MetricIndex uint32
	Subject     string
}

// keyOf returns the key of a sample.
func keyOf(s *metricsgrpc.WatchMetricsResponse_Sample) sampleKey {
	return sampleKey{s.GetMetricIndex(), string(s.GetSubject())}
}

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

// ChangesSince returns, in any order, the messages that bring a reader of the
// earlier sample set up to date. It returns a Sample for each sample that is
// new or replaces one, and a [metricsgrpc.WatchMetricsResponse_Tombstone] for
// each sample that the earlier sample set has and this sample set leaves out.
// Every Tombstone has the revision of this sample set.
func (s SampleSet) ChangesSince(
	earlier SampleSet,
) iter.Seq[*metricsgrpc.WatchMetricsResponse] {
	return func(yield func(*metricsgrpc.WatchMetricsResponse) bool) {
		for key, sample := range s.samples {
			if earlier.samples[key] != sample {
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
						WithTombstone(
							metricsgrpc.NewWatchMetricsResponse_TombstoneBuilder().
								WithMetricIndex(sample.GetMetricIndex()).
								WithSubject(sample.GetSubject()).
								WithRevision(encodeRevision(s.revision)).
								Build(),
						).
						Build(),
				) {
					return
				}
			}
		}
	}
}

// AfterMeasuring returns the sample set that follows the given measurement. The
// result has exactly the measurement's samples, so it drops any sample of the
// sample set that the measurement lacks.
//
// The samples that differ from the sample set's get a revision, which is the
// current time, raised above the sample set's revision if needed. The result
// takes ownership of them. If a sample has the value of the sample set's sample
// for the same metric and subject, the result keeps the sample set's sample.
//
// The second result is true if the result differs from the sample set. If it is
// false, the first result is the sample set itself.
func (s SampleSet) AfterMeasuring(m *Measurement) (SampleSet, bool) {
	revision := max(s.revision+1, uint64(time.Now().UnixNano()))
	encoded := encodeRevision(revision)

	next := make(
		map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample,
		len(m.samples),
	)

	// The measurement has no two samples of one metric and subject, so equal
	// counts and no new or replaced sample mean the same samples.
	changed := len(m.samples) != len(s.samples)

	for _, sample := range m.samples {
		key := keyOf(sample)

		if old, ok := s.samples[key]; ok && bytes.Equal(old.GetValue(), sample.GetValue()) {
			next[key] = old
			continue
		}

		sample.SetRevision(encoded)
		next[key] = sample
		changed = true
	}

	if !changed {
		return s, false
	}

	return SampleSet{next, revision}, true
}

// Merge returns a sample set with the samples of every given sample set. Given
// none, it returns a sample set with no samples.
//
// The result holds the given sample sets' own samples, not copies. Two merges
// that hold one sample therefore have no change between them for that sample in
// [SampleSet.ChangesSince].
//
// The revision of the result is the highest revision among the given sample
// sets. When a merge lacks any sample of the merge before it, the Tombstone for
// the sample has a revision above the sample's.
//
// It panics if two sample sets have a sample of the same metric and subject.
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
					"two sample sets have a sample of metric %d and subject %x",
					key.MetricIndex,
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
