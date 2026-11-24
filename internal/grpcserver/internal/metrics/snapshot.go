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

// Snapshot holds the samples of the latest measurement that changed anything,
// one for each metric and subject.
//
// The zero value is the snapshot before the first measurement.
// [Snapshot.AfterMeasuring] and [Merge] return every other snapshot. A snapshot
// stays the same after that, so any number of readers can hold the same one.
type Snapshot struct {
	samples  map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample
	revision uint64
}

// ChangesSince returns, in any order, the messages that bring a reader of the
// earlier snapshot up to date. It returns a Sample for each sample that is new
// or replaces one, and a [metricsgrpc.WatchMetricsResponse_Tombstone] for each
// sample that the earlier snapshot has and this snapshot leaves out. Every
// Tombstone has the revision of this snapshot.
func (s Snapshot) ChangesSince(
	earlier Snapshot,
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

// AfterMeasuring returns the snapshot that follows the given measurement. The
// result has exactly the measurement's samples, so it drops any sample of the
// snapshot that the measurement lacks.
//
// The samples that differ from the snapshot's get a revision, which is the
// current time, raised above the snapshot's revision if needed. The result takes
// ownership of them. If a sample has the value of the snapshot's sample for the
// same metric and subject, the result keeps the snapshot's sample.
//
// The second result is true if the result differs from the snapshot. If it is
// false, the first result is the snapshot itself.
func (s Snapshot) AfterMeasuring(m *Measurement) (Snapshot, bool) {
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

	return Snapshot{next, revision}, true
}

// Merge returns a snapshot with the samples of every given snapshot. Given
// none, it returns a snapshot with no samples.
//
// The result holds the given snapshots' own samples, not copies. Two merges that
// hold one sample therefore have no change between them for that sample in
// [Snapshot.ChangesSince].
//
// The revision of the result is the highest revision among the given snapshots.
// When a merge lacks any sample of the merge before it, the Tombstone for the
// sample has a revision above the sample's.
//
// It panics if two snapshots have a sample of the same metric and subject.
func Merge(snapshots ...Snapshot) Snapshot {
	var merged Snapshot

	count := 0
	for _, s := range snapshots {
		count += len(s.samples)
	}

	merged.samples = make(
		map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample,
		count,
	)

	for _, s := range snapshots {
		for key, sample := range s.samples {
			if _, ok := merged.samples[key]; ok {
				panic(fmt.Sprintf(
					"two snapshots have a sample of metric %d and subject %x",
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
