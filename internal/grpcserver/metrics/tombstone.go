package metrics

import (
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"google.golang.org/protobuf/proto"
)

// tombstoneFor returns a copy of the given sample with a tombstone in place of
// its metric's value.
//
// The copy has the given revision, which must be greater than the sample's.
func tombstoneFor(
	sample *metricsgrpc.WatchMetricsResponse_Sample,
	revision []byte,
) *metricsgrpc.WatchMetricsResponse_Sample {
	if metricsgrpc.CompareRevisions(revision, sample.GetRevision()) <= 0 {
		panic("the revision of a tombstone must be greater than the sample's")
	}

	replacement := proto.CloneOf(sample)
	replacement.SetRevision(revision)
	replacement.MetricInterface().MarkAsTombstone()

	return replacement
}
