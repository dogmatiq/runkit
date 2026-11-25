package metrics

import (
	"context"
	"fmt"

	"github.com/dogmatiq/protobuf/metricsgrpc"
)

// Group is a set of metrics that are reported together.
//
// A group has a check, which is a function that measures part of the engine and
// reports each result to a [Measurement]. Each call to the check reports every
// sample of the group's metrics. The next sample set drops any sample that a
// call leaves out, and clients receive a
// [metricsgrpc.WatchMetricsResponse_Tombstone] for it.
type Group struct {
	manifest Manifest
	check    func(context.Context, *Measurement) error
	metrics  map[uint32]struct{}
}

// NewGroup returns a group of the check and the metrics with the given names.
// The manifest gives each metric's index.
//
// It panics if the manifest lacks one of the names.
func NewGroup(
	manifest Manifest,
	check func(context.Context, *Measurement) error,
	metrics ...string,
) Group {
	indexes := make(map[uint32]struct{}, len(metrics))

	for _, name := range metrics {
		index, ok := manifest.indexes[name]
		if !ok {
			panic(fmt.Sprintf("%s is not in the manifest", name))
		}

		indexes[uint32(index)] = struct{}{}
	}

	return Group{manifest, check, indexes}
}

// Measure runs the check on a new [Measurement] and returns it. If the check
// returns an error, Measure returns that error and no measurement.
func (g Group) Measure(ctx context.Context) (*Measurement, error) {
	m := &Measurement{
		group:   g,
		samples: map[sampleKey]*metricsgrpc.WatchMetricsResponse_Sample{},
	}

	if err := g.check(ctx, m); err != nil {
		return nil, err
	}

	return m, nil
}

// reports returns true if the group reports the metric with the given index.
func (g Group) reports(index uint32) bool {
	_, ok := g.metrics[index]
	return ok
}
