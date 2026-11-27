package metrics

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"
)

// Group is a set of metrics that are reported together.
//
// A group has a check, which is a function that measures part of the engine and
// reports each result to a [Measurement]. Each call to the check reports every
// metric of every subject that the group has. The next sample set drops any
// sample that a call leaves out, and clients receive a sample with no value,
// which is a tombstone, for it.
type Group struct {
	manifest Manifest
	check    func(context.Context, *Measurement) error
	metrics  map[string]struct{}
}

// NewGroup returns a group of the check and the metrics with the given names.
//
// It panics if the manifest lacks one of the names.
func NewGroup(
	manifest Manifest,
	check func(context.Context, *Measurement) error,
	metrics ...string,
) Group {
	names := make(map[string]struct{}, len(metrics))

	for _, name := range metrics {
		if !manifest.has(name) {
			panic(fmt.Sprintf("%s is not in the manifest", name))
		}

		names[name] = struct{}{}
	}

	return Group{manifest, check, names}
}

// Measure runs the check on a new [Measurement] and returns it. If the check
// returns an error, Measure returns that error and no measurement.
func (g Group) Measure(ctx context.Context) (*Measurement, error) {
	m := &Measurement{
		group:   g,
		metrics: map[metricSubject]proto.Message{},
	}

	if err := g.check(ctx, m); err != nil {
		return nil, err
	}

	return m, nil
}

// reports returns true if the group reports the metric with the given name.
func (g Group) reports(name string) bool {
	_, ok := g.metrics[name]
	return ok
}
