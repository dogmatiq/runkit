package metrics

import (
	"fmt"
	"slices"

	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// ClusterGroups returns the [Group] values that report the metrics of
// [ClusterManifest]. The groups run their checks with q.
//
// It panics if no group reports one of the manifest's metrics.
func ClusterGroups(q xsql.Querier) []Group {
	groups := []Group{
		EventStreamLengths(q),
		AggregateInstanceEventStreamBindings(q),
		ProcessInstanceQueueBindings(q),
	}

	for _, name := range ClusterManifest.names {
		reported := slices.ContainsFunc(
			groups,
			func(g Group) bool { return g.reports(name) },
		)

		if !reported {
			panic(fmt.Sprintf("no group reports %s", name))
		}
	}

	return groups
}
