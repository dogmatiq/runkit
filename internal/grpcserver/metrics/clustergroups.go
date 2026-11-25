package metrics

import (
	"fmt"
	"slices"
	"uuid"

	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// ClusterGroups returns the [Group] values that report the metrics of
// [ClusterManifest]. The groups run their checks with q. The map
// commandHandlerKeys gives the key of the handler of each command type, by the
// type's ID, as [QueuedMessages] needs.
//
// It panics if no group reports one of the manifest's metrics.
func ClusterGroups(
	q xsql.Querier,
	commandHandlerKeys map[uuid.UUID]uuid.UUID,
) []Group {
	groups := []Group{
		EventStreamLengths(q),
		AggregateInstanceEventStreamBindings(q),
		QueuedMessages(q, commandHandlerKeys),
		ProcessInstanceQueueBindings(q),
	}

	for index, name := range ClusterManifest.names {
		reported := slices.ContainsFunc(
			groups,
			func(g Group) bool { return g.reports(uint32(index)) },
		)

		if !reported {
			panic(fmt.Sprintf("no group reports %s", name))
		}
	}

	return groups
}
