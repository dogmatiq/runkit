package metrics

import "github.com/dogmatiq/protobuf/metricsgrpc"

// ClusterManifest is the manifest of the WatchClusterMetrics call.
var ClusterManifest = newManifest(
	nameOf[metricsgrpc.EventStreamLength](),
	nameOf[metricsgrpc.AggregateInstanceEventStreamBindings](),
	nameOf[metricsgrpc.ProcessInstanceQueueBindings](),
)

// NodeManifest is the manifest of the WatchNodeMetrics call.
var NodeManifest = newManifest()
