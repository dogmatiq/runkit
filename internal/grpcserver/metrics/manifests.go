package metrics

import "github.com/dogmatiq/protobuf/metricsgrpc"

// ClusterManifest is the manifest of the WatchClusterMetrics call.
var ClusterManifest = newManifest(
	nameOf[metricsgrpc.EventStreamLength](),
	nameOf[metricsgrpc.AggregateInstanceEventStreamBindings](),
	nameOf[metricsgrpc.QueueCommandsPending](),
	nameOf[metricsgrpc.QueueCommandsDue](),
	nameOf[metricsgrpc.QueueCommandsFailing](),
	nameOf[metricsgrpc.QueueDeadlinesPending](),
	nameOf[metricsgrpc.QueueDeadlinesDue](),
	nameOf[metricsgrpc.QueueDeadlinesFailing](),
	nameOf[metricsgrpc.HandlerCommandsPending](),
	nameOf[metricsgrpc.HandlerCommandsDue](),
	nameOf[metricsgrpc.HandlerCommandsFailing](),
	nameOf[metricsgrpc.HandlerDeadlinesPending](),
	nameOf[metricsgrpc.HandlerDeadlinesDue](),
	nameOf[metricsgrpc.HandlerDeadlinesFailing](),
	nameOf[metricsgrpc.ProcessInstanceQueueBindings](),
)

// NodeManifest is the manifest of the WatchNodeMetrics call.
var NodeManifest = newManifest()
