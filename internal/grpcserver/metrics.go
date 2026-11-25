package grpcserver

import (
	"fmt"
	"log/slog"
	"sync"
	"time"
	"uuid"

	"github.com/dogmatiq/protobuf/configpb"
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/failure"
	"github.com/dogmatiq/runkit/internal/grpcserver/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MetricsService provides the [metricsgrpc.MetricsAPI] service, which reports
// metrics about the engine to clients.
//
// The service has one [metrics.Collector] for each of its two calls. A
// collector measures the engine while at least one call is in progress, and the
// service sends the changes to every call that the collector serves.
//
// WatchClusterMetrics reports these metrics:
//
//   - [metricsgrpc.EventStreamLength]
//   - [metricsgrpc.AggregateInstanceEventStreamBindings]
//
// WatchNodeMetrics reports no metrics.
type MetricsService struct {
	metricsgrpc.UnimplementedMetricsAPIServer

	// ClusterGroups is the list of groups that report the metrics of
	// [metrics.ClusterManifest].
	ClusterGroups []metrics.Group

	// NodeID is the ID of the engine's node.
	NodeID uuid.UUID

	// ClusterID is the ID of the engine's cluster.
	ClusterID uuid.UUID

	// Application is the configuration of the engine's application.
	Application *configpb.Application

	// MinInterval is the shortest time between the starts of two measurements
	// of one group of metrics. It must be positive.
	MinInterval time.Duration

	// MaxDutyCycle is the largest fraction of the time that the service may
	// spend measuring one group of metrics. It must be above 0 and at most 1.
	//
	// For example, if it is 0.1, the next measurement starts at least 20
	// seconds after the start of a measurement that took 2 seconds.
	MaxDutyCycle float64

	// EngineFailurePolicy is how the service responds to failures to measure
	// the engine's metrics.
	EngineFailurePolicy failure.Policy

	// EngineLogger is the target for log messages produced by the service.
	EngineLogger *slog.Logger

	// collectorsOnce makes the clusterCollector and nodeCollector fields the
	// first time that a call needs them.
	collectorsOnce sync.Once

	// clusterCollector measures the metrics that WatchClusterMetrics reports.
	clusterCollector *metrics.Collector

	// nodeCollector measures the metrics that WatchNodeMetrics reports.
	nodeCollector *metrics.Collector
}

// WatchClusterMetrics implements the WatchClusterMetrics method of
// [metricsgrpc.MetricsAPIServer].
func (s *MetricsService) WatchClusterMetrics(
	_ *metricsgrpc.WatchClusterMetricsRequest,
	res grpc.ServerStreamingServer[metricsgrpc.WatchMetricsResponse],
) error {
	clusterCollector, _ := s.collectors()
	return s.watch(res, clusterCollector, metrics.ClusterManifest)
}

// WatchNodeMetrics implements the WatchNodeMetrics method of
// [metricsgrpc.MetricsAPIServer].
func (s *MetricsService) WatchNodeMetrics(
	_ *metricsgrpc.WatchNodeMetricsRequest,
	res grpc.ServerStreamingServer[metricsgrpc.WatchMetricsResponse],
) error {
	_, nodeCollector := s.collectors()
	return s.watch(res, nodeCollector, metrics.NodeManifest)
}

// collectors returns the collectors of the cluster call and the node call.
func (s *MetricsService) collectors() (clusterCollector, nodeCollector *metrics.Collector) {
	s.collectorsOnce.Do(func() {
		s.clusterCollector = &metrics.Collector{
			Groups:              s.ClusterGroups,
			MinInterval:         s.MinInterval,
			MaxDutyCycle:        s.MaxDutyCycle,
			EngineFailurePolicy: s.EngineFailurePolicy,
			EngineLogger:        s.EngineLogger,
		}

		s.nodeCollector = &metrics.Collector{
			MinInterval:         s.MinInterval,
			MaxDutyCycle:        s.MaxDutyCycle,
			EngineFailurePolicy: s.EngineFailurePolicy,
			EngineLogger:        s.EngineLogger,
		}
	})

	return s.clusterCollector, s.nodeCollector
}

// watch serves one call. It sends the preamble for the manifest, and then each
// change that the collector publishes, until the call ends or the collector
// publishes an error.
func (s *MetricsService) watch(
	res grpc.ServerStreamingServer[metricsgrpc.WatchMetricsResponse],
	collector *metrics.Collector,
	manifest metrics.Manifest,
) error {
	result, release := collector.Acquire()
	defer release()

	if err := res.Send(s.preamble(manifest)); err != nil {
		return fmt.Errorf("unable to send preamble: %w", err)
	}

	// sent is the sample set that the call last sent the changes of.
	var sent metrics.SampleSet

	for {
		latest, changed := result.Load()

		if latest.Err != nil {
			// The error is in the engine's log. The client receives a fixed
			// message instead.
			return status.Error(
				codes.Unavailable,
				"runkit is unable to measure its metrics",
			)
		}

		for message := range latest.Samples.ChangesSince(sent) {
			if err := res.Send(message); err != nil {
				return fmt.Errorf("unable to send sample: %w", err)
			}
		}

		sent = latest.Samples

		select {
		case <-res.Context().Done():
			return res.Context().Err()
		case <-changed:
		}
	}
}

// preamble returns the first response of every call, for the given manifest.
func (s *MetricsService) preamble(
	manifest metrics.Manifest,
) *metricsgrpc.WatchMetricsResponse {
	return metricsgrpc.NewWatchMetricsResponseBuilder().
		WithPreamble(
			metricsgrpc.NewWatchMetricsResponse_PreambleBuilder().
				WithId(uuidpb.FromStd(s.NodeID)).
				WithClusterId(uuidpb.FromStd(s.ClusterID)).
				WithApplication(s.Application).
				WithSupportedMetrics(manifest.Names()).
				Build(),
		).
		Build()
}
