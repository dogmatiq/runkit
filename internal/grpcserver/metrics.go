package grpcserver

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"uuid"

	"github.com/dogmatiq/protobuf/configpb"
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/failure"
	"github.com/dogmatiq/runkit/internal/grpcserver/metrics"
	"github.com/dogmatiq/runkit/internal/instrumentation"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"google.golang.org/grpc"
)

// MetricsService provides the [metricsgrpc.MetricsAPI] service, which reports
// metrics about the engine to clients.
//
// WatchClusterMetrics reports these metrics:
//
//   - [metricsgrpc.EventStreamLength]
//   - [metricsgrpc.AggregateInstanceEventStreamBindings]
//   - [metricsgrpc.ProcessInstanceQueueBindings]
//
// WatchNodeMetrics reports no metrics.
type MetricsService struct {
	metricsgrpc.UnimplementedMetricsAPIServer

	// DB is the database that the service measures.
	DB *sql.DB

	// DutyCycle limits the time that the service spends measuring the
	// database, together with the other pollers that share it.
	DutyCycle *instrumentation.DutyCycle

	// NodeID is the ID of the engine's node.
	NodeID uuid.UUID

	// ClusterID is the ID of the engine's cluster.
	ClusterID uuid.UUID

	// Application is the configuration of the engine's application.
	Application *configpb.Application

	// EngineFailurePolicy is how the service responds to failures to measure
	// the engine's metrics.
	EngineFailurePolicy failure.Policy

	// EngineLogger is the target for log messages produced by the service.
	EngineLogger *slog.Logger

	// init guards creation of clusterMeasurers.
	init sync.Once

	// clusterMeasurers measure the metrics that WatchClusterMetrics reports.
	// All calls of WatchClusterMetrics share them and their pollers. How often
	// the pollers read the database doesn't depend on the number of calls.
	clusterMeasurers []metrics.Measurer
}

// WatchClusterMetrics implements the WatchClusterMetrics method of
// [metricsgrpc.MetricsAPIServer].
func (s *MetricsService) WatchClusterMetrics(
	_ *metricsgrpc.WatchClusterMetricsRequest,
	res grpc.ServerStreamingServer[metricsgrpc.WatchMetricsResponse],
) error {
	return s.watch(res, func(x any) {
		x.NewMeasurer(
			metrics.ReportEventStreamLengths,
			metrics.NameOf[metricsgrpc.EventStreamLength](),
		)

		x.NewMeasurer(
			metrics.ReportAggregateInstanceEventStreamBindings,
			metrics.NameOf[metricsgrpc.AggregateInstanceEventStreamBindings](),
		)

		x.NewMeasurer(
			metrics.ReportProcessInstanceQueueBindings,
			metrics.NameOf[metricsgrpc.ProcessInstanceQueueBindings](),
		)
	})
}

// WatchNodeMetrics implements the WatchNodeMetrics method of
// [metricsgrpc.MetricsAPIServer].
func (s *MetricsService) WatchNodeMetrics(
	_ *metricsgrpc.WatchNodeMetricsRequest,
	res grpc.ServerStreamingServer[metricsgrpc.WatchMetricsResponse],
) error {
	var (
		supportedMetrics []string
		measurers        []metrics.Measurer
	)

	return s.watch(res, supportedMetrics, measurers)
}

// watch serves one call. It sends the preamble, and then the samples of the
// measurers.
func (s *MetricsService) watch(
	res grpc.ServerStreamingServer[metricsgrpc.WatchMetricsResponse],
	supportedMetrics []string,
	measurers []metrics.Measurer,
) error {
	if err := res.Send(s.preamble(supportedMetrics)); err != nil {
		return fmt.Errorf("unable to send preamble: %w", err)
	}

	return metrics.Watch(
		res.Context(),
		supportedMetrics,
		measurers,
		res.Send,
	)
}

// preamble returns the first response of every call.
func (s *MetricsService) preamble(
	supportedMetrics []string,
) *metricsgrpc.WatchMetricsResponse {
	return metricsgrpc.NewWatchMetricsResponseBuilder().
		WithPreamble(
			metricsgrpc.NewWatchMetricsResponse_PreambleBuilder().
				WithId(uuidpb.FromStd(s.NodeID)).
				WithClusterId(uuidpb.FromStd(s.ClusterID)).
				WithApplication(s.Application).
				WithSupportedMetrics(supportedMetrics).
				Build(),
		).
		Build()
}

// newPoller returns a poller that calls poll with the service's database and
// settings.
func (s *MetricsService) newPoller[T any](
	poll func(context.Context, xsql.Querier) (T, error),
) *instrumentation.Poller[T] {
	return &instrumentation.Poller[T]{
		Poll:                poll,
		DB:                  s.DB,
		DutyCycle:           s.DutyCycle,
		EngineFailurePolicy: s.EngineFailurePolicy,
		EngineLogger:        s.EngineLogger,
	}
}
