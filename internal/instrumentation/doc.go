// Package instrumentation measures the engine, for the metrics that the engine
// reports.
//
// The measurements use no metrics protocol. Each part of the engine that
// reports metrics, such as the MetricsAPI service, maps them to its own form.
package instrumentation
