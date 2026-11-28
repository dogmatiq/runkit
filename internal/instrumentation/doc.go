// Package instrumentation counts what the engine keeps in its database, for the
// metrics that the engine reports. It uses no metrics protocol, so each part of
// the engine that reports metrics, such as the MetricsAPI service, maps the
// values to its own form.
package instrumentation
