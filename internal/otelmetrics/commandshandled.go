package otelmetrics

import (
	"context"

	"github.com/dogmatiq/runkit/internal/instrumentation/nodemetrics"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// RegisterCommandsHandled adds an OpenTelemetry counter of the commands that
// each handler has handled on this node, for each command type.
//
// The meter reads the counts from commands each time that it collects its
// metrics. The caller unregisters the counter when the engine stops.
func RegisterCommandsHandled(
	meter metric.Meter,
	commands *nodemetrics.CommandsHandled,
) (metric.Registration, error) {
	counter, err := meter.Int64ObservableCounter(
		"runkit.handler.commands.handled",
		metric.WithDescription("The number of commands that each handler has handled."),
		metric.WithUnit("{command}"),
	)
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(
		func(_ context.Context, o metric.Observer) error {
			counts, _ := commands.Load()

			for k, n := range counts {
				o.ObserveInt64(
					counter,
					int64(n),
					metric.WithAttributes(
						attribute.String("dogma.handler.key", k.HandlerKey.String()),
						attribute.String("dogma.message.type_id", k.MessageTypeID.String()),
					),
				)
			}

			return nil
		},
		counter,
	)
}
