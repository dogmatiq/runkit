// Package xconfigpb converts the engine's application configuration into the
// types of [configpb], which is the form that gRPC clients receive.
package xconfigpb

import (
	"runtime/debug"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/enginekit/message"
	"github.com/dogmatiq/protobuf/configpb"
)

// VersionOf returns the version of the application that built the binary
// described by info. It is empty if the build recorded none.
//
// When a binary is built in a version control repository, Go records a version
// for it: the latest tag, or a pseudo-version that names the commit, with a
// "+dirty" suffix if the working tree has uncommitted changes. Builds that
// can't record one, such as "go run", leave "(devel)".
func VersionOf(info *debug.BuildInfo) string {
	if info.Main.Version == "(devel)" {
		return ""
	}

	return info.Main.Version
}

// FromApplication returns the [configpb.Application] that describes app, which
// has the given version, to a client.
//
// The description leaves out what the configuration does not hold: whether a
// projection handler supports compaction or reset.
func FromApplication(
	app *config.Application,
	version string,
) *configpb.Application {
	messages := map[string]configpb.MessageKind{}

	for route := range app.RouteSet().Routes() {
		if name, routeType, ok := resolve(route); ok {
			messages[name] = messageKindOf(routeType)
		}
	}

	var handlers []*configpb.Handler
	for _, h := range app.Handlers() {
		handlers = append(handlers, fromHandler(h))
	}

	b := configpb.NewApplicationBuilder().
		WithIdentity(app.Identity()).
		WithVersion(version).
		WithHandlers(handlers).
		WithMessages(messages)

	if name, ok := app.EntityProperties().TypeName.TryGet(); ok {
		b.WithGoType(name)
	}

	return b.Build()
}

// fromHandler returns the [configpb.Handler] that describes h to a client.
func fromHandler(h config.Handler) *configpb.Handler {
	usages := map[string]*configpb.MessageUsage{}

	for route := range h.RouteSet().Routes() {
		name, routeType, ok := resolve(route)
		if !ok {
			continue
		}

		direction := routeType.Direction()

		usages[name] = configpb.NewMessageUsageBuilder().
			WithIsConsumed(direction.Has(config.InboundDirection)).
			WithIsProduced(direction.Has(config.OutboundDirection)).
			Build()
	}

	b := configpb.NewHandlerBuilder().
		WithIdentity(h.Identity()).
		WithType(
			config.MapByHandlerType(
				h.HandlerType(),
				configpb.HandlerType_HANDLER_TYPE_AGGREGATE,
				configpb.HandlerType_HANDLER_TYPE_PROCESS,
				configpb.HandlerType_HANDLER_TYPE_INTEGRATION,
				configpb.HandlerType_HANDLER_TYPE_PROJECTION,
			),
		).
		WithMessages(usages).
		WithIsDisabled(h.IsDisabled()).
		WithConcurrencyPreference(concurrencyPreferenceOf(h))

	if name, ok := h.HandlerProperties().TypeName.TryGet(); ok {
		b.WithGoType(name)
	}

	return b.Build()
}

// resolve returns the message type name and the type of the given route. The
// result is false if the route lacks either.
func resolve(r *config.Route) (string, config.RouteType, bool) {
	name, hasName := r.MessageTypeName.TryGet()
	routeType, hasType := r.RouteType.TryGet()

	return name, routeType, hasName && hasType
}

// messageKindOf returns the kind of message that a route of the given type
// carries.
func messageKindOf(t config.RouteType) configpb.MessageKind {
	return message.MapByKind(
		t.MessageKind(),
		configpb.MessageKind_MESSAGE_KIND_COMMAND,
		configpb.MessageKind_MESSAGE_KIND_EVENT,
		configpb.MessageKind_MESSAGE_KIND_DEADLINE,
	)
}

// concurrencyPreferenceOf returns the concurrency preference of h. Only
// integration and projection handlers have one.
func concurrencyPreferenceOf(h config.Handler) configpb.ConcurrencyPreference {
	return config.MapByHandlerTypeOf(
		h,
		func(*config.Aggregate) configpb.ConcurrencyPreference {
			return configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_UNSPECIFIED
		},
		func(*config.Process) configpb.ConcurrencyPreference {
			return configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_UNSPECIFIED
		},
		func(h *config.Integration) configpb.ConcurrencyPreference {
			return fromDogma(h.ConcurrencyPreference())
		},
		func(h *config.Projection) configpb.ConcurrencyPreference {
			return fromDogma(h.ConcurrencyPreference())
		},
	)
}

// fromDogma returns the [configpb.ConcurrencyPreference] for p.
func fromDogma(p dogma.ConcurrencyPreference) configpb.ConcurrencyPreference {
	switch p {
	case dogma.MaximizeConcurrency:
		return configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_MAXIMIZE
	case dogma.MinimizeConcurrency:
		return configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_MINIMIZE
	default:
		panic("unrecognized concurrency preference")
	}
}
