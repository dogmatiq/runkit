// Package xconfig converts a Dogma application into the engine's configuration
// of it, and into the protobuf form of that configuration, which gRPC clients
// receive.
package xconfig

import (
	"reflect"
	"runtime/debug"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/enginekit/config/runtimeconfig"
	"github.com/dogmatiq/enginekit/message"
	"github.com/dogmatiq/protobuf/configpb"
	"github.com/dogmatiq/runkit/internal/x/xbuildinfo"
)

// FromApplication returns the configuration of app, and the same configuration
// as a [configpb.Application].
//
// It returns an error if the configuration is not valid for executing the
// application, in which case it returns neither configuration.
//
// The [configpb.Application] gives the application's version as the version of
// the module that provides the application's Go type, according to the build
// info of the running binary. It leaves out what the configuration does not hold: whether a
// projection handler supports compaction or reset.
func FromApplication(
	app dogma.Application,
) (*config.Application, *configpb.Application, error) {
	cfg := runtimeconfig.FromApplication(app)

	if err := config.Validate(cfg, config.ForExecution()); err != nil {
		return nil, nil, err
	}

	version := versionOf(app)

	return cfg, toPB(cfg, version), nil
}

// versionOf returns the version of the module that provides the Go type of
// app, or an empty string if the build of the running binary recorded none.
func versionOf(app dogma.Application) string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}

	t := reflect.TypeOf(app)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	pkgPath := t.PkgPath()

	return xbuildinfo.VersionOfPackage(info, pkgPath)
}

// toPB returns the [configpb.Application] form of app, which has the given
// version.
func toPB(app *config.Application, version string) *configpb.Application {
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

// fromHandler returns the [configpb.Handler] form of h.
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
