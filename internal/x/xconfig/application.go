// Package xconfig converts a Dogma application into the engine's configuration
// of it, and into the protobuf form of that configuration, which gRPC clients
// receive.
package xconfig

import (
	"reflect"
	"runtime/debug"
	"uuid"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/enginekit/config/runtimeconfig"
	"github.com/dogmatiq/enginekit/message"
	"github.com/dogmatiq/protobuf/configpb"
	"github.com/dogmatiq/protobuf/uuidpb"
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
	var handlers []*configpb.Handler
	for _, h := range app.Handlers() {
		handlers = append(handlers, fromHandler(h))
	}

	b := configpb.NewApplicationBuilder().
		WithIdentity(app.Identity()).
		WithVersion(version).
		WithHandlers(handlers).
		WithMessageTypes(messageTypesOf(app))

	if name, ok := app.EntityProperties().TypeName.TryGet(); ok {
		b.WithGoType(name)
	}

	return b.Build()
}

// messageTypesOf returns each message type that a route of app names, once.
func messageTypesOf(app *config.Application) []*configpb.MessageType {
	var types []*configpb.MessageType

	seen := map[uuid.UUID]struct{}{}

	for route := range app.RouteSet().Routes() {
		id := route.MessageTypeID.Get().AsStd()

		if _, ok := seen[id]; ok {
			continue
		}

		seen[id] = struct{}{}
		types = append(types, messageTypeOfRoute(route))
	}

	return types
}

// messageTypeOfRoute returns the [configpb.MessageType] of the message type
// that route is for.
//
// The name is the Go name of the type without its package. The type arguments of
// a generic type keep their packages, as [reflect.Type.Name] gives them.
//
// The route must be valid for executing an application, which is what
// [FromApplication] checks. Such a route has a message type, a message type ID,
// a message type name and a route type.
func messageTypeOfRoute(route *config.Route) *configpb.MessageType {
	goType := route.MessageType.Get().ReflectType()

	// A message type may be a pointer, which has no name of its own.
	if goType.Kind() == reflect.Pointer {
		goType = goType.Elem()
	}

	return configpb.NewMessageTypeBuilder().
		WithId(uuidpb.FromStd(route.MessageTypeID.Get().AsStd())).
		WithName(goType.Name()).
		WithQualifiedName(route.MessageTypeName.Get()).
		WithKind(messageKindToPB(route.RouteType.Get())).
		Build()
}

// fromHandler returns the [configpb.Handler] form of h.
func fromHandler(h config.Handler) *configpb.Handler {
	var routes []*configpb.Route

	for route := range h.RouteSet().Routes() {
		routes = append(routes, routeToPB(route))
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
		WithRoutes(routes).
		WithIsDisabled(h.IsDisabled()).
		WithConcurrencyPreference(concurrencyPreferenceOf(h))

	if name, ok := h.HandlerProperties().TypeName.TryGet(); ok {
		b.WithGoType(name)
	}

	return b.Build()
}

// routeToPB returns the [configpb.Route] form of route.
//
// The route must be valid for executing an application, which is what
// [FromApplication] checks. Such a route has a message type ID and a route
// type.
func routeToPB(route *config.Route) *configpb.Route {
	return configpb.NewRouteBuilder().
		WithMessageTypeId(uuidpb.FromStd(route.MessageTypeID.Get().AsStd())).
		WithRouteType(routeTypeToPB(route.RouteType.Get())).
		Build()
}

// routeTypeToPB returns the [configpb.RouteType] of t.
func routeTypeToPB(t config.RouteType) configpb.RouteType {
	return config.MapByRouteType(
		t,
		configpb.RouteType_ROUTE_TYPE_HANDLES_COMMAND,
		configpb.RouteType_ROUTE_TYPE_HANDLES_EVENT,
		configpb.RouteType_ROUTE_TYPE_EXECUTES_COMMAND,
		configpb.RouteType_ROUTE_TYPE_RECORDS_EVENT,
		configpb.RouteType_ROUTE_TYPE_SCHEDULES_DEADLINE,
	)
}

// messageKindToPB returns the kind of message that a route of the given type
// carries.
func messageKindToPB(t config.RouteType) configpb.MessageKind {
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
