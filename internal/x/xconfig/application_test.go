package xconfig_test

import (
	"runtime/debug"
	"slices"
	"testing"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/enginetest/stubs"
	"github.com/dogmatiq/enginekit/message"
	"github.com/dogmatiq/protobuf/configpb"

	. "github.com/dogmatiq/runkit/internal/x/xconfig"
)

func TestFromApplication(t *testing.T) {
	var (
		commandA  = string(message.NameFor[*stubs.CommandStub[stubs.TypeA]]())
		commandB  = string(message.NameFor[*stubs.CommandStub[stubs.TypeB]]())
		eventA    = string(message.NameFor[*stubs.EventStub[stubs.TypeA]]())
		eventB    = string(message.NameFor[*stubs.EventStub[stubs.TypeB]]())
		deadlineA = string(message.NameFor[*stubs.DeadlineStub[stubs.TypeA]]())
	)

	native, app, err := FromApplication(
		&stubs.ApplicationStub{
			ConfigureFunc: func(c dogma.ApplicationConfigurer) {
				c.Identity("<app>", "d9a1f0c4-6b1e-4f6b-8d52-1c3a7e5b9f10")
				c.Routes(
					dogma.ViaAggregate(
						&stubs.AggregateMessageHandlerStub[*stubs.AggregateRootStub]{
							ConfigureFunc: func(c dogma.AggregateConfigurer) {
								c.Identity("<aggregate>", "0f4e2a77-1d3c-4a58-9b6e-2e8c5d7a1b31")
								c.Routes(
									dogma.HandlesCommand[*stubs.CommandStub[stubs.TypeA]](),
									dogma.RecordsEvent[*stubs.EventStub[stubs.TypeA]](),
								)
							},
						},
					),
					dogma.ViaProcess(
						&stubs.ProcessMessageHandlerStub[*stubs.ProcessRootStub]{
							ConfigureFunc: func(c dogma.ProcessConfigurer) {
								c.Identity("<process>", "5c2d9e18-7a4b-4c63-8e0f-3b1a6d4c8e42")
								c.Routes(
									dogma.HandlesEvent[*stubs.EventStub[stubs.TypeA]](),
									dogma.ExecutesCommand[*stubs.CommandStub[stubs.TypeB]](),
									dogma.SchedulesDeadline[*stubs.DeadlineStub[stubs.TypeA]](),
								)
							},
						},
					),
					dogma.ViaIntegration(
						&stubs.IntegrationMessageHandlerStub{
							ConfigureFunc: func(c dogma.IntegrationConfigurer) {
								c.Identity("<integration>", "a37b6c10-8e2d-4d79-9f41-4c2b7e6d9a53")
								c.Routes(
									dogma.HandlesCommand[*stubs.CommandStub[stubs.TypeB]](),
									dogma.RecordsEvent[*stubs.EventStub[stubs.TypeB]](),
								)
								c.ConcurrencyPreference(dogma.MinimizeConcurrency)
								c.Disable()
							},
						},
					),
					dogma.ViaProjection(
						&stubs.ProjectionMessageHandlerStub{
							ConfigureFunc: func(c dogma.ProjectionConfigurer) {
								c.Identity("<projection>", "e84c7d21-9f3e-4e8a-a052-5d3c8f7e0b64")
								c.Routes(
									dogma.HandlesEvent[*stubs.EventStub[stubs.TypeA]](),
									dogma.HandlesEvent[*stubs.EventStub[stubs.TypeB]](),
								)
							},
						},
					),
				)
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	handlers := map[string]*configpb.Handler{}
	for _, h := range app.GetHandlers() {
		handlers[h.GetIdentity().GetName()] = h
	}

	t.Run("it gives the application's identity, version and Go type", func(t *testing.T) {
		if got, want := app.GetIdentity().GetName(), "<app>"; got != want {
			t.Fatalf("unexpected name: got %q, want %q", got, want)
		}

		if got, want := app.GetIdentity().GetKey().AsStd().String(), "d9a1f0c4-6b1e-4f6b-8d52-1c3a7e5b9f10"; got != want {
			t.Fatalf("unexpected key: got %s, want %s", got, want)
		}

		if app.GetGoType() == "" {
			t.Fatal("expected the application's Go type")
		}

		// The application's type is a stub from enginekit, so its version is the
		// version of that module in the test binary.
		info, ok := debug.ReadBuildInfo()
		if !ok {
			t.Fatal("the test binary has no build info")
		}

		var want string
		for _, m := range info.Deps {
			if m.Path == "github.com/dogmatiq/enginekit" {
				want = m.Version
			}
		}

		if want == "" {
			t.Fatal("the build info lists no version of enginekit")
		}

		if got := app.GetVersion(); got != want {
			t.Fatalf("unexpected version: got %q, want %q", got, want)
		}
	})

	t.Run("it returns the configuration of the application", func(t *testing.T) {
		if got, want := native.Identity().GetName(), "<app>"; got != want {
			t.Fatalf("unexpected name: got %q, want %q", got, want)
		}
	})

	t.Run("it gives every handler", func(t *testing.T) {
		if got, want := len(handlers), 4; got != want {
			t.Fatalf("unexpected number of handlers: got %d, want %d", got, want)
		}

		for name, h := range handlers {
			if h.GetGoType() == "" {
				t.Fatalf("expected the Go type of %s", name)
			}
		}
	})

	t.Run("it gives each message type that the application uses, once", func(t *testing.T) {
		type description struct {
			Name string
			Kind configpb.MessageKind
		}

		want := map[string]description{
			commandA:  {"CommandStub[github.com/dogmatiq/enginekit/enginetest/stubs.TypeA]", configpb.MessageKind_MESSAGE_KIND_COMMAND},
			commandB:  {"CommandStub[github.com/dogmatiq/enginekit/enginetest/stubs.TypeB]", configpb.MessageKind_MESSAGE_KIND_COMMAND},
			eventA:    {"EventStub[github.com/dogmatiq/enginekit/enginetest/stubs.TypeA]", configpb.MessageKind_MESSAGE_KIND_EVENT},
			eventB:    {"EventStub[github.com/dogmatiq/enginekit/enginetest/stubs.TypeB]", configpb.MessageKind_MESSAGE_KIND_EVENT},
			deadlineA: {"DeadlineStub[github.com/dogmatiq/enginekit/enginetest/stubs.TypeA]", configpb.MessageKind_MESSAGE_KIND_DEADLINE},
		}

		got := app.GetMessageTypes()

		if len(got) != len(want) {
			t.Fatalf("unexpected message types: got %d, want %d", len(got), len(want))
		}

		ids := map[string]struct{}{}

		for _, m := range got {
			id := m.GetId().AsStd().String()
			if _, ok := ids[id]; ok {
				t.Fatalf("message type %s is listed twice", id)
			}
			ids[id] = struct{}{}

			w, ok := want[m.GetQualifiedName()]
			if !ok {
				t.Fatalf("unexpected message type %q", m.GetQualifiedName())
			}

			if m.GetName() != w.Name || m.GetKind() != w.Kind {
				t.Fatalf(
					"unexpected %s: got name %q and kind %s, want name %q and kind %s",
					m.GetQualifiedName(),
					m.GetName(),
					m.GetKind(),
					w.Name,
					w.Kind,
				)
			}
		}
	})

	t.Run("it gives the type of each handler", func(t *testing.T) {
		want := map[string]configpb.HandlerType{
			"<aggregate>":   configpb.HandlerType_HANDLER_TYPE_AGGREGATE,
			"<process>":     configpb.HandlerType_HANDLER_TYPE_PROCESS,
			"<integration>": configpb.HandlerType_HANDLER_TYPE_INTEGRATION,
			"<projection>":  configpb.HandlerType_HANDLER_TYPE_PROJECTION,
		}

		for name, handlerType := range want {
			if got := handlers[name].GetType(); got != handlerType {
				t.Fatalf("unexpected type of %s: got %s, want %s", name, got, handlerType)
			}
		}
	})

	t.Run("it gives the routes of each handler", func(t *testing.T) {
		qualifiedNames := map[string]string{}
		for _, m := range app.GetMessageTypes() {
			qualifiedNames[m.GetId().AsStd().String()] = m.GetQualifiedName()
		}

		want := map[string]map[configpb.RouteType][]string{
			"<aggregate>": {
				configpb.RouteType_ROUTE_TYPE_HANDLES_COMMAND: {commandA},
				configpb.RouteType_ROUTE_TYPE_RECORDS_EVENT:   {eventA},
			},
			"<process>": {
				configpb.RouteType_ROUTE_TYPE_HANDLES_EVENT:      {eventA},
				configpb.RouteType_ROUTE_TYPE_EXECUTES_COMMAND:   {commandB},
				configpb.RouteType_ROUTE_TYPE_SCHEDULES_DEADLINE: {deadlineA},
			},
			"<integration>": {
				configpb.RouteType_ROUTE_TYPE_HANDLES_COMMAND: {commandB},
				configpb.RouteType_ROUTE_TYPE_RECORDS_EVENT:   {eventB},
			},
			"<projection>": {
				configpb.RouteType_ROUTE_TYPE_HANDLES_EVENT: {eventA, eventB},
			},
		}

		for name, byType := range want {
			got := map[configpb.RouteType][]string{}

			for _, r := range handlers[name].GetRoutes() {
				qualified, ok := qualifiedNames[r.GetMessageTypeId().AsStd().String()]
				if !ok {
					t.Fatalf("%s has a route for a message type that the application doesn't list", name)
				}

				got[r.GetRouteType()] = append(got[r.GetRouteType()], qualified)
			}

			if len(got) != len(byType) {
				t.Fatalf("unexpected routes of %s: got %v, want %v", name, got, byType)
			}

			for routeType, names := range byType {
				if !sameSet(got[routeType], names) {
					t.Fatalf("unexpected %s routes of %s: got %v, want %v", routeType, name, got[routeType], names)
				}
			}
		}
	})

	t.Run("it gives a concurrency preference only to integration and projection handlers", func(t *testing.T) {
		want := map[string]configpb.ConcurrencyPreference{
			"<aggregate>":   configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_UNSPECIFIED,
			"<process>":     configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_UNSPECIFIED,
			"<integration>": configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_MINIMIZE,
			"<projection>":  configpb.ConcurrencyPreference_CONCURRENCY_PREFERENCE_MAXIMIZE,
		}

		for name, preference := range want {
			if got := handlers[name].GetConcurrencyPreference(); got != preference {
				t.Fatalf("unexpected concurrency preference of %s: got %s, want %s", name, got, preference)
			}
		}
	})

	t.Run("it says which handlers are disabled", func(t *testing.T) {
		for name, h := range handlers {
			if got, want := h.GetIsDisabled(), name == "<integration>"; got != want {
				t.Fatalf("unexpected disabled flag of %s: got %t, want %t", name, got, want)
			}
		}
	})

	t.Run("it leaves out whether a projection supports compaction or reset", func(t *testing.T) {
		h := handlers["<projection>"]

		if h.HasSupportsCompaction() || h.HasSupportsReset() {
			t.Fatal("expected neither to be present")
		}
	})
}

func TestFromApplication_invalid(t *testing.T) {
	t.Run("it returns an error and no configuration if the application is not valid", func(t *testing.T) {
		native, app, err := FromApplication(&stubs.ApplicationStub{})
		if err == nil {
			t.Fatal("expected an error")
		}

		if native != nil || app != nil {
			t.Fatal("expected no configuration")
		}
	})
}

// sameSet returns true if a and b hold the same strings, in any order.
func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}

	for _, s := range a {
		if !slices.Contains(b, s) {
			return false
		}
	}

	return true
}
