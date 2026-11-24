package xconfigpb_test

import (
	"runtime/debug"
	"testing"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config/runtimeconfig"
	"github.com/dogmatiq/enginekit/enginetest/stubs"
	"github.com/dogmatiq/enginekit/message"
	"github.com/dogmatiq/protobuf/configpb"

	. "github.com/dogmatiq/runkit/internal/x/xconfigpb"
)

func TestVersionOf(t *testing.T) {
	cases := []struct {
		Name    string
		Version string
		Want    string
	}{
		{
			Name:    "a release",
			Version: "v1.2.3",
			Want:    "v1.2.3",
		},
		{
			Name:    "a pseudo-version of a commit with uncommitted changes",
			Version: "v0.0.0-20261124230019-37c6c4a73d43+dirty",
			Want:    "v0.0.0-20261124230019-37c6c4a73d43+dirty",
		},
		{
			Name:    "a build that recorded no version",
			Version: "(devel)",
			Want:    "",
		},
		{
			Name:    "a binary without a version",
			Version: "",
			Want:    "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			info := &debug.BuildInfo{
				Main: debug.Module{
					Version: tc.Version,
				},
			}

			if got := VersionOf(info); got != tc.Want {
				t.Fatalf("unexpected version: got %q, want %q", got, tc.Want)
			}
		})
	}
}

func TestFromApplication(t *testing.T) {
	var (
		commandA  = string(message.NameFor[*stubs.CommandStub[stubs.TypeA]]())
		commandB  = string(message.NameFor[*stubs.CommandStub[stubs.TypeB]]())
		eventA    = string(message.NameFor[*stubs.EventStub[stubs.TypeA]]())
		eventB    = string(message.NameFor[*stubs.EventStub[stubs.TypeB]]())
		deadlineA = string(message.NameFor[*stubs.DeadlineStub[stubs.TypeA]]())
	)

	app := FromApplication(
		runtimeconfig.FromApplication(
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
		),
		"<version>",
	)

	handlers := map[string]*configpb.Handler{}
	for _, h := range app.GetHandlers() {
		handlers[h.GetIdentity().GetName()] = h
	}

	t.Run("it describes the application's identity, version and Go type", func(t *testing.T) {
		if got, want := app.GetIdentity().GetName(), "<app>"; got != want {
			t.Fatalf("unexpected name: got %q, want %q", got, want)
		}

		if got, want := app.GetIdentity().GetKey().AsStd().String(), "d9a1f0c4-6b1e-4f6b-8d52-1c3a7e5b9f10"; got != want {
			t.Fatalf("unexpected key: got %s, want %s", got, want)
		}

		if app.GetGoType() == "" {
			t.Fatal("expected the application's Go type")
		}

		if got, want := app.GetVersion(), "<version>"; got != want {
			t.Fatalf("unexpected version: got %q, want %q", got, want)
		}
	})

	t.Run("it describes every handler", func(t *testing.T) {
		if got, want := len(handlers), 4; got != want {
			t.Fatalf("unexpected number of handlers: got %d, want %d", got, want)
		}

		for name, h := range handlers {
			if h.GetGoType() == "" {
				t.Fatalf("expected the Go type of %s", name)
			}
		}
	})

	t.Run("it gives the kind of each message type that the application uses", func(t *testing.T) {
		want := map[string]configpb.MessageKind{
			commandA:  configpb.MessageKind_MESSAGE_KIND_COMMAND,
			commandB:  configpb.MessageKind_MESSAGE_KIND_COMMAND,
			eventA:    configpb.MessageKind_MESSAGE_KIND_EVENT,
			eventB:    configpb.MessageKind_MESSAGE_KIND_EVENT,
			deadlineA: configpb.MessageKind_MESSAGE_KIND_DEADLINE,
		}

		got := app.GetMessages()

		if len(got) != len(want) {
			t.Fatalf("unexpected messages: got %v, want %v", got, want)
		}

		for name, kind := range want {
			if got[name] != kind {
				t.Fatalf("unexpected kind of %s: got %s, want %s", name, got[name], kind)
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

	t.Run("it says whether each handler consumes and produces each message type", func(t *testing.T) {
		type usage struct{ Consumed, Produced bool }

		want := map[string]map[string]usage{
			"<aggregate>": {
				commandA: {Consumed: true},
				eventA:   {Produced: true},
			},
			"<process>": {
				eventA:   {Consumed: true},
				commandB: {Produced: true},
				deadlineA: {
					Consumed: true,
					Produced: true,
				},
			},
			"<integration>": {
				commandB: {Consumed: true},
				eventB:   {Produced: true},
			},
			"<projection>": {
				eventA: {Consumed: true},
				eventB: {Consumed: true},
			},
		}

		for name, usages := range want {
			got := handlers[name].GetMessages()

			if len(got) != len(usages) {
				t.Fatalf("unexpected messages of %s: got %v, want %v", name, got, usages)
			}

			for messageName, u := range usages {
				if got[messageName].GetIsConsumed() != u.Consumed ||
					got[messageName].GetIsProduced() != u.Produced {
					t.Fatalf("unexpected usage of %s by %s: got %v, want %v", messageName, name, got[messageName], u)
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
