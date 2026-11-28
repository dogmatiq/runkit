package metrics_test

import (
	"testing"
	"uuid"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/enginekit/enginetest/stubs"
	"github.com/dogmatiq/enginekit/message"
	"github.com/dogmatiq/runkit/internal/x/xconfig"
)

// handlersApp is an application with one aggregate, one integration and one
// process, for tests that need real handler keys and message type IDs. The
// aggregate handles one type of command. The integration handles another, which
// the process executes. The process also schedules a deadline.
type handlersApp struct {
	Config *config.Application

	AggregateKey   uuid.UUID
	IntegrationKey uuid.UUID
	ProcessKey     uuid.UUID

	// AggregateCommandTypeID is the ID of the type of command that the
	// aggregate handles.
	AggregateCommandTypeID uuid.UUID

	// IntegrationCommandTypeID is the ID of the type of command that the
	// integration handles.
	IntegrationCommandTypeID uuid.UUID

	// DeadlineTypeID is the ID of the type of deadline that the process
	// schedules.
	DeadlineTypeID uuid.UUID
}

// newHandlersApp returns a new [handlersApp].
func newHandlersApp(t testing.TB) handlersApp {
	t.Helper()

	cfg, _, err := xconfig.FromApplication(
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

	app := handlersApp{Config: cfg}

	for _, h := range cfg.Handlers() {
		key := h.Identity().GetKey().AsStd()

		switch h.Identity().GetName() {
		case "<aggregate>":
			app.AggregateKey = key
		case "<integration>":
			app.IntegrationKey = key
		case "<process>":
			app.ProcessKey = key
		}
	}

	typeIDs := map[string]uuid.UUID{}
	for route := range cfg.RouteSet().Routes() {
		typeIDs[route.MessageTypeName.Get()] = route.MessageTypeID.Get().AsStd()
	}

	app.AggregateCommandTypeID = typeIDs[string(message.NameFor[*stubs.CommandStub[stubs.TypeA]]())]
	app.IntegrationCommandTypeID = typeIDs[string(message.NameFor[*stubs.CommandStub[stubs.TypeB]]())]
	app.DeadlineTypeID = typeIDs[string(message.NameFor[*stubs.DeadlineStub[stubs.TypeA]]())]

	return app
}
