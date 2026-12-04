package runkit_test

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dogmatiq/cosyne"
	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/enginetest/stubs"
	"github.com/dogmatiq/protobuf/envelopepb"
	. "github.com/dogmatiq/runkit"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
)

// TestImportAggregateInstance_importedInstanceHandlesLaterCommands verifies
// that an imported instance handles a later command with its imported history
// applied to its root.
func TestImportAggregateInstance_importedInstanceHandlesLaterCommands(t *testing.T) {
	cases := []struct {
		Name string

		// NewFunc creates the aggregate's roots.
		NewFunc func() *stubs.AggregateRootStub

		// DeleteEvents is true if the imported events are deleted before the
		// command is handled, so that only the snapshot can restore the root.
		DeleteEvents bool
	}{
		{
			Name:         "root restored from the snapshot",
			DeleteEvents: true,
		},
		{
			Name: "root restored by applying the events",
			NewFunc: func() *stubs.AggregateRootStub {
				return &stubs.AggregateRootStub{
					MarshalBinaryFunc: func() ([]byte, error) {
						return nil, dogma.ErrNotSupported
					},
				}
			},
		},
	}

	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			applied := make(chan []dogma.Event, 1)

			handler := newImportTestAggregate(applied)
			handler.NewFunc = c.NewFunc

			xtesting.RunEngines(
				t,
				func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
					importEvents(t, cluster.Nodes()[0], stubs.EventA1, stubs.EventA2)

					if c.DeleteEvents {
						if _, err := db.ExecContext(
							t.Context(),
							`DELETE FROM eventstream.events`,
						); err != nil {
							t.Fatal(err)
						}
					}

					xtesting.ExecuteCommand(t, cluster, stubs.CommandX1)

					xtesting.ExpectToReceiveN(
						t,
						"events applied to the root",
						applied,
						[]dogma.Event{
							stubs.EventA1,
							stubs.EventA2,
						},
					)
				},
				dogma.ViaAggregate(handler),
			)
		})
	}
}

// TestImportAggregateInstance_projectionsReceiveImportedEvents verifies that
// a projection receives the imported events, with the times at which the
// caller says they were recorded.
func TestImportAggregateInstance_projectionsReceiveImportedEvents(t *testing.T) {
	recordedAt := make(chan time.Time, 10)

	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			importEvents(t, cluster.Nodes()[0], stubs.EventA1, stubs.EventA2)

			xtesting.ExpectToReceiveN(
				t,
				"recorded times of the events",
				recordedAt,
				importTime(0),
				importTime(1),
			)
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
		dogma.ViaProjection(
			&stubs.ProjectionMessageHandlerStub{
				ConfigureFunc: func(c dogma.ProjectionConfigurer) {
					c.Identity("<projection>", "b0f0d1c6-4b1e-4d55-9c43-5e6a2f1d8a07")
					c.Routes(
						dogma.HandlesEvent[*stubs.EventStub[stubs.TypeA]](),
					)
				},
				HandleEventFunc: func(
					_ context.Context,
					s dogma.ProjectionEventScope,
					_ dogma.Event,
				) (uint64, error) {
					recordedAt <- s.RecordedAt()
					return s.Offset() + 1, nil
				},
			},
		),
	)
}

// TestImportAggregateInstance_commandWaitsForImport verifies that a command
// for an instance that is being imported is handled after the import commits,
// with the imported history applied to its root.
func TestImportAggregateInstance_commandWaitsForImport(t *testing.T) {
	var (
		armed   atomic.Bool
		blocked cosyne.Latch
	)

	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	// The import's first event is held before it is appended, while the
	// import's transaction holds the instance's row.
	db := xtesting.NewDatabaseWithFailingQueries(
		t,
		func(query string, _ []any) bool {
			if !strings.HasPrefix(query, "SELECT eventstream.append(") {
				return false
			}

			if armed.CompareAndSwap(true, false) {
				blocked.Set()
				<-release
			}

			return false
		},
	)

	applied := make(chan []dogma.Event, 1)

	xtesting.RunEnginesWithDB(
		t,
		db,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			result := make(chan error, 1)
			armed.Store(true)

			go func() {
				result <- cluster.Nodes()[0].ImportAggregateInstance(
					t.Context(),
					"<aggregate>",
					"<instance>",
					recordEvents(stubs.EventA1, stubs.EventA2),
				)
			}()

			xtesting.WaitForLatches(t, &blocked)
			xtesting.ExecuteCommand(t, cluster, stubs.CommandX1)

			xtesting.WaitForQueryResult(
				t,
				"a transaction is waiting for a lock",
				true, // some transaction is waiting
				db,
				`SELECT COUNT(*) > 0
				FROM pg_stat_activity
				WHERE datname = current_database()
				AND wait_event_type = 'Lock'`,
			)

			unblock()

			if err := <-result; err != nil {
				t.Fatal(err)
			}

			xtesting.ExpectToReceiveN(
				t,
				"events applied to the root",
				applied,
				[]dogma.Event{
					stubs.EventA1,
					stubs.EventA2,
				},
			)
		},
		dogma.ViaAggregate(newImportTestAggregate(applied)),
	)
}

// TestImportAggregateInstance_eventsAreAppliedAsTheyAreRecorded verifies that
// the scope applies each event to the root when the caller records it.
func TestImportAggregateInstance_eventsAreAppliedAsTheyAreRecorded(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			if err := cluster.Nodes()[0].ImportAggregateInstance(
				t.Context(),
				"<aggregate>",
				"<instance>",
				func(
					r *stubs.AggregateRootStub,
					s AggregateImportScope[*stubs.AggregateRootStub],
				) error {
					s.RecordEvent(importTime(0), stubs.EventA1)
					xtesting.ExpectN[dogma.Event](
						t,
						"events applied after the first event",
						r.AppliedEvents,
						stubs.EventA1,
					)

					s.RecordEvent(importTime(1), stubs.EventA2)
					xtesting.ExpectN[dogma.Event](
						t,
						"events applied after the second event",
						r.AppliedEvents,
						stubs.EventA1,
						stubs.EventA2,
					)

					return nil
				},
			); err != nil {
				t.Fatal(err)
			}
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
	)
}

// TestImportAggregateInstance_envelopes verifies that each imported event's
// envelope names the application, the aggregate and the instance as its
// source, has the caller's time, and uses one ID as its message, causation and
// correlation ID.
func TestImportAggregateInstance_envelopes(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			importEvents(t, cluster.Nodes()[0], stubs.EventA1, stubs.EventA2)

			rows, err := db.QueryContext(
				t.Context(),
				`SELECT envelope
				FROM eventstream.events
				ORDER BY stream_offset`,
			)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()

			var envelopes []*envelopepb.Envelope

			for rows.Next() {
				env := &envelopepb.Envelope{}
				if err := rows.Scan(xsql.Envelope(env)); err != nil {
					t.Fatal(err)
				}
				envelopes = append(envelopes, env)
			}

			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}

			if len(envelopes) != 2 {
				t.Fatalf("unexpected number of events: got %d, want 2", len(envelopes))
			}

			for i, env := range envelopes {
				source := env.GetHeader().GetSource()

				xtesting.Expect(
					t,
					"source application",
					source.GetApplication().GetName(),
					t.Name(),
				)
				xtesting.Expect(
					t,
					"source handler",
					source.GetHandler().GetKey().AsString(),
					importTestAggregateKey,
				)
				xtesting.Expect(
					t,
					"source instance",
					source.GetInstanceId(),
					"<instance>",
				)
				xtesting.Expect(
					t,
					"created at",
					env.GetBody().GetCreatedAt().AsTime(),
					importTime(i),
				)

				id := env.GetBody().GetMessageId().AsString()

				xtesting.Expect(
					t,
					"causation ID",
					env.GetHeader().GetCausationId().AsString(),
					id,
				)
				xtesting.Expect(
					t,
					"correlation ID",
					env.GetHeader().GetCorrelationId().AsString(),
					id,
				)
			}
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
	)
}

// TestImportAggregateInstance_unroutedEventTypeIsRefused verifies that the
// scope panics if the caller records an event that the aggregate doesn't
// record, and that the import records nothing.
func TestImportAggregateInstance_unroutedEventTypeIsRefused(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			func() {
				defer func() {
					if recover() == nil {
						t.Fatal("expected a panic")
					}
				}()

				importEvents(t, cluster.Nodes()[0], stubs.EventA1, stubs.EventX1)
			}()

			xtesting.ExpectEventCount(t, db, 0)
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
	)
}

// TestImportAggregateInstance_callerErrorRecordsNothing verifies that the
// import returns the error from the caller's function, and records nothing.
func TestImportAggregateInstance_callerErrorRecordsNothing(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			want := errors.New("<error>")

			err := cluster.Nodes()[0].ImportAggregateInstance(
				t.Context(),
				"<aggregate>",
				"<instance>",
				func(
					_ *stubs.AggregateRootStub,
					s AggregateImportScope[*stubs.AggregateRootStub],
				) error {
					s.RecordEvent(importTime(0), stubs.EventA1)
					return want
				},
			)
			if !errors.Is(err, want) {
				t.Fatalf("unexpected error: got %v, want %v", err, want)
			}

			xtesting.ExpectEventCount(t, db, 0)
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
	)
}

// TestImportAggregateInstance_existingInstanceIsRefused verifies that the
// import returns [ErrAggregateInstanceExists] if the instance already has
// events.
func TestImportAggregateInstance_existingInstanceIsRefused(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			importEvents(t, cluster.Nodes()[0], stubs.EventA1)

			err := cluster.Nodes()[0].ImportAggregateInstance(
				t.Context(),
				"<aggregate>",
				"<instance>",
				recordEvents(stubs.EventA2),
			)
			if !errors.Is(err, ErrAggregateInstanceExists) {
				t.Fatalf("unexpected error: got %v, want %v", err, ErrAggregateInstanceExists)
			}

			xtesting.ExpectEventCount(t, db, 1)
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
	)
}

// TestImportAggregateInstance_invalidArguments verifies that the import fails,
// without calling the caller's function, if it can't import the instance into
// the named aggregate.
func TestImportAggregateInstance_invalidArguments(t *testing.T) {
	xtesting.RunEngines(
		t,
		func(t testing.TB, cluster *xtesting.Cluster, db *sql.DB) {
			engine := cluster.Nodes()[0]
			called := false

			record := func(
				*stubs.AggregateRootStub,
				AggregateImportScope[*stubs.AggregateRootStub],
			) error {
				called = true
				return nil
			}

			expectRefused := func(description string, err error) {
				t.Helper()

				if err == nil {
					t.Fatalf("%s: expected an error", description)
				}

				if called {
					t.Fatalf("%s: the caller's function was called", description)
				}
			}

			expectRefused(
				"unknown aggregate",
				engine.ImportAggregateInstance(
					t.Context(),
					"<unknown>",
					"<instance>",
					record,
				),
			)

			expectRefused(
				"empty instance ID",
				engine.ImportAggregateInstance(
					t.Context(),
					"<aggregate>",
					"",
					record,
				),
			)

			expectRefused(
				"wrong root type",
				engine.ImportAggregateInstance(
					t.Context(),
					"<aggregate>",
					"<instance>",
					func(
						*otherRoot,
						AggregateImportScope[*otherRoot],
					) error {
						called = true
						return nil
					},
				),
			)
		},
		dogma.ViaAggregate(newImportTestAggregate(nil)),
	)
}

// otherRoot is an aggregate root type that no aggregate in the tests uses.
type otherRoot struct {
	stubs.AggregateRootStub
}

// importTestAggregateKey is the key of the aggregate returned by
// [newImportTestAggregate].
const importTestAggregateKey = "2f8a6c0e-5d0b-4c1f-9e3a-7b6d5c4e3f21"

// newImportTestAggregate returns an aggregate named "<aggregate>" that records
// events of [stubs.TypeA]. It routes every command to "<instance>". When it
// handles a command of [stubs.TypeX], it sends the events applied to the root
// to applied.
func newImportTestAggregate(
	applied chan<- []dogma.Event,
) *stubs.AggregateMessageHandlerStub[*stubs.AggregateRootStub] {
	return &stubs.AggregateMessageHandlerStub[*stubs.AggregateRootStub]{
		ConfigureFunc: func(c dogma.AggregateConfigurer) {
			c.Identity("<aggregate>", importTestAggregateKey)
			c.Routes(
				dogma.HandlesCommand[*stubs.CommandStub[stubs.TypeX]](),
				dogma.RecordsEvent[*stubs.EventStub[stubs.TypeA]](),
			)
		},
		RouteCommandToInstanceFunc: func(dogma.Command) string {
			return "<instance>"
		},
		HandleCommandFunc: func(
			r *stubs.AggregateRootStub,
			_ dogma.AggregateCommandScope[*stubs.AggregateRootStub],
			_ dogma.Command,
		) {
			applied <- slices.Clone(r.AppliedEvents)
		},
	}
}

// importEvents imports the given events as the history of the "<aggregate>"
// aggregate's "<instance>" instance, and fails the test if the import fails.
func importEvents(t testing.TB, engine *Engine, events ...dogma.Event) {
	t.Helper()

	if err := engine.ImportAggregateInstance(
		t.Context(),
		"<aggregate>",
		"<instance>",
		recordEvents(events...),
	); err != nil {
		t.Fatal(err)
	}
}

// recordEvents returns a function for [Engine.ImportAggregateInstance] that
// records the given events, at the times returned by [importTime].
func recordEvents(
	events ...dogma.Event,
) func(*stubs.AggregateRootStub, AggregateImportScope[*stubs.AggregateRootStub]) error {
	return func(
		_ *stubs.AggregateRootStub,
		s AggregateImportScope[*stubs.AggregateRootStub],
	) error {
		for i, e := range events {
			s.RecordEvent(importTime(i), e)
		}
		return nil
	}
}

// importTime returns the time at which the i'th imported event was recorded.
func importTime(i int) time.Time {
	return time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Hour)
}
