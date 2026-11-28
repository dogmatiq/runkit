package metrics_test

import (
	"context"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"

	. "github.com/dogmatiq/runkit/internal/grpcserver/metrics"
)

func TestQueuedMessages(t *testing.T) {
	// queued describes a message to insert into the queue table.
	type queued struct {
		QueueID uuid.UUID
		TypeID  uuid.UUID

		// HandlerKey is the key of a deadline's handler. It is the nil UUID for a
		// command.
		HandlerKey uuid.UUID

		// Scheduled is true if the message's scheduled time has not come.
		Scheduled bool

		// Delayed is true if the time of the message's next attempt has not
		// come.
		Delayed bool

		// Failing is true if the message has failed at least once.
		Failing bool
	}

	// insert adds the given messages to the queue table.
	insert := func(t testing.TB, db xsql.Executor, messages ...queued) {
		t.Helper()

		for _, m := range messages {
			scheduledFor := time.Now().Add(-time.Hour)
			if m.Scheduled {
				scheduledFor = time.Now().Add(time.Hour)
			}

			nextAttemptAt := time.Now().Add(-time.Hour)
			if m.Delayed || m.Scheduled {
				nextAttemptAt = time.Now().Add(time.Hour)
			}

			failures := 0
			var firstFailedAt any
			if m.Failing {
				failures = 1
				firstFailedAt = time.Now().Add(-time.Minute)
			}

			var instanceID any
			if m.HandlerKey != uuid.Nil() {
				instanceID = "<instance>"
			}

			if _, err := db.ExecContext(
				t.Context(),
				`INSERT INTO runkit.queued_messages (
					message_id,
					message_type_id,
					queue_id,
					handler_key,
					instance_id,
					envelope,
					failures,
					first_failed_at,
					scheduled_for,
					next_attempt_at
				) VALUES (
					$1,
					$2,
					$3,
					$4,
					$5,
					'\x',
					$6,
					$7,
					$8,
					$9
				)`,
				xsql.UUID(uuid.New()),
				xsql.UUID(m.TypeID),
				xsql.UUID(m.QueueID),
				xsql.UUID(m.HandlerKey),
				instanceID,
				failures,
				firstFailedAt,
				scheduledFor,
				nextAttemptAt,
			); err != nil {
				t.Fatal(err)
			}
		}
	}

	queueSubject := func(id uuid.UUID) *metricsgrpc.QueueSubject {
		return metricsgrpc.NewQueueSubjectBuilder().
			WithQueueId(uuidpb.FromStd(id)).
			Build()
	}

	handlerSubject := func(handler, typeID uuid.UUID) *metricsgrpc.HandlerMessageTypeSubject {
		return metricsgrpc.NewHandlerMessageTypeSubjectBuilder().
			WithHandlerKey(uuidpb.FromStd(handler)).
			WithMessageTypeId(uuidpb.FromStd(typeID)).
			Build()
	}

	queueCommands := func(id uuid.UUID, ready, failing uint64) []proto.Message {
		subject := queueSubject(id)

		return []proto.Message{
			metricsgrpc.NewQueueCommandsReadyBuilder().WithSubject(subject).WithCurrentCount(ready).Build(),
			metricsgrpc.NewQueueCommandsFailingBuilder().WithSubject(subject).WithCurrentCount(failing).Build(),
		}
	}

	handlerCommands := func(handler, typeID uuid.UUID, ready, failing uint64) []proto.Message {
		subject := handlerSubject(handler, typeID)

		return []proto.Message{
			metricsgrpc.NewHandlerCommandsReadyBuilder().WithSubject(subject).WithCurrentCount(ready).Build(),
			metricsgrpc.NewHandlerCommandsFailingBuilder().WithSubject(subject).WithCurrentCount(failing).Build(),
		}
	}

	queueDeadlines := func(id uuid.UUID, scheduled, ready, failing uint64) []proto.Message {
		subject := queueSubject(id)

		return []proto.Message{
			metricsgrpc.NewQueueDeadlinesScheduledBuilder().WithSubject(subject).WithCurrentCount(scheduled).Build(),
			metricsgrpc.NewQueueDeadlinesReadyBuilder().WithSubject(subject).WithCurrentCount(ready).Build(),
			metricsgrpc.NewQueueDeadlinesFailingBuilder().WithSubject(subject).WithCurrentCount(failing).Build(),
		}
	}

	handlerDeadlines := func(handler, typeID uuid.UUID, scheduled, ready, failing uint64) []proto.Message {
		subject := handlerSubject(handler, typeID)

		return []proto.Message{
			metricsgrpc.NewHandlerDeadlinesScheduledBuilder().WithSubject(subject).WithCurrentCount(scheduled).Build(),
			metricsgrpc.NewHandlerDeadlinesReadyBuilder().WithSubject(subject).WithCurrentCount(ready).Build(),
			metricsgrpc.NewHandlerDeadlinesFailingBuilder().WithSubject(subject).WithCurrentCount(failing).Build(),
		}
	}

	// metricsOf returns the metrics of all the given lists, as one list.
	metricsOf := func(lists ...[]proto.Message) []proto.Message {
		return slices.Concat(lists...)
	}

	app := newHandlersApp(t)

	// measure measures the group and returns the sample set of the measurement.
	measure := func(t testing.TB, db xsql.TxBeginner) SampleSet {
		t.Helper()

		measurement, err := QueuedMessages(db, app.Config).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		var zero SampleSet

		next, _ := zero.AfterMeasuring(measurement)

		return next
	}

	var (
		commandQueue   = uuid.New()
		deadlineQueue  = uuid.New()
		unhandledQueue = uuid.New()
		unhandledType  = uuid.New()
	)

	t.Run("it counts the ready, failing and scheduled messages of each queue, handler and type, and a message that the application has no handler for toward its queue only", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		insert(
			t,
			db,
			// Three commands that an aggregate handles: two ready, and one
			// failing.
			queued{QueueID: commandQueue, TypeID: app.AggregateCommandTypeID},
			queued{QueueID: commandQueue, TypeID: app.AggregateCommandTypeID},
			queued{QueueID: commandQueue, TypeID: app.AggregateCommandTypeID, Failing: true},
			// Three deadlines of a process: one scheduled, one ready, and one
			// failing that is also scheduled for a time that has not come.
			queued{QueueID: deadlineQueue, TypeID: app.DeadlineTypeID, HandlerKey: app.ProcessKey, Scheduled: true},
			queued{QueueID: deadlineQueue, TypeID: app.DeadlineTypeID, HandlerKey: app.ProcessKey},
			queued{QueueID: deadlineQueue, TypeID: app.DeadlineTypeID, HandlerKey: app.ProcessKey, Scheduled: true, Failing: true},
			// A command that no handler handles.
			queued{QueueID: unhandledQueue, TypeID: unhandledType},
			// Deadlines of a handler that isn't in the application, and of a
			// type that the process doesn't schedule.
			queued{QueueID: unhandledQueue, TypeID: app.DeadlineTypeID, HandlerKey: uuid.New()},
			queued{QueueID: unhandledQueue, TypeID: unhandledType, HandlerKey: app.ProcessKey},
		)

		expectMetrics(
			t,
			measure(t, db),
			metricsOf(
				queueCommands(commandQueue, 2, 1),
				handlerCommands(app.AggregateKey, app.AggregateCommandTypeID, 2, 1),
				queueDeadlines(deadlineQueue, 1, 1, 1),
				handlerDeadlines(app.ProcessKey, app.DeadlineTypeID, 1, 1, 1),
				queueCommands(unhandledQueue, 1, 0),
				queueDeadlines(unhandledQueue, 0, 2, 0),
			)...,
		)
	})

	t.Run("it counts a message that the engine delays as ready", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		insert(
			t,
			db,
			queued{QueueID: commandQueue, TypeID: app.AggregateCommandTypeID, Delayed: true},
			queued{QueueID: deadlineQueue, TypeID: app.DeadlineTypeID, HandlerKey: app.ProcessKey, Delayed: true},
		)

		expectMetrics(
			t,
			measure(t, db),
			metricsOf(
				queueCommands(commandQueue, 1, 0),
				handlerCommands(app.AggregateKey, app.AggregateCommandTypeID, 1, 0),
				queueDeadlines(deadlineQueue, 0, 1, 0),
				handlerDeadlines(app.ProcessKey, app.DeadlineTypeID, 0, 1, 0),
			)...,
		)
	})

	t.Run("it counts the commands of different handlers in one queue separately", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		insert(
			t,
			db,
			queued{QueueID: commandQueue, TypeID: app.AggregateCommandTypeID},
			queued{QueueID: commandQueue, TypeID: app.IntegrationCommandTypeID},
			queued{QueueID: commandQueue, TypeID: app.IntegrationCommandTypeID, Failing: true},
		)

		expectMetrics(
			t,
			measure(t, db),
			metricsOf(
				queueCommands(commandQueue, 2, 1),
				handlerCommands(app.AggregateKey, app.AggregateCommandTypeID, 1, 0),
				handlerCommands(app.IntegrationKey, app.IntegrationCommandTypeID, 1, 1),
			)...,
		)
	})

	t.Run("it adds up the messages of one handler and type across queues", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		var (
			otherCommandQueue  = uuid.New()
			otherDeadlineQueue = uuid.New()
		)

		insert(
			t,
			db,
			queued{QueueID: commandQueue, TypeID: app.AggregateCommandTypeID},
			queued{QueueID: otherCommandQueue, TypeID: app.AggregateCommandTypeID},
			queued{QueueID: otherCommandQueue, TypeID: app.AggregateCommandTypeID, Failing: true},
			queued{QueueID: deadlineQueue, TypeID: app.DeadlineTypeID, HandlerKey: app.ProcessKey},
			queued{QueueID: otherDeadlineQueue, TypeID: app.DeadlineTypeID, HandlerKey: app.ProcessKey, Scheduled: true},
		)

		expectMetrics(
			t,
			measure(t, db),
			metricsOf(
				queueCommands(commandQueue, 1, 0),
				queueCommands(otherCommandQueue, 1, 1),
				handlerCommands(app.AggregateKey, app.AggregateCommandTypeID, 2, 1),
				queueDeadlines(deadlineQueue, 0, 1, 0),
				queueDeadlines(otherDeadlineQueue, 1, 0, 0),
				handlerDeadlines(app.ProcessKey, app.DeadlineTypeID, 1, 1, 0),
			)...,
		)
	})

	t.Run("it reports nothing when there are no queued messages", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		expectMetrics(t, measure(t, db))
	})

	t.Run("it returns an error if the database fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := QueuedMessages(db, app.Config).Measure(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})
}
