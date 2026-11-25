package metrics_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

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

		// Due is true if the message's next attempt has come.
		Due bool

		// Failing is true if the message has failed at least once.
		Failing bool
	}

	// insert adds the given messages to the queue table.
	insert := func(t testing.TB, db xsql.Executor, messages ...queued) {
		t.Helper()

		for _, m := range messages {
			nextAttemptAt := time.Now().Add(time.Hour)
			if m.Due {
				nextAttemptAt = time.Now().Add(-time.Hour)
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
					$8
				)`,
				xsql.UUID(uuid.New()),
				xsql.UUID(m.TypeID),
				xsql.UUID(m.QueueID),
				xsql.UUID(m.HandlerKey),
				instanceID,
				failures,
				firstFailedAt,
				nextAttemptAt,
			); err != nil {
				t.Fatal(err)
			}
		}
	}

	// countsOf reads the counts that the measurement reports, by metric name and
	// subject.
	countsOf := func(
		t testing.TB,
		m *Measurement,
	) map[string]map[uuid.UUID]uint64 {
		t.Helper()

		var zero SampleSet

		next, _ := zero.AfterMeasuring(m)
		names := ClusterManifest.Names()
		got := map[string]map[uuid.UUID]uint64{}

		for message := range next.ChangesSince(zero) {
			sample := message.GetSample()
			name := names[sample.GetMetricIndex()]

			mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(name))
			if err != nil {
				t.Fatal(err)
			}

			value := mt.New().Interface()
			if err := proto.Unmarshal(sample.GetValue(), value); err != nil {
				t.Fatal(err)
			}

			field := value.ProtoReflect().Descriptor().Fields().ByName("current_count")

			subject := uuid.UUID(sample.GetSubject())

			if got[name] == nil {
				got[name] = map[uuid.UUID]uint64{}
			}

			got[name][subject] = value.ProtoReflect().Get(field).Uint()
		}

		return got
	}

	expect := func(
		t testing.TB,
		got map[string]map[uuid.UUID]uint64,
		name string,
		subject uuid.UUID,
		want uint64,
	) {
		t.Helper()

		const prefix = "dogma.metrics.v1alpha1."

		if actual, ok := got[prefix+name][subject]; !ok || actual != want {
			t.Fatalf("%s of %s: got %d (reported: %t), want %d", name, subject, actual, ok, want)
		}
	}

	var (
		commandQueue   = uuid.New()
		deadlineQueue  = uuid.New()
		unhandledQueue = uuid.New()

		commandType   = uuid.New()
		unhandledType = uuid.New()
		deadlineType  = uuid.New()

		commandHandler  = uuid.New()
		deadlineHandler = uuid.New()
	)

	t.Run("it counts the pending, due and failing messages of each queue and handler", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		insert(
			t,
			db,
			// Four commands: one due and failing, one due, and two that are
			// neither.
			queued{QueueID: commandQueue, TypeID: commandType, Due: true, Failing: true},
			queued{QueueID: commandQueue, TypeID: commandType, Due: true},
			queued{QueueID: commandQueue, TypeID: commandType},
			queued{QueueID: commandQueue, TypeID: commandType},
			// Three deadlines: two due, and one failing but not due.
			queued{QueueID: deadlineQueue, TypeID: deadlineType, HandlerKey: deadlineHandler, Due: true},
			queued{QueueID: deadlineQueue, TypeID: deadlineType, HandlerKey: deadlineHandler, Due: true},
			queued{QueueID: deadlineQueue, TypeID: deadlineType, HandlerKey: deadlineHandler, Failing: true},
			// A command that no handler handles.
			queued{QueueID: unhandledQueue, TypeID: unhandledType, Due: true},
		)

		measurement, err := QueuedMessages(
			db,
			map[uuid.UUID]uuid.UUID{commandType: commandHandler},
		).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		got := countsOf(t, measurement)

		expect(t, got, "QueueCommandsPending", commandQueue, 4)
		expect(t, got, "QueueCommandsDue", commandQueue, 2)
		expect(t, got, "QueueCommandsFailing", commandQueue, 1)

		expect(t, got, "HandlerCommandsPending", commandHandler, 4)
		expect(t, got, "HandlerCommandsDue", commandHandler, 2)
		expect(t, got, "HandlerCommandsFailing", commandHandler, 1)

		expect(t, got, "QueueDeadlinesPending", deadlineQueue, 3)
		expect(t, got, "QueueDeadlinesDue", deadlineQueue, 2)
		expect(t, got, "QueueDeadlinesFailing", deadlineQueue, 1)

		expect(t, got, "HandlerDeadlinesPending", deadlineHandler, 3)
		expect(t, got, "HandlerDeadlinesDue", deadlineHandler, 2)
		expect(t, got, "HandlerDeadlinesFailing", deadlineHandler, 1)

		expect(t, got, "QueueCommandsPending", unhandledQueue, 1)
		expect(t, got, "QueueCommandsDue", unhandledQueue, 1)
		expect(t, got, "QueueCommandsFailing", unhandledQueue, 0)

		for name, subjects := range got {
			for subject := range subjects {
				if subject == uuid.Nil() {
					t.Fatalf("%s has a sample for the nil UUID", name)
				}
			}
		}

		// The unhandled command has no handler, so only one handler has command
		// counts.
		if n := len(got["dogma.metrics.v1alpha1.HandlerCommandsPending"]); n != 1 {
			t.Fatalf("got %d handlers of commands, want 1", n)
		}
	})

	t.Run("it counts the messages of one queue that have different types and handlers", func(t *testing.T) {
		db := xtesting.NewDatabase(t)
		otherHandler := uuid.New()
		otherType := uuid.New()

		insert(
			t,
			db,
			queued{QueueID: commandQueue, TypeID: commandType},
			queued{QueueID: commandQueue, TypeID: otherType},
		)

		measurement, err := QueuedMessages(
			db,
			map[uuid.UUID]uuid.UUID{
				commandType: commandHandler,
				otherType:   otherHandler,
			},
		).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		got := countsOf(t, measurement)

		expect(t, got, "QueueCommandsPending", commandQueue, 2)
		expect(t, got, "HandlerCommandsPending", commandHandler, 1)
		expect(t, got, "HandlerCommandsPending", otherHandler, 1)
	})

	t.Run("it adds up the messages of a handler across queues and types", func(t *testing.T) {
		db := xtesting.NewDatabase(t)
		otherQueue := uuid.New()
		otherType := uuid.New()
		otherDeadlineQueue := uuid.New()

		insert(
			t,
			db,
			// One handler handles two command types, in two queues.
			queued{QueueID: commandQueue, TypeID: commandType},
			queued{QueueID: otherQueue, TypeID: otherType},
			queued{QueueID: otherQueue, TypeID: otherType},
			// One handler has deadlines in two queues.
			queued{QueueID: deadlineQueue, TypeID: deadlineType, HandlerKey: deadlineHandler},
			queued{QueueID: otherDeadlineQueue, TypeID: deadlineType, HandlerKey: deadlineHandler},
		)

		measurement, err := QueuedMessages(
			db,
			map[uuid.UUID]uuid.UUID{
				commandType: commandHandler,
				otherType:   commandHandler,
			},
		).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		got := countsOf(t, measurement)

		expect(t, got, "HandlerCommandsPending", commandHandler, 3)
		expect(t, got, "HandlerDeadlinesPending", deadlineHandler, 2)
	})

	t.Run("it ignores changes to the handler keys after the group is made", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		insert(t, db, queued{QueueID: commandQueue, TypeID: commandType})

		keys := map[uuid.UUID]uuid.UUID{commandType: commandHandler}
		group := QueuedMessages(db, keys)

		keys[commandType] = uuid.New()

		measurement, err := group.Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		expect(t, countsOf(t, measurement), "HandlerCommandsPending", commandHandler, 1)
	})

	t.Run("it reports nothing when there are no queued messages", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		measurement, err := QueuedMessages(db, nil).Measure(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		var zero SampleSet

		if _, changed := zero.AfterMeasuring(measurement); changed {
			t.Fatal("expected no samples")
		}
	})

	t.Run("it returns an error if the query fails", func(t *testing.T) {
		db := xtesting.NewDatabase(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		if _, err := QueuedMessages(db, nil).Measure(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})
}
