package metrics

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/dogmatiq/enginekit/config"
	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// QueuedMessages returns the [Group] that reports how many of the queued
// commands and deadlines are scheduled, ready and failing, for each queue and
// for each handler and message type.
//
// A queued message is failing if it has failed at least once. A deadline that
// is not failing is scheduled if its scheduled time has not come, by the clock
// of the process that measures. A message that is neither failing nor scheduled
// is ready, which includes a message that the engine delays for its own
// reasons. A command is never scheduled.
//
// A deadline's handler is the one in its row. A command's handler is the one
// that app says handles the command's type. A message counts toward its queue
// only if app has no handler for it: a command whose type no handler handles,
// or a deadline whose handler is not in app or does not schedule its type.
func QueuedMessages(db xsql.TxBeginner, app *config.Application) Group {
	keys := newCommandHandlerKeys(app)
	deadlines := deadlineSubjectsOf(app)

	return NewDatabaseGroup(
		ClusterManifest,
		db,
		func(ctx context.Context, q xsql.Querier, m *Measurement) error {
			return measureQueuedMessages(ctx, q, m, time.Now(), keys, deadlines)
		},
		nameOf[metricsgrpc.QueueCommandsReady](),
		nameOf[metricsgrpc.QueueCommandsFailing](),
		nameOf[metricsgrpc.QueueDeadlinesScheduled](),
		nameOf[metricsgrpc.QueueDeadlinesReady](),
		nameOf[metricsgrpc.QueueDeadlinesFailing](),
		nameOf[metricsgrpc.HandlerCommandsReady](),
		nameOf[metricsgrpc.HandlerCommandsFailing](),
		nameOf[metricsgrpc.HandlerDeadlinesScheduled](),
		nameOf[metricsgrpc.HandlerDeadlinesReady](),
		nameOf[metricsgrpc.HandlerDeadlinesFailing](),
	)
}

// messageCounts is how many queued messages are scheduled, ready and failing.
type messageCounts struct {
	Scheduled uint64
	Ready     uint64
	Failing   uint64
}

// Plus returns the sum of c and other.
func (c messageCounts) Plus(other messageCounts) messageCounts {
	return messageCounts{
		Scheduled: c.Scheduled + other.Scheduled,
		Ready:     c.Ready + other.Ready,
		Failing:   c.Failing + other.Failing,
	}
}

// handlerMessageType identifies a handler and a message type, which is the
// subject of the metrics of a handler's queued messages.
type handlerMessageType struct {
	HandlerKey    uuid.UUID
	MessageTypeID uuid.UUID
}

// queuedCounts holds the counts of the queued messages of one kind, which is
// commands or deadlines, for each queue and for each handler and message type.
type queuedCounts struct {
	// Queues maps the ID of each queue to its counts.
	Queues map[uuid.UUID]messageCounts

	// Handlers maps each handler and message type to its counts.
	Handlers map[handlerMessageType]messageCounts
}

// newQueuedCounts returns counts that hold nothing.
func newQueuedCounts() *queuedCounts {
	return &queuedCounts{
		Queues:   map[uuid.UUID]messageCounts{},
		Handlers: map[handlerMessageType]messageCounts{},
	}
}

// AddToQueue adds the counts to those of the queue with the given ID.
func (q *queuedCounts) AddToQueue(id uuid.UUID, counts messageCounts) {
	q.Queues[id] = q.Queues[id].Plus(counts)
}

// AddToHandler adds the counts to those of the given handler and message type.
func (q *queuedCounts) AddToHandler(
	subject handlerMessageType,
	counts messageCounts,
) {
	q.Handlers[subject] = q.Handlers[subject].Plus(counts)
}

// queuedRow identifies the queued messages that one row of the query counts.
type queuedRow struct {
	QueueID       uuid.UUID
	MessageTypeID uuid.UUID

	// HandlerKey is the key of a deadline's handler. It is the nil UUID for a
	// command.
	HandlerKey uuid.UUID
}

// rowTotals is how many queued messages one row of the query counts, and how
// many of them are failing and scheduled.
type rowTotals struct {
	Total     uint64
	Failing   uint64
	Scheduled uint64
}

// measureQueuedMessages reports the metrics of [QueuedMessages] to m. A
// deadline is scheduled if its scheduled time is after the given time. The
// handler metrics of deadlines report only the given subjects.
func measureQueuedMessages(
	ctx context.Context,
	q xsql.Querier,
	m *Measurement,
	measuredAt time.Time,
	keys commandHandlerKeys,
	deadlines map[handlerMessageType]struct{},
) error {
	// One statement counts the messages of each queue, type and handler key in
	// three ways, so that all the counts are from one snapshot. Each count has
	// an index that holds every column it needs, so that it need not read the
	// table: the index of the queue for all the messages, and the indexes of
	// the failing messages and of the deadlines that have not failed.
	rows, err := q.QueryContext(
		ctx,
		`SELECT
			'total',
			queue_id,
			message_type_id,
			handler_key,
			COUNT(*)
		FROM runkit.queued_messages
		GROUP BY queue_id, message_type_id, handler_key

		UNION ALL

		SELECT
			'failing',
			queue_id,
			message_type_id,
			handler_key,
			COUNT(*)
		FROM runkit.queued_messages
		WHERE failures > 0
		GROUP BY queue_id, message_type_id, handler_key

		UNION ALL

		SELECT
			'scheduled',
			queue_id,
			message_type_id,
			handler_key,
			COUNT(*)
		FROM runkit.queued_messages
		WHERE handler_key IS NOT NULL
		AND failures = 0
		AND scheduled_for > $1
		GROUP BY queue_id, message_type_id, handler_key`,
		measuredAt,
	)
	if err != nil {
		return fmt.Errorf("unable to query queued messages: %w", err)
	}
	defer rows.Close()

	totals := map[queuedRow]rowTotals{}

	for rows.Next() {
		var (
			count uint64
			kind  string
			row   queuedRow
		)

		if err := rows.Scan(
			&kind,
			xsql.UUID(&row.QueueID),
			xsql.UUID(&row.MessageTypeID),
			xsql.UUID(&row.HandlerKey),
			&count,
		); err != nil {
			return fmt.Errorf("unable to scan queued messages: %w", err)
		}

		t := totals[row]

		switch kind {
		case "total":
			t.Total = count
		case "failing":
			t.Failing = count
		case "scheduled":
			t.Scheduled = count
		}

		totals[row] = t
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate queued messages: %w", err)
	}

	var (
		commandCounts  = newQueuedCounts()
		deadlineCounts = newQueuedCounts()
	)

	for row, t := range totals {
		// The three counts are from one statement, and the failing messages and
		// the scheduled deadlines are separate sets of the messages that the
		// total counts, so what is left is ready.
		counts := messageCounts{
			Scheduled: t.Scheduled,
			Ready:     t.Total - t.Failing - t.Scheduled,
			Failing:   t.Failing,
		}

		// Only a deadline's row has a handler key.
		if row.HandlerKey == uuid.Nil() {
			commandCounts.AddToQueue(row.QueueID, counts)

			if key, ok := keys.of(row.MessageTypeID); ok {
				commandCounts.AddToHandler(
					handlerMessageType{key, row.MessageTypeID},
					counts,
				)
			}
		} else {
			deadlineCounts.AddToQueue(row.QueueID, counts)

			subject := handlerMessageType{row.HandlerKey, row.MessageTypeID}
			if _, ok := deadlines[subject]; ok {
				deadlineCounts.AddToHandler(subject, counts)
			}
		}
	}

	reportCommands(m, commandCounts)
	reportDeadlines(m, deadlineCounts)

	return nil
}

// queueSubject returns the subject of a queue's metrics.
func queueSubject(id uuid.UUID) *metricsgrpc.QueueSubject {
	return metricsgrpc.NewQueueSubjectBuilder().
		WithQueueId(uuidpb.FromStd(id)).
		Build()
}

// handlerMessageTypeSubject returns the subject of the metrics of the messages
// of one type that are queued for one handler.
func handlerMessageTypeSubject(
	s handlerMessageType,
) *metricsgrpc.HandlerMessageTypeSubject {
	return metricsgrpc.NewHandlerMessageTypeSubjectBuilder().
		WithHandlerKey(uuidpb.FromStd(s.HandlerKey)).
		WithMessageTypeId(uuidpb.FromStd(s.MessageTypeID)).
		Build()
}

// reportCommands reports the counts of queued commands to m. A command is
// never scheduled.
func reportCommands(m *Measurement, c *queuedCounts) {
	for id, counts := range c.Queues {
		subject := queueSubject(id)

		m.Report(
			metricsgrpc.NewQueueCommandsReadyBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Ready).
				Build(),
		)
		m.Report(
			metricsgrpc.NewQueueCommandsFailingBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}

	for s, counts := range c.Handlers {
		subject := handlerMessageTypeSubject(s)

		m.Report(
			metricsgrpc.NewHandlerCommandsReadyBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Ready).
				Build(),
		)
		m.Report(
			metricsgrpc.NewHandlerCommandsFailingBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}
}

// reportDeadlines reports the counts of queued deadlines to m.
func reportDeadlines(m *Measurement, c *queuedCounts) {
	for id, counts := range c.Queues {
		subject := queueSubject(id)

		m.Report(
			metricsgrpc.NewQueueDeadlinesScheduledBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Scheduled).
				Build(),
		)
		m.Report(
			metricsgrpc.NewQueueDeadlinesReadyBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Ready).
				Build(),
		)
		m.Report(
			metricsgrpc.NewQueueDeadlinesFailingBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}

	for s, counts := range c.Handlers {
		subject := handlerMessageTypeSubject(s)

		m.Report(
			metricsgrpc.NewHandlerDeadlinesScheduledBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Scheduled).
				Build(),
		)
		m.Report(
			metricsgrpc.NewHandlerDeadlinesReadyBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Ready).
				Build(),
		)
		m.Report(
			metricsgrpc.NewHandlerDeadlinesFailingBuilder().
				WithSubject(subject).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}
}
