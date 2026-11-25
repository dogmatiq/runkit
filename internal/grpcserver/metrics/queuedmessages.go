package metrics

import (
	"context"
	"fmt"
	"maps"
	"time"
	"uuid"

	"github.com/dogmatiq/protobuf/metricsgrpc"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xsql"
)

// QueuedMessages returns the [Group] that reports, for each queue and each
// handler, how many queued commands and deadlines are pending, due and failing.
// The subject of each report is the queue's ID or the handler's key.
//
// A queued message is pending until it is removed from its queue. It is due
// when the time of its next attempt has come by the clock of the process that
// measures, and failing when it has failed at least once.
//
// A deadline's handler is the one in its row. A command's handler is the entry
// of commandHandlerKeys for the command's type ID. A command whose type has no
// entry counts toward its queue only.
func QueuedMessages(
	q xsql.Querier,
	commandHandlerKeys map[uuid.UUID]uuid.UUID,
) Group {
	commandHandlerKeys = maps.Clone(commandHandlerKeys)

	return NewGroup(
		ClusterManifest,
		func(ctx context.Context, m *Measurement) error {
			return measureQueuedMessages(
				ctx,
				q,
				m,
				time.Now(),
				commandHandlerKeys,
			)
		},
		nameOf[metricsgrpc.QueueCommandsPending](),
		nameOf[metricsgrpc.QueueCommandsDue](),
		nameOf[metricsgrpc.QueueCommandsFailing](),
		nameOf[metricsgrpc.QueueDeadlinesPending](),
		nameOf[metricsgrpc.QueueDeadlinesDue](),
		nameOf[metricsgrpc.QueueDeadlinesFailing](),
		nameOf[metricsgrpc.HandlerCommandsPending](),
		nameOf[metricsgrpc.HandlerCommandsDue](),
		nameOf[metricsgrpc.HandlerCommandsFailing](),
		nameOf[metricsgrpc.HandlerDeadlinesPending](),
		nameOf[metricsgrpc.HandlerDeadlinesDue](),
		nameOf[metricsgrpc.HandlerDeadlinesFailing](),
	)
}

// messageCounts is how many queued messages are pending, due and failing.
type messageCounts struct {
	Pending uint64
	Due     uint64
	Failing uint64
}

// Plus returns the sum of c and other.
func (c messageCounts) Plus(other messageCounts) messageCounts {
	return messageCounts{
		Pending: c.Pending + other.Pending,
		Due:     c.Due + other.Due,
		Failing: c.Failing + other.Failing,
	}
}

// queuedCounts holds the counts of the queued messages of one kind, which is
// commands or deadlines, for each queue and each handler.
type queuedCounts struct {
	// Queues maps the ID of each queue to its counts.
	Queues map[uuid.UUID]messageCounts

	// Handlers maps the key of each handler to its counts.
	Handlers map[uuid.UUID]messageCounts
}

// newQueuedCounts returns counts that hold nothing.
func newQueuedCounts() *queuedCounts {
	return &queuedCounts{
		Queues:   map[uuid.UUID]messageCounts{},
		Handlers: map[uuid.UUID]messageCounts{},
	}
}

// AddToQueue adds the counts to those of the queue with the given ID.
func (q *queuedCounts) AddToQueue(id uuid.UUID, counts messageCounts) {
	q.Queues[id] = q.Queues[id].Plus(counts)
}

// AddToHandler adds the counts to those of the handler with the given key.
func (q *queuedCounts) AddToHandler(key uuid.UUID, counts messageCounts) {
	q.Handlers[key] = q.Handlers[key].Plus(counts)
}

// measureQueuedMessages reports the metrics of [QueuedMessages] to m. A
// message is due if its next attempt is at or before the given time.
func measureQueuedMessages(
	ctx context.Context,
	q xsql.Querier,
	m *Measurement,
	measuredAt time.Time,
	commandHandlerKeys map[uuid.UUID]uuid.UUID,
) error {
	// One statement counts the messages of each queue, type and handler key,
	// and the indexes on the queue and on the failing messages hold all of its
	// columns. The rows are then added up into the counts of queues and
	// handlers.
	rows, err := q.QueryContext(
		ctx,
		`SELECT
			queue_id,
			message_type_id,
			handler_key,
			COUNT(*),
			COUNT(*) FILTER (WHERE next_attempt_at <= $1),
			COUNT(*) FILTER (WHERE failures > 0)
		FROM runkit.queued_messages
		GROUP BY queue_id, message_type_id, handler_key`,
		measuredAt,
	)
	if err != nil {
		return fmt.Errorf("unable to query queued messages: %w", err)
	}
	defer rows.Close()

	var (
		commands  = newQueuedCounts()
		deadlines = newQueuedCounts()
	)

	for rows.Next() {
		var (
			queueID    uuid.UUID
			typeID     uuid.UUID
			handlerKey uuid.UUID
			counts     messageCounts
		)

		if err := rows.Scan(
			xsql.UUID(&queueID),
			xsql.UUID(&typeID),
			xsql.UUID(&handlerKey),
			&counts.Pending,
			&counts.Due,
			&counts.Failing,
		); err != nil {
			return fmt.Errorf("unable to scan queued messages: %w", err)
		}

		// Only a deadline's row has a handler key.
		if handlerKey == uuid.Nil() {
			commands.AddToQueue(queueID, counts)

			if key, ok := commandHandlerKeys[typeID]; ok {
				commands.AddToHandler(key, counts)
			}
		} else {
			deadlines.AddToQueue(queueID, counts)
			deadlines.AddToHandler(handlerKey, counts)
		}
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("unable to iterate queued messages: %w", err)
	}

	observeCommands(m, commands)
	observeDeadlines(m, deadlines)

	return nil
}

// observeCommands reports the counts of queued commands to m.
func observeCommands(m *Measurement, c *queuedCounts) {
	for id, counts := range c.Queues {
		queueID := uuidpb.FromStd(id)

		m.Observe(
			id[:],
			metricsgrpc.NewQueueCommandsPendingBuilder().
				WithQueueId(queueID).
				WithCurrentCount(counts.Pending).
				Build(),
		)
		m.Observe(
			id[:],
			metricsgrpc.NewQueueCommandsDueBuilder().
				WithQueueId(queueID).
				WithCurrentCount(counts.Due).
				Build(),
		)
		m.Observe(
			id[:],
			metricsgrpc.NewQueueCommandsFailingBuilder().
				WithQueueId(queueID).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}

	for key, counts := range c.Handlers {
		handlerKey := uuidpb.FromStd(key)

		m.Observe(
			key[:],
			metricsgrpc.NewHandlerCommandsPendingBuilder().
				WithHandlerKey(handlerKey).
				WithCurrentCount(counts.Pending).
				Build(),
		)
		m.Observe(
			key[:],
			metricsgrpc.NewHandlerCommandsDueBuilder().
				WithHandlerKey(handlerKey).
				WithCurrentCount(counts.Due).
				Build(),
		)
		m.Observe(
			key[:],
			metricsgrpc.NewHandlerCommandsFailingBuilder().
				WithHandlerKey(handlerKey).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}
}

// observeDeadlines reports the counts of queued deadlines to m.
func observeDeadlines(m *Measurement, c *queuedCounts) {
	for id, counts := range c.Queues {
		queueID := uuidpb.FromStd(id)

		m.Observe(
			id[:],
			metricsgrpc.NewQueueDeadlinesPendingBuilder().
				WithQueueId(queueID).
				WithCurrentCount(counts.Pending).
				Build(),
		)
		m.Observe(
			id[:],
			metricsgrpc.NewQueueDeadlinesDueBuilder().
				WithQueueId(queueID).
				WithCurrentCount(counts.Due).
				Build(),
		)
		m.Observe(
			id[:],
			metricsgrpc.NewQueueDeadlinesFailingBuilder().
				WithQueueId(queueID).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}

	for key, counts := range c.Handlers {
		handlerKey := uuidpb.FromStd(key)

		m.Observe(
			key[:],
			metricsgrpc.NewHandlerDeadlinesPendingBuilder().
				WithHandlerKey(handlerKey).
				WithCurrentCount(counts.Pending).
				Build(),
		)
		m.Observe(
			key[:],
			metricsgrpc.NewHandlerDeadlinesDueBuilder().
				WithHandlerKey(handlerKey).
				WithCurrentCount(counts.Due).
				Build(),
		)
		m.Observe(
			key[:],
			metricsgrpc.NewHandlerDeadlinesFailingBuilder().
				WithHandlerKey(handlerKey).
				WithCurrentCount(counts.Failing).
				Build(),
		)
	}
}
