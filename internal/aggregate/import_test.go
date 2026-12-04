package aggregate_test

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/enginekit/enginetest/stubs"
	"github.com/dogmatiq/protobuf/envelopepb"
	"github.com/dogmatiq/protobuf/identitypb"
	"github.com/dogmatiq/protobuf/uuidpb"
	. "github.com/dogmatiq/runkit/internal/aggregate"
	"github.com/dogmatiq/runkit/internal/x/xsql"
	"github.com/dogmatiq/runkit/internal/x/xtesting"
	"github.com/dogmatiq/spruce"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestImportInstance_eventsAreAppendedToTheTailOfAStream verifies that the
// imported events are appended to an existing stream, after its existing
// events, and that the instance is bound to that stream.
func TestImportInstance_eventsAreAppendedToTheTailOfAStream(t *testing.T) {
	db := xtesting.NewDatabase(t)
	streamID, _ := xtesting.AppendToNewEventStream(t, db, stubs.EventX1, stubs.EventX2)

	handler := newImportTestHandler()
	envelopes := packImportedEvents(t, stubs.EventA1, stubs.EventA2, stubs.EventA3)

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		handler,
		"<instance>",
		envelopes,
		&stubs.AggregateRootStub{},
	); err != nil {
		t.Fatal(err)
	}

	xtesting.ExpectContiguousEvents(
		t,
		db,
		streamID,
		2, // offset
		stubs.EventA1,
		stubs.EventA2,
		stubs.EventA3,
	)

	xtesting.ExpectQueryResult(
		t,
		"next offset of the event stream",
		5,
		db,
		`SELECT next_offset
		FROM eventstream.streams
		WHERE id = $1`,
		xsql.UUID(streamID),
	)

	xtesting.ExpectQueryResult(
		t,
		"event stream to which the aggregate instance is bound",
		streamID.AsString(),
		db,
		`SELECT stream_id::text
		FROM aggregate.instances
		WHERE handler_key = $1
		AND instance_id = $2`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	)

	xtesting.ExpectQueryResult(
		t,
		"number of events attributed to the aggregate instance",
		3,
		db,
		`SELECT COUNT(*)
		FROM eventstream.events
		WHERE aggregate_handler_key = $1
		AND aggregate_instance_id = $2`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	)
}

// TestImportInstance_eventsHaveTheirOwnCorrelationID verifies that each
// imported event's row has the correlation ID in its envelope.
func TestImportInstance_eventsHaveTheirOwnCorrelationID(t *testing.T) {
	db := xtesting.NewDatabase(t)
	envelopes := packImportedEvents(t, stubs.EventA1, stubs.EventA2)

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		newImportTestHandler(),
		"<instance>",
		envelopes,
		&stubs.AggregateRootStub{},
	); err != nil {
		t.Fatal(err)
	}

	for _, env := range envelopes {
		xtesting.ExpectQueryResult(
			t,
			"correlation ID of the event",
			env.GetHeader().GetCorrelationId().AsString(),
			db,
			`SELECT correlation_id::text
			FROM eventstream.events
			WHERE message_id = $1`,
			xsql.UUID(env.GetBody().GetMessageId()),
		)
	}
}

// TestImportInstance_snapshotIsTakenAfterTheLastEvent verifies that the import
// saves a snapshot of the aggregate root as of the last imported event.
func TestImportInstance_snapshotIsTakenAfterTheLastEvent(t *testing.T) {
	db := xtesting.NewDatabase(t)
	handler := newImportTestHandler()

	root := &stubs.AggregateRootStub{}
	root.ApplyEvent(stubs.EventA1)
	root.ApplyEvent(stubs.EventA2)

	want, err := root.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		handler,
		"<instance>",
		packImportedEvents(t, stubs.EventA1, stubs.EventA2),
		root,
	); err != nil {
		t.Fatal(err)
	}

	xtesting.ExpectQueryResult(
		t,
		"snapshot offset",
		1,
		db,
		`SELECT snapshot_offset
		FROM aggregate.instances
		WHERE handler_key = $1
		AND instance_id = $2`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	)

	xtesting.ExpectQueryResult(
		t,
		"snapshot",
		string(want),
		db,
		`SELECT convert_from(snapshot, 'UTF8')
		FROM aggregate.instances
		WHERE handler_key = $1
		AND instance_id = $2`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	)
}

// TestImportInstance_noSnapshotWhenRootDoesNotSupportSnapshots verifies that
// the import records the events without a snapshot if the aggregate root can't
// be marshaled.
func TestImportInstance_noSnapshotWhenRootDoesNotSupportSnapshots(t *testing.T) {
	db := xtesting.NewDatabase(t)
	handler := newImportTestHandler()

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		handler,
		"<instance>",
		packImportedEvents(t, stubs.EventA1),
		&stubs.AggregateRootStub{
			MarshalBinaryFunc: func() ([]byte, error) {
				return nil, dogma.ErrNotSupported
			},
		},
	); err != nil {
		t.Fatal(err)
	}

	xtesting.ExpectQueryResult(
		t,
		"aggregate instance has events but no snapshot",
		true, // bound to a stream, with no snapshot
		db,
		`SELECT stream_id IS NOT NULL
			AND snapshot IS NULL
			AND snapshot_offset IS NULL
		FROM aggregate.instances
		WHERE handler_key = $1
		AND instance_id = $2`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	)
}

// TestImportInstance_existingInstanceIsRefused verifies that the import fails,
// and records nothing, if the aggregate instance already has events.
func TestImportInstance_existingInstanceIsRefused(t *testing.T) {
	db := xtesting.NewDatabase(t)
	handler := newImportTestHandler()

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		handler,
		"<instance>",
		packImportedEvents(t, stubs.EventA1),
		&stubs.AggregateRootStub{},
	); err != nil {
		t.Fatal(err)
	}

	err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		handler,
		"<instance>",
		packImportedEvents(t, stubs.EventA2),
		&stubs.AggregateRootStub{},
	)
	if !errors.Is(err, ErrInstanceExists) {
		t.Fatalf("unexpected error: got %v, want %v", err, ErrInstanceExists)
	}

	xtesting.ExpectContiguousEvents(
		t,
		db,
		findBoundStream(t, db, handler),
		0, // offset
		stubs.EventA1,
	)
	xtesting.ExpectEventCount(t, db, 1)
}

// TestImportInstance_instanceWithoutEventsIsImported verifies that the import
// succeeds for an aggregate instance that has a row but no events.
func TestImportInstance_instanceWithoutEventsIsImported(t *testing.T) {
	db := xtesting.NewDatabase(t)
	handler := newImportTestHandler()

	xtesting.ExecOne(
		t,
		db,
		`INSERT INTO aggregate.instances (
			handler_key,
			instance_id
		) VALUES ($1, $2)`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	)

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		handler,
		"<instance>",
		packImportedEvents(t, stubs.EventA1),
		&stubs.AggregateRootStub{},
	); err != nil {
		t.Fatal(err)
	}

	xtesting.ExpectContiguousEvents(
		t,
		db,
		findBoundStream(t, db, handler),
		0, // offset
		stubs.EventA1,
	)
}

// TestImportInstance_emptyHistoryRecordsNothing verifies that an import with
// no events succeeds without creating the aggregate instance.
func TestImportInstance_emptyHistoryRecordsNothing(t *testing.T) {
	db := xtesting.NewDatabase(t)

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		newImportTestHandler(),
		"<instance>",
		nil, // envelopes
		&stubs.AggregateRootStub{},
	); err != nil {
		t.Fatal(err)
	}

	xtesting.ExpectQueryResult(
		t,
		"aggregate instance count",
		0,
		db,
		`SELECT COUNT(*)
		FROM aggregate.instances`,
	)
	xtesting.ExpectEventCount(t, db, 0)
}

// TestImportInstance_failureRecordsNothing verifies that an import that fails
// after appending its events records nothing.
func TestImportInstance_failureRecordsNothing(t *testing.T) {
	var failing atomic.Bool

	db := xtesting.NewDatabaseWithFailingQueries(
		t,
		func(query string, _ []any) bool {
			return failing.Load() &&
				strings.Contains(query, "UPDATE aggregate.instances")
		},
	)
	streamID := xtesting.CreateEventStream(t, db)
	failing.Store(true)

	if err := ImportInstance(
		t.Context(),
		spruce.NewTestLogger(t),
		db,
		newImportTestHandler(),
		"<instance>",
		packImportedEvents(t, stubs.EventA1, stubs.EventA2),
		&stubs.AggregateRootStub{},
	); err == nil {
		t.Fatal("expected an error")
	}

	failing.Store(false)

	xtesting.ExpectEventCount(t, db, 0)
	xtesting.ExpectQueryResult(
		t,
		"aggregate instance count",
		0,
		db,
		`SELECT COUNT(*)
		FROM aggregate.instances`,
	)
	xtesting.ExpectQueryResult(
		t,
		"next offset of the event stream",
		0,
		db,
		`SELECT next_offset
		FROM eventstream.streams
		WHERE id = $1`,
		xsql.UUID(streamID),
	)
}

// newImportTestHandler returns the identity of the aggregate handler whose
// instances the tests import.
func newImportTestHandler() *identitypb.Identity {
	return identitypb.New("<handler>", uuidpb.Generate())
}

// packImportedEvents returns an envelope for each of the given events, as the
// import scope builds them, recorded one hour apart.
func packImportedEvents(t testing.TB, events ...dogma.Event) []*envelopepb.Envelope {
	t.Helper()

	recordedAt := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	var envelopes []*envelopepb.Envelope

	for _, e := range events {
		mt, ok := dogma.RegisteredMessageTypeOf(e)
		if !ok {
			t.Fatalf("%T is not a registered message type", e)
		}

		data, err := e.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}

		id := uuidpb.Generate()

		header := envelopepb.NewHeaderBuilder().
			WithCausationId(id).
			WithCorrelationId(id).
			WithSource(
				envelopepb.NewSourceBuilder().
					WithApplication(identitypb.New("<app>", uuidpb.Generate())).
					Build(),
			).
			Build()

		message := envelopepb.NewMessageBuilder().
			WithTypeId(uuidpb.MustParse(mt.ID())).
			WithDescription(e.MessageDescription()).
			WithData(data).
			Build()

		body := envelopepb.NewBodyBuilder().
			WithMessageId(id).
			WithCreatedAt(timestamppb.New(recordedAt)).
			WithMessage(message).
			Build()

		envelopes = append(
			envelopes,
			envelopepb.NewEnvelopeBuilder().
				WithHeader(header).
				WithBody(body).
				Build(),
		)

		recordedAt = recordedAt.Add(time.Hour)
	}

	return envelopes
}

// findBoundStream returns the ID of the stream to which the handler's
// "<instance>" instance is bound.
func findBoundStream(
	t testing.TB,
	db xsql.Querier,
	handler *identitypb.Identity,
) *uuidpb.UUID {
	t.Helper()

	streamID := &uuidpb.UUID{}

	if err := db.QueryRowContext(
		t.Context(),
		`SELECT stream_id
		FROM aggregate.instances
		WHERE handler_key = $1
		AND instance_id = $2`,
		xsql.UUID(handler.GetKey()),
		"<instance>",
	).Scan(
		xsql.UUID(streamID),
	); err != nil {
		t.Fatalf("unable to find the bound event stream: %v", err)
	}

	return streamID
}
