package runkit

import (
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/dogmatiq/dogma"
	"github.com/dogmatiq/protobuf/envelopepb"
	"github.com/dogmatiq/protobuf/uuidpb"
	"github.com/dogmatiq/runkit/internal/x/xmessage"
	"github.com/dogmatiq/runkit/internal/x/xslog"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// AggregateImportScope represents the context within which
// [Engine.ImportAggregateInstance] imports the history of an aggregate
// instance.
//
// R is the application-defined [dogma.AggregateRoot] type for the instance's
// handler.
type AggregateImportScope[R dogma.AggregateRoot] interface {
	// InstanceID returns the ID of the aggregate instance being imported.
	InstanceID() string

	// RecordEvent records e as an event that the instance recorded at the
	// given time.
	//
	// Call it once for each event in the instance's history, in the order in
	// which the instance recorded them. It applies e to the aggregate root
	// immediately.
	//
	// It panics if the handler isn't configured to record events of e's type,
	// if e is invalid, or if e can't be marshaled.
	RecordEvent(now time.Time, e dogma.Event)

	// Log records an informational message using [fmt.Printf]-style
	// formatting.
	Log(format string, args ...any)
}

// aggregateImportScope implements [AggregateImportScope].
type aggregateImportScope struct {
	// Envelopes are the envelopes of the events recorded through the scope, in
	// the order in which they were recorded.
	Envelopes []*envelopepb.Envelope

	// source is the source of each event: the application, the aggregate
	// handler and the instance being imported.
	source *envelopepb.Source

	// root is the aggregate root to which each event is applied.
	root dogma.AggregateRoot

	// eventTypes is the set of event types that the handler records.
	eventTypes map[reflect.Type]struct{}

	// appLogger is the target for the log messages about the instance.
	appLogger *slog.Logger
}

func (s *aggregateImportScope) InstanceID() string {
	return s.source.GetInstanceId()
}

func (s *aggregateImportScope) RecordEvent(now time.Time, e dogma.Event) {
	if _, ok := s.eventTypes[reflect.TypeOf(e)]; !ok {
		panic(fmt.Sprintf("this handler is not configured to record events of type %T", e))
	}

	env := s.pack(now, e)

	if err := e.Validate(
		xmessage.ValidationScope{
			IsNewMessage: true,
			Envelope:     env,
		},
	); err != nil {
		panic(fmt.Sprintf("event of type %T is invalid: %s", e, err))
	}

	s.root.ApplyEvent(e)
	s.Envelopes = append(s.Envelopes, env)

	s.appLogger.Info(
		e.MessageDescription(),
		xslog.Envelope("event", env),
	)
}

func (s *aggregateImportScope) Log(format string, args ...any) {
	s.appLogger.Info(fmt.Sprintf(format, args...))
}

// pack returns an envelope containing e, recorded at the given time.
//
// No message caused the event. The event's message ID is therefore also its
// causation ID and its correlation ID.
func (s *aggregateImportScope) pack(now time.Time, e dogma.Event) *envelopepb.Envelope {
	mt, ok := dogma.RegisteredMessageTypeOf(e)
	if !ok {
		panic(fmt.Sprintf("%T is not a registered message type", e))
	}

	data, err := e.MarshalBinary()
	if err != nil {
		panic(fmt.Sprintf("unable to marshal %T: %s", e, err))
	}

	id := uuidpb.Generate()
	typeID := uuidpb.MustParse(mt.ID())
	createdAt := timestamppb.New(now)

	header := envelopepb.NewHeaderBuilder().
		WithCausationId(id).
		WithCorrelationId(id).
		WithSource(s.source).
		Build()

	message := envelopepb.NewMessageBuilder().
		WithTypeId(typeID).
		WithDescription(e.MessageDescription()).
		WithData(data).
		Build()

	body := envelopepb.NewBodyBuilder().
		WithMessageId(id).
		WithCreatedAt(createdAt).
		WithMessage(message).
		Build()

	env := envelopepb.NewEnvelopeBuilder().
		WithHeader(header).
		WithBody(body).
		Build()

	if err := env.Validate(); err != nil {
		panic(fmt.Sprintf("invalid envelope for %T: %s", e, err))
	}

	return env
}
