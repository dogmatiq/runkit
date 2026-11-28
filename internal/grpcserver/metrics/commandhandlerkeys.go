package metrics

import (
	"uuid"

	"github.com/dogmatiq/enginekit/config"
)

// commandHandlerKeys gives the key of the handler that handles each type of
// command that an application handles, by the ID of the type.
//
// The queued commands do not say which handler they are for, so the metrics of
// each handler's commands need this to find it.
type commandHandlerKeys struct {
	handlerKeys map[uuid.UUID]uuid.UUID
}

// newCommandHandlerKeys returns the handler keys of the command types that app
// handles.
func newCommandHandlerKeys(app *config.Application) commandHandlerKeys {
	handlerKeys := map[uuid.UUID]uuid.UUID{}

	for _, handler := range app.Handlers() {
		routes := handler.
			RouteSet().
			Filter(config.FilterByRouteType(config.HandlesCommandRouteType)).
			Routes()

		for route := range routes {
			typeID := route.MessageTypeID.Get().AsStd()
			handlerKeys[typeID] = handler.Identity().GetKey().AsStd()
		}
	}

	return commandHandlerKeys{handlerKeys}
}

// of returns the key of the handler that handles the commands of the type with
// the given ID. The result is false if no handler does.
func (k commandHandlerKeys) of(commandTypeID uuid.UUID) (uuid.UUID, bool) {
	key, ok := k.handlerKeys[commandTypeID]
	return key, ok
}

// deadlineSubjectsOf returns the subjects of the handler metrics of deadlines
// that app describes: each process handler together with each type of deadline
// that it schedules.
func deadlineSubjectsOf(app *config.Application) map[handlerMessageType]struct{} {
	subjects := map[handlerMessageType]struct{}{}

	for _, handler := range app.Handlers() {
		routes := handler.
			RouteSet().
			Filter(config.FilterByRouteType(config.SchedulesDeadlineRouteType)).
			Routes()

		for route := range routes {
			subjects[handlerMessageType{
				handler.Identity().GetKey().AsStd(),
				route.MessageTypeID.Get().AsStd(),
			}] = struct{}{}
		}
	}

	return subjects
}
