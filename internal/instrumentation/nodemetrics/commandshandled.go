package nodemetrics

import (
	"maps"
	"sync"
	"uuid"
)

// HandlerMessageType identifies one handler and one message type.
type HandlerMessageType struct {
	HandlerKey    uuid.UUID
	MessageTypeID uuid.UUID
}

// CommandsHandled counts the commands that each handler has handled on this
// node since the engine started, for each command type.
//
// The zero value is ready to use.
type CommandsHandled struct {
	// m guards counts and changed.
	m sync.Mutex

	// counts is the number of commands handled, by handler and command type.
	counts map[HandlerMessageType]uint64

	// changed is the channel that the next call to Record closes. It is nil
	// while no call to Load has returned a channel that is still open.
	changed chan struct{}
}

// Record adds one to the number of commands of the given type that the given
// handler has handled. The caller calls it after the transaction that handled
// the command commits.
func (c *CommandsHandled) Record(handlerKey, commandTypeID uuid.UUID) {
	c.m.Lock()
	defer c.m.Unlock()

	if c.counts == nil {
		c.counts = map[HandlerMessageType]uint64{}
	}

	c.counts[HandlerMessageType{handlerKey, commandTypeID}]++

	// A call to Record makes a new channel only when a call to Load asks for
	// one. The calls to Record between two calls to Load allocate nothing.
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}

// Load returns a copy of the counts, and a channel that is closed when a count
// changes.
func (c *CommandsHandled) Load() (map[HandlerMessageType]uint64, <-chan struct{}) {
	c.m.Lock()
	defer c.m.Unlock()

	if c.changed == nil {
		c.changed = make(chan struct{})
	}

	return maps.Clone(c.counts), c.changed
}
