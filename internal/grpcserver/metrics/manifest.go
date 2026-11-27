package metrics

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
)

// Manifest is the list of the metrics that one call of the MetricsAPI service
// supports. The preamble of the call lists them in the same order.
type Manifest struct {
	names []string
	set   map[string]struct{}
}

// nameOf returns the full name of the message type M. The MetricsAPI protocol
// identifies a metric by the full name of its message.
func nameOf[M any, P interface {
	*M
	proto.Message
}]() string {
	return string(proto.MessageName(P(new(M))))
}

// newManifest returns a manifest that lists the metrics with the given names,
// in order. Each name is the full name of a metric's message. [nameOf] gives the
// name of a message type.
//
// It panics if two names are equal.
func newManifest(names ...string) Manifest {
	m := Manifest{
		names: slices.Clone(names),
		set:   make(map[string]struct{}, len(names)),
	}

	for _, name := range names {
		if _, ok := m.set[name]; ok {
			panic(fmt.Sprintf("%s is listed twice", name))
		}

		m.set[name] = struct{}{}
	}

	return m
}

// Names returns a copy of the list: the full name of each metric's message, in
// order.
func (m Manifest) Names() []string {
	return slices.Clone(m.names)
}

// has returns true if the manifest lists the metric with the given name.
func (m Manifest) has(name string) bool {
	_, ok := m.set[name]
	return ok
}
