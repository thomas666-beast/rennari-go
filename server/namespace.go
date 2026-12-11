package server

import (
	"sort"
	"sync"
)

type Namespace struct {
	Name        string
	mu          sync.RWMutex
	handlers    map[string]Handler
	rooms       map[string]map[int64]struct{}
	connections map[int64]struct{}
}

func newNamespace(name string) *Namespace {
	return &Namespace{
		Name:        name,
		handlers:    make(map[string]Handler),
		rooms:       make(map[string]map[int64]struct{}),
		connections: make(map[int64]struct{}),
	}
}

func (n *Namespace) On(event string, h Handler) *Namespace {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[event] = h
	return n
}

func (n *Namespace) handlerFor(event string) (Handler, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	h, ok := n.handlers[event]
	return h, ok
}

func (n *Namespace) attach(id int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connections[id] = struct{}{}
}

func (n *Namespace) detach(id int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.connections, id)
	for room, members := range n.rooms {
		delete(members, id)
		if len(members) == 0 {
			delete(n.rooms, room)
		}
	}
}

// rebind moves a resumed session's membership and rooms to a new connection id.
func (n *Namespace) rebind(oldID, newID int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.connections[oldID]; ok {
		delete(n.connections, oldID)
		n.connections[newID] = struct{}{}
	}
	for _, members := range n.rooms {
		if _, ok := members[oldID]; ok {
			delete(members, oldID)
			members[newID] = struct{}{}
		}
	}
}

func (n *Namespace) join(id int64, room string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.connections[id]; !ok {
		return
	}
	m, ok := n.rooms[room]
	if !ok {
		m = make(map[int64]struct{})
		n.rooms[room] = m
	}
	m[id] = struct{}{}
}

func (n *Namespace) leave(id int64, room string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	m, ok := n.rooms[room]
	if !ok {
		return
	}
	delete(m, id)
	if len(m) == 0 {
		delete(n.rooms, room)
	}
}

func (n *Namespace) membersOf(room string) []int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	m, ok := n.rooms[room]
	if !ok {
		return nil
	}
	out := make([]int64, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (n *Namespace) roomsOf(id int64) []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var out []string
	for room, members := range n.rooms {
		if _, ok := members[id]; ok {
			out = append(out, room)
		}
	}
	sort.Strings(out)
	return out
}

func (n *Namespace) allConnections() []int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]int64, 0, len(n.connections))
	for id := range n.connections {
		out = append(out, id)
	}
	return out
}
