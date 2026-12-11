package server

type Context struct {
	srv       *Server
	connID    int64
	Namespace string
}

func (c *Context) ID() int64   { return c.connID }
func (c *Context) Nsp() string { return c.Namespace }

// Identity returns the identity produced by the auth callback.
func (c *Context) Identity() interface{} { return c.srv.identityOf(c.connID) }

// Close closes this connection with the given WebSocket close code.
func (c *Context) Close(code int) { c.srv.closeByID(c.connID, code) }

func (c *Context) Join(room string) *Context {
	c.srv.namespace(c.Namespace).join(c.connID, room)
	return c
}

func (c *Context) Leave(room string) *Context {
	c.srv.namespace(c.Namespace).leave(c.connID, room)
	return c
}

func (c *Context) MembersOf(room string) []int64 {
	return c.srv.namespace(c.Namespace).membersOf(room)
}

func (c *Context) Rooms() []string {
	return c.srv.namespace(c.Namespace).roomsOf(c.connID)
}

func (c *Context) SendToSelf(event string, payload interface{}) bool {
	return c.srv.sendToConnection(c.connID, event, payload, c.Namespace)
}

func (c *Context) SendTo(toID int64, event string, payload interface{}) bool {
	return c.srv.sendToConnection(toID, event, payload, c.Namespace)
}

func (c *Context) Broadcast(event string, payload interface{}) int {
	n := 0
	for _, id := range c.srv.namespace(c.Namespace).allConnections() {
		if c.srv.sendToConnection(id, event, payload, c.Namespace) {
			n++
		}
	}
	return n
}

func (c *Context) BroadcastToRoom(room, event string, payload interface{}) int {
	n := 0
	for _, id := range c.srv.namespace(c.Namespace).membersOf(room) {
		if c.srv.sendToConnection(id, event, payload, c.Namespace) {
			n++
		}
	}
	return n
}
