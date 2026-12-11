// Package events holds one file per server event.
package events

import "github.com/thomas666-beast/rennari-go/server"

// Register wires every event handler. Add a file per event and call it here.
func Register(srv *server.Server) {
	registerPing(srv)
	registerChat(srv)
}
