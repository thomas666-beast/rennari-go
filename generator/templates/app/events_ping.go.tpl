package events

import "github.com/thomas666-beast/rennari-go/server"

func registerPing(srv *server.Server) {
	srv.On("ping", func(ctx *server.Context, payload interface{}) interface{} {
		return map[string]interface{}{"pong": payload}
	})
}
