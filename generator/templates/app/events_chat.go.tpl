package events

import "github.com/thomas666-beast/rennari-go/server"

func registerChat(srv *server.Server) {
	srv.On("chat", func(ctx *server.Context, payload interface{}) interface{} {
		ctx.Broadcast("chat", payload)
		return nil
	})
}
