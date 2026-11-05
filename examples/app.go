package main

import (
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/thomas666-beast/rennari-go/server"
)

var tokens = map[string]interface{}{
	"alice-token": map[string]interface{}{"id": "alice", "userId": 1},
	"bob-token":   map[string]interface{}{"id": "bob", "userId": 2},
}

func main() {
	srv := server.New(server.Options{
		Recovery: true,
		AuthCb: func(r *http.Request) (interface{}, error) {
			token := r.URL.Query().Get("token")
			return tokens[token], nil
		},
	})

	srv.OnConnect(func(ctx *server.Context, identity interface{}) {
		log.Printf("[server] connect conn=%d identity=%v", ctx.ID(), identity)
	})

	srv.OnDisconnect(func(ctx *server.Context, identity interface{}) {
		log.Printf("[server] disconnect conn=%d identity=%v", ctx.ID(), identity)
	})

	srv.On("chat", func(ctx *server.Context, p interface{}) interface{} {
		m := p.(map[string]interface{})
		room, _ := m["room"].(string)
		ctx.Join(room)
		ctx.BroadcastToRoom(room, "chat", map[string]interface{}{
			"room": room,
			"from": ctx.ID(),
			"text": m["text"],
		})
		return nil
	})

	srv.On("ping", func(ctx *server.Context, p interface{}) interface{} {
		ctx.SendToSelf("pong", map[string]interface{}{"got": p})
		return nil
	})

	srv.On("whoami", func(ctx *server.Context, p interface{}) interface{} {
		return map[string]interface{}{"userId": 1, "name": "alice"}
	})

	srv.Namespace("/chat").On("hello", func(ctx *server.Context, p interface{}) interface{} {
		ctx.SendToSelf("hello_back", map[string]interface{}{
			"from": ctx.Namespace,
			"got":  p,
		})
		return nil
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.Serve)

	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	addr := "127.0.0.1:" + port
	fmt.Printf("[server] listening on ws://%s/ws\n", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}
