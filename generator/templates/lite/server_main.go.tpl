package main

import (
	"flag"
	"log"
	"net/http"

	"github.com/thomas666-beast/rennari-go/server"

	"__NAME__/internal/config"
)

func main() {
	path := flag.String("config", "__SERVER_CONFIG__", "path to the private server YAML file")
	flag.Parse()

	cfg, err := config.LoadServer(*path)
	if err != nil {
		log.Fatal(err)
	}

	srv := server.New(server.Options{
		AppToken:       cfg.TokenApp,
		AllowedOrigins: cfg.AllowedOrigins,
		Recovery:       cfg.Recovery,
		Serializer:     cfg.Serializer,
	})

	srv.On("ping", func(ctx *server.Context, payload interface{}) interface{} {
		return map[string]interface{}{"pong": payload}
	})

	srv.On("chat", func(ctx *server.Context, payload interface{}) interface{} {
		ctx.Broadcast("chat", payload)
		return nil
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.Serve)

	log.Printf("listening on ws://%s/ws", cfg.Listen)
	log.Fatal(http.ListenAndServe(cfg.Listen, mux))
}
