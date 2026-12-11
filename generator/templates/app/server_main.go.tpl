package main

import (
	"flag"
	"log"
	"net/http"

	"github.com/thomas666-beast/rennari-go/server"

	"__NAME__/internal/config"
	"__NAME__/server/events"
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

	events.Register(srv)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.Serve)

	log.Printf("listening on ws://%s/ws", cfg.Listen)
	log.Fatal(http.ListenAndServe(cfg.Listen, mux))
}
