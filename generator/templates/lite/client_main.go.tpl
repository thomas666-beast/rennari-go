package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"

	"github.com/thomas666-beast/rennari-go/client"

	"__NAME__/internal/config"
)

func run() error {
	path := flag.String("config", "__CLIENT_CONFIG__", "path to the private client YAML file")
	flag.Parse()

	cfg, err := config.LoadClient(*path)
	if err != nil {
		return err
	}

	c := client.New(cfg.URL, client.Options{
		AppToken:   cfg.TokenApp,
		Serializer: cfg.Serializer,
	})

	c.On("reply", func(payload interface{}) { log.Printf("reply: %v", payload) })
	c.On("chat", func(payload interface{}) { log.Printf("chat: %v", payload) })

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := c.Connect(ctx); err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		_ = c.Disconnect()
	}()

	ack, err := c.EmitWithAck("ping", map[string]interface{}{"n": 1})
	if err != nil {
		return err
	}
	log.Printf("ping acknowledged: %v", ack)

	if err := c.Emit("chat", map[string]interface{}{"text": "hello"}); err != nil {
		return err
	}

	// Wait returns the close error, for example code 4001 when the login failed.
	return c.Wait()
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
