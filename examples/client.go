package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/thomas666-beast/rennari-go/client"
)

func main() {
	port := "3000"
	if len(os.Args) > 1 {
		port = os.Args[1]
	}
	url := fmt.Sprintf("ws://127.0.0.1:%s/ws?token=alice-token", port)

	c := client.New(url, client.Options{
		AckTimeout: 2 * time.Second,
		Retries:    1,
	})

	c.On("chat", func(p interface{}) {
		fmt.Println("[client] chat", p)
	})
	c.On("pong", func(p interface{}) {
		fmt.Println("[client] pong", p)
	})
	c.On("reply", func(p interface{}) {
		fmt.Println("[client] reply", p)
	})

	chat := c.Of("/chat")
	chat.On("hello_back", func(p interface{}) {
		fmt.Println("[client] hello_back", p)
	})

	if err := c.Connect(context.Background()); err != nil {
		log.Fatalf("[client] connect: %v", err)
	}
	defer c.Disconnect()

	time.Sleep(200 * time.Millisecond)
	fmt.Println("[client] session", c.SessionID)

	c.Emit("chat", map[string]interface{}{"room": "lobby", "text": "hello from go"})
	chat.Emit("hello", map[string]interface{}{"n": 1})

	ack, err := c.EmitWithAck("ping", map[string]interface{}{"n": 42})
	if err != nil {
		fmt.Println("[client] ack error:", err)
	} else {
		fmt.Println("[client] ack", ack)
	}

	time.Sleep(300 * time.Millisecond)
}
