package main

import (
	"log"

	"github.com/thomas666-beast/rennari-go/client"
)

// registerEvents attaches every client-side event handler.
func registerEvents(c *client.Client) {
	c.On("reply", func(payload interface{}) { log.Printf("reply: %v", payload) })
	c.On("chat", func(payload interface{}) { log.Printf("chat: %v", payload) })
}
