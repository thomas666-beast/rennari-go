package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thomas666-beast/rennari-go/server"
)

func startServer(t *testing.T, setup func(*server.Server)) (*server.Server, *httptest.Server) {
	t.Helper()
	srv := server.New(server.Options{Mock: true, Recovery: true})
	if setup != nil {
		setup(srv)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.Serve)
	return srv, httptest.NewServer(mux)
}

func wsURL(hs *httptest.Server) string {
	return "ws" + strings.TrimPrefix(hs.URL, "http") + "/ws"
}

func TestEchoRoundTrip(t *testing.T) {
	srv, hs := startServer(t, func(s *server.Server) {
		s.On("echo", func(ctx *server.Context, p interface{}) interface{} {
			ctx.SendToSelf("echo_back", p)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{})
	got := make(chan interface{}, 1)
	c.On("echo_back", func(p interface{}) { got <- p })

	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	if err := c.Emit("echo", map[string]interface{}{"text": "hi"}); err != nil {
		t.Fatalf("emit: %v", err)
	}

	select {
	case p := <-got:
		if p == nil {
			t.Fatal("nil payload")
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestAck(t *testing.T) {
	srv, hs := startServer(t, func(s *server.Server) {
		s.On("ping", func(ctx *server.Context, p interface{}) interface{} {
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{AckTimeout: 2 * time.Second, Retries: 1})
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	ack, err := c.EmitWithAck("ping", map[string]interface{}{"n": 1})
	if err != nil {
		t.Fatalf("ack: %v", err)
	}
	if ack == nil {
		t.Fatal("nil ack")
	}
}

func TestNamespaceDispatch(t *testing.T) {
	srv, hs := startServer(t, func(s *server.Server) {
		s.Namespace("/chat").On("hello", func(ctx *server.Context, p interface{}) interface{} {
			ctx.SendToSelf("hello_back", map[string]interface{}{"from": ctx.Namespace, "got": p})
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{})
	chat := c.Of("/chat")
	got := make(chan interface{}, 1)
	chat.On("hello_back", func(p interface{}) { got <- p })

	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	time.Sleep(100 * time.Millisecond)

	if err := chat.Emit("hello", map[string]interface{}{"n": 1}); err != nil {
		t.Fatalf("emit: %v", err)
	}

	select {
	case p := <-got:
		m := p.(map[string]interface{})
		if m["from"] != "/chat" {
			t.Fatalf("from = %v", m["from"])
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestSessionID(t *testing.T) {
	srv, hs := startServer(t, nil)
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{})
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	time.Sleep(100 * time.Millisecond)
	if c.SessionID == "" {
		t.Fatal("no session id")
	}
}
