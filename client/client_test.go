package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/server"
)

const testToken = "test-only-application-token-1234567890"

func startServer(t *testing.T, opts server.Options, setup func(*server.Server)) (*server.Server, *httptest.Server) {
	t.Helper()
	srv := server.New(opts)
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

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestEchoRoundTrip(t *testing.T) {
	srv, hs := startServer(t, server.Options{Mock: true}, func(s *server.Server) {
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

func TestAckWithMsgpackAndJSON(t *testing.T) {
	for _, serializer := range []string{"msgpack", "json"} {
		t.Run(serializer, func(t *testing.T) {
			srv, hs := startServer(t, server.Options{Mock: true, Serializer: serializer}, func(s *server.Server) {
				s.On("ping", func(ctx *server.Context, p interface{}) interface{} { return nil })
			})
			defer hs.Close()
			defer srv.Close()

			c := New(wsURL(hs), Options{Serializer: serializer, AckTimeout: 2 * time.Second, Retries: -1})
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
		})
	}
}

func TestAckFailsWhenConnectionDrops(t *testing.T) {
	srv, hs := startServer(t, server.Options{Mock: true}, func(s *server.Server) {
		s.On("slow", func(ctx *server.Context, p interface{}) interface{} {
			ctx.Close(1000)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{AckTimeout: 5 * time.Second})
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	errc := make(chan error, 1)
	go func() {
		_, err := c.EmitWithAck("slow", nil)
		errc <- err
	}()

	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("expected an error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("EmitWithAck did not return after the connection closed")
	}
}

func TestNamespaceDispatch(t *testing.T) {
	srv, hs := startServer(t, server.Options{Mock: true}, func(s *server.Server) {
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

	if err := chat.Emit("hello", map[string]interface{}{"n": 1}); err != nil {
		t.Fatalf("emit: %v", err)
	}

	select {
	case p := <-got:
		m, _ := p.(map[string]interface{})
		if m["from"] != "/chat" {
			t.Fatalf("from = %v", m["from"])
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestSessionID(t *testing.T) {
	srv, hs := startServer(t, server.Options{Mock: true, Recovery: true}, nil)
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{})
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	waitFor(t, "session id", func() bool { return c.SessionID() != "" })
}

func TestAppTokenAccepted(t *testing.T) {
	srv, hs := startServer(t, server.Options{AppToken: testToken}, func(s *server.Server) {
		s.On("echo", func(ctx *server.Context, p interface{}) interface{} {
			ctx.SendToSelf("echo_back", p)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{AppToken: testToken})
	got := make(chan interface{}, 1)
	c.On("echo_back", func(p interface{}) { got <- p })

	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Disconnect()

	_ = c.Emit("echo", map[string]interface{}{"x": 1})
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestWrongAppTokenReportsClose4001(t *testing.T) {
	srv, hs := startServer(t, server.Options{AppToken: testToken}, nil)
	defer hs.Close()
	defer srv.Close()

	c := New(wsURL(hs), Options{AppToken: "another-application-token-1234567890ab"})
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}

	errc := make(chan error, 1)
	go func() { errc <- c.Wait() }()

	select {
	case err := <-errc:
		if !websocket.IsCloseError(err, server.CloseAuthFailed) {
			t.Fatalf("Wait() = %v, want close code 4001", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout")
	}
}

func TestReconnectResumesSession(t *testing.T) {
	srv, hs := startServer(t, server.Options{Mock: true, Recovery: true}, func(s *server.Server) {
		s.On("shout", func(ctx *server.Context, p interface{}) interface{} {
			ctx.Broadcast("shouted", p)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	a := New(wsURL(hs), Options{})
	got := make(chan interface{}, 4)
	a.On("shouted", func(p interface{}) { got <- p })
	if err := a.Connect(context.Background()); err != nil {
		t.Fatalf("connect a: %v", err)
	}
	waitFor(t, "session id", func() bool { return a.SessionID() != "" })

	_ = a.Disconnect()
	time.Sleep(200 * time.Millisecond) // let the server mark the session offline

	b := New(wsURL(hs), Options{})
	if err := b.Connect(context.Background()); err != nil {
		t.Fatalf("connect b: %v", err)
	}
	defer b.Disconnect()
	_ = b.Emit("shout", map[string]interface{}{"n": 1})
	time.Sleep(200 * time.Millisecond) // let the broadcast be buffered

	if err := a.Connect(context.Background()); err != nil {
		t.Fatalf("reconnect a: %v", err)
	}
	defer a.Disconnect()

	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("missed frame was not replayed after reconnect")
	}
}
