package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/protocol"
)

func startServer(t *testing.T, opts Options, setup func(*Server)) (*Server, *httptest.Server) {
	t.Helper()
	srv := New(opts)
	if setup != nil {
		setup(srv)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.Serve)
	httpSrv := httptest.NewServer(mux)
	return srv, httpSrv
}

func connect(t *testing.T, url string) (*websocket.Conn, chan *protocol.Frame) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(url, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	frames := make(chan *protocol.Frame, 32)
	go func() {
		for {
			_, bytes, err := conn.ReadMessage()
			if err != nil {
				close(frames)
				return
			}
			f, err := protocol.Decode(bytes, protocol.DecodeOptions{})
			if err != nil {
				continue
			}
			frames <- f
		}
	}()
	return conn, frames
}

func awaitFrame(t *testing.T, frames chan *protocol.Frame, pred func(*protocol.Frame) bool, timeout time.Duration) *protocol.Frame {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case f, ok := <-frames:
			if !ok {
				return nil
			}
			if pred(f) {
				return f
			}
		case <-deadline:
			return nil
		}
	}
}

func TestEcho(t *testing.T) {
	srv, httpSrv := startServer(t, Options{Mock: true}, func(s *Server) {
		s.On("echo", func(ctx *Context, p interface{}) interface{} {
			ctx.SendToSelf("echo_back", p)
			return nil
		})
	})
	defer httpSrv.Close()
	defer srv.Close()

	conn, frames := connect(t, httpSrv.URL)
	defer conn.Close()

	bytes, _ := protocol.Encode("echo", map[string]interface{}{"text": "hi"}, protocol.EncodeOptions{})
	conn.WriteMessage(websocket.BinaryMessage, bytes)

	f := awaitFrame(t, frames, func(f *protocol.Frame) bool { return f.Event == "echo_back" }, time.Second)
	if f == nil {
		t.Fatal("no echo_back")
	}
}

func TestNamespaceDispatch(t *testing.T) {
	srv, httpSrv := startServer(t, Options{Mock: true}, func(s *Server) {
		s.Namespace("/chat").On("hello", func(ctx *Context, p interface{}) interface{} {
			ctx.SendToSelf("hello_back", map[string]interface{}{"from": ctx.Namespace, "got": p})
			return nil
		})
	})
	defer httpSrv.Close()
	defer srv.Close()

	conn, frames := connect(t, httpSrv.URL)
	defer conn.Close()

	b, _ := protocol.Encode("rennari_nsp", map[string]interface{}{"name": "/chat"}, protocol.EncodeOptions{})
	conn.WriteMessage(websocket.BinaryMessage, b)
	if awaitFrame(t, frames, func(f *protocol.Frame) bool { return f.Event == "rennari_nsp_ok" }, time.Second) == nil {
		t.Fatal("no nsp_ok")
	}

	b, _ = protocol.Encode("hello", map[string]interface{}{"n": 1}, protocol.EncodeOptions{Namespace: "/chat"})
	conn.WriteMessage(websocket.BinaryMessage, b)

	f := awaitFrame(t, frames, func(f *protocol.Frame) bool { return f.Event == "hello_back" }, time.Second)
	if f == nil {
		t.Fatal("no hello_back")
	}
	if f.Namespace != "/chat" {
		t.Errorf("namespace = %q", f.Namespace)
	}
}

func TestAck(t *testing.T) {
	srv, httpSrv := startServer(t, Options{Mock: true}, func(s *Server) {
		s.On("ping", func(ctx *Context, p interface{}) interface{} { return nil })
	})
	defer httpSrv.Close()
	defer srv.Close()

	conn, frames := connect(t, httpSrv.URL)
	defer conn.Close()

	id := int64(7)
	b, _ := protocol.Encode("ping", nil, protocol.EncodeOptions{ID: &id})
	conn.WriteMessage(websocket.BinaryMessage, b)

	f := awaitFrame(t, frames, func(f *protocol.Frame) bool { return f.Event == "rennari_ack" }, time.Second)
	if f == nil {
		t.Fatal("no ack")
	}
	m, _ := f.Data.(map[string]interface{})
	if m["id"] != id {
		t.Errorf("ack id = %v, want %d", m["id"], id)
	}
}

func TestBadFrame(t *testing.T) {
	srv, httpSrv := startServer(t, Options{Mock: true}, nil)
	defer httpSrv.Close()
	defer srv.Close()

	conn, _ := connect(t, httpSrv.URL)
	defer conn.Close()

	conn.WriteMessage(websocket.BinaryMessage, []byte{0xff, 0xff, 0xff})

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := conn.ReadMessage()
	if err == nil {
		t.Fatal("expected close")
	}
}

func TestAuthRejection(t *testing.T) {
	srv, httpSrv := startServer(t, Options{
		AuthCb: func(r *http.Request) (interface{}, error) { return nil, nil },
	}, nil)
	defer httpSrv.Close()
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http") + "/ws"
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected 401")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %v", resp)
	}
}

func TestRecovery(t *testing.T) {
	srv, httpSrv := startServer(t, Options{Mock: true, Recovery: true}, func(s *Server) {
		s.On("echo", func(ctx *Context, p interface{}) interface{} {
			ctx.SendToSelf("echo_back", p)
			return nil
		})
	})
	defer httpSrv.Close()
	defer srv.Close()

	conn, frames := connect(t, httpSrv.URL)
	sess := awaitFrame(t, frames, func(f *protocol.Frame) bool { return f.Event == "rennari_session" }, time.Second)
	if sess == nil {
		t.Fatal("no session")
	}
	m := sess.Data.(map[string]interface{})
	sid := m["id"].(string)
	off := sess.Offset
	conn.Close()
	time.Sleep(50 * time.Millisecond)

	conn2, frames2 := connect(t, httpSrv.URL)
	defer conn2.Close()

	b, _ := protocol.Encode("rennari_resume", map[string]interface{}{
		"session_id": sid,
		"offset":     off,
	}, protocol.EncodeOptions{})
	conn2.WriteMessage(websocket.BinaryMessage, b)

	f := awaitFrame(t, frames2, func(f *protocol.Frame) bool { return f.Event == "rennari_resumed" }, time.Second)
	if f == nil {
		t.Fatal("no resumed")
	}
}

func TestJSONRoundTrip(t *testing.T) {
	var buf strings.Builder
	_ = json.NewEncoder(&buf).Encode(map[string]string{"x": "y"})
	if buf.Len() == 0 {
		t.Fatal("json encoder unusable")
	}
}
