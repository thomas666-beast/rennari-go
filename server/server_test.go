package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/protocol"
)

const testToken = "test-only-application-token-1234567890"

type peer struct {
	conn   *websocket.Conn
	frames chan *protocol.Frame
	closed chan int
}

func startServer(t *testing.T, opts Options, setup func(*Server)) (*Server, *httptest.Server) {
	t.Helper()
	srv := New(opts)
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

func dial(t *testing.T, hs *httptest.Server, header http.Header) *peer {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL(hs), header)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	p := &peer{conn: conn, frames: make(chan *protocol.Frame, 64), closed: make(chan int, 1)}
	go func() {
		defer close(p.frames)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				code := -1
				if ce, ok := err.(*websocket.CloseError); ok {
					code = ce.Code
				}
				p.closed <- code
				return
			}
			if f, err := protocol.Decode(data, protocol.DecodeOptions{}); err == nil {
				p.frames <- f
			}
		}
	}()
	return p
}

func send(t *testing.T, p *peer, event string, payload interface{}, opts protocol.EncodeOptions) {
	t.Helper()
	b, err := protocol.Encode(event, payload, opts)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := p.conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func awaitFrame(p *peer, event string, timeout time.Duration) *protocol.Frame {
	deadline := time.After(timeout)
	for {
		select {
		case f, ok := <-p.frames:
			if !ok {
				return nil
			}
			if f.Event == event {
				return f
			}
		case <-deadline:
			return nil
		}
	}
}

func awaitClose(p *peer, timeout time.Duration) int {
	select {
	case code := <-p.closed:
		return code
	case <-time.After(timeout):
		return -2
	}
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

func tokenHeader(token string) http.Header {
	h := http.Header{}
	h.Set(AppTokenHeader, token)
	return h
}

func TestEcho(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true}, func(s *Server) {
		s.On("echo", func(ctx *Context, p interface{}) interface{} {
			ctx.SendToSelf("echo_back", p)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	send(t, p, "echo", map[string]interface{}{"text": "hi"}, protocol.EncodeOptions{})
	if awaitFrame(p, "echo_back", time.Second) == nil {
		t.Fatal("no echo_back")
	}
}

func TestNamespaceDispatch(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true}, func(s *Server) {
		s.Namespace("/chat").On("hello", func(ctx *Context, p interface{}) interface{} {
			ctx.SendToSelf("hello_back", map[string]interface{}{"from": ctx.Namespace, "got": p})
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	send(t, p, "rennari_nsp", map[string]interface{}{"name": "/chat"}, protocol.EncodeOptions{})
	if awaitFrame(p, "rennari_nsp_ok", time.Second) == nil {
		t.Fatal("no nsp_ok")
	}

	send(t, p, "hello", map[string]interface{}{"n": 1}, protocol.EncodeOptions{Namespace: "/chat"})
	f := awaitFrame(p, "hello_back", time.Second)
	if f == nil {
		t.Fatal("no hello_back")
	}
	if f.Namespace != "/chat" {
		t.Errorf("namespace = %q", f.Namespace)
	}
}

func TestUnjoinedNamespaceCloses(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true}, func(s *Server) {
		s.Namespace("/chat").On("hello", func(ctx *Context, p interface{}) interface{} { return nil })
	})
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	send(t, p, "hello", nil, protocol.EncodeOptions{Namespace: "/chat"})
	if code := awaitClose(p, 2*time.Second); code != CloseUnknownNsp {
		t.Fatalf("close code = %d, want %d", code, CloseUnknownNsp)
	}
}

func TestAck(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true}, func(s *Server) {
		s.On("ping", func(ctx *Context, p interface{}) interface{} { return nil })
	})
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	id := int64(7)
	send(t, p, "ping", nil, protocol.EncodeOptions{ID: &id})

	f := awaitFrame(p, "rennari_ack", time.Second)
	if f == nil {
		t.Fatal("no ack")
	}
	m, _ := f.Data.(map[string]interface{})
	if got, ok := protocol.ToInt64(m["id"]); !ok || got != id {
		t.Errorf("ack id = %v, want %d", m["id"], id)
	}
}

func TestBadFrameCloses4002(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true}, nil)
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	_ = p.conn.WriteMessage(websocket.BinaryMessage, []byte{0xff, 0xff, 0xff})
	if code := awaitClose(p, 2*time.Second); code != CloseBadFrame {
		t.Fatalf("close code = %d, want %d", code, CloseBadFrame)
	}
}

func TestNewRequiresAppToken(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected New to panic without an app token")
		}
	}()
	New(Options{})
}

func TestTokenHelpers(t *testing.T) {
	if !ValidTokenFormat(testToken) || ValidTokenFormat("short") || ValidTokenFormat("CHANGE_ME") {
		t.Error("token format")
	}
	if ValidTokenFormat(testToken + " ") {
		t.Error("space must be rejected")
	}
	if !TokensMatch(testToken, testToken) {
		t.Error("equal tokens must match")
	}
	if TokensMatch(testToken, "test-only-application-token-1234567891") || TokensMatch("short", testToken) {
		t.Error("different tokens must not match")
	}
}

func TestHeaderTokenAccepted(t *testing.T) {
	srv, hs := startServer(t, Options{AppToken: testToken}, func(s *Server) {
		s.On("echo", func(ctx *Context, p interface{}) interface{} {
			ctx.SendToSelf("echo_back", p)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, tokenHeader(testToken))
	defer p.conn.Close()

	send(t, p, "echo", map[string]interface{}{"x": 1}, protocol.EncodeOptions{})
	if awaitFrame(p, "echo_back", time.Second) == nil {
		t.Fatal("no echo_back")
	}
}

func TestHeaderTokenRejected(t *testing.T) {
	srv, hs := startServer(t, Options{AppToken: testToken}, nil)
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, tokenHeader("another-application-token-1234567890ab"))
	defer p.conn.Close()

	if code := awaitClose(p, 2*time.Second); code != CloseAuthFailed {
		t.Fatalf("close code = %d, want %d", code, CloseAuthFailed)
	}
}

func TestFirstFrameAuth(t *testing.T) {
	srv, hs := startServer(t, Options{
		AppToken: testToken,
		AuthCb: func(info *AuthInfo) (interface{}, error) {
			return map[string]interface{}{"id": info.Token}, nil
		},
	}, func(s *Server) {
		s.On("who", func(ctx *Context, p interface{}) interface{} { return ctx.Identity() })
	})
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	send(t, p, "auth", map[string]interface{}{"app_token": testToken, "token": "u1"}, protocol.EncodeOptions{})
	send(t, p, "who", nil, protocol.EncodeOptions{})

	f := awaitFrame(p, "reply", time.Second)
	if f == nil {
		t.Fatal("no reply")
	}
	m, _ := f.Data.(map[string]interface{})
	if m["id"] != "u1" {
		t.Errorf("identity = %v", f.Data)
	}
}

func TestFirstFrameWrongToken(t *testing.T) {
	srv, hs := startServer(t, Options{AppToken: testToken}, nil)
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	send(t, p, "auth", map[string]interface{}{"app_token": "another-application-token-1234567890ab"}, protocol.EncodeOptions{})
	if code := awaitClose(p, 2*time.Second); code != CloseAuthFailed {
		t.Fatalf("close code = %d, want %d", code, CloseAuthFailed)
	}
}

func TestFirstFrameTimeout(t *testing.T) {
	srv, hs := startServer(t, Options{AppToken: testToken, AuthTimeout: 100 * time.Millisecond}, nil)
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	if code := awaitClose(p, 2*time.Second); code != CloseAuthFailed {
		t.Fatalf("close code = %d, want %d", code, CloseAuthFailed)
	}
}

func TestAuthCallbackRejects(t *testing.T) {
	srv, hs := startServer(t, Options{
		AppToken: testToken,
		AuthCb:   func(info *AuthInfo) (interface{}, error) { return nil, nil },
	}, nil)
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, tokenHeader(testToken))
	defer p.conn.Close()

	if code := awaitClose(p, 2*time.Second); code != CloseAuthFailed {
		t.Fatalf("close code = %d, want %d", code, CloseAuthFailed)
	}
}

func TestOriginRejected(t *testing.T) {
	srv, hs := startServer(t, Options{
		AppToken:       testToken,
		AllowedOrigins: []string{"https://ok.example"},
	}, nil)
	defer hs.Close()
	defer srv.Close()

	h := tokenHeader(testToken)
	h.Set("Origin", "https://evil.example")
	_, resp, err := websocket.DefaultDialer.Dial(wsURL(hs), h)
	if err == nil {
		t.Fatal("expected the handshake to fail")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("response = %v, want 403", resp)
	}

	h.Set("Origin", "https://ok.example")
	p := dial(t, hs, h)
	p.conn.Close()
}

func TestRecoveryReplaysMissedFrames(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true, Recovery: true}, func(s *Server) {
		s.On("shout", func(ctx *Context, p interface{}) interface{} {
			ctx.Broadcast("shouted", p)
			return nil
		})
	})
	defer hs.Close()
	defer srv.Close()

	first := dial(t, hs, nil)
	sess := awaitFrame(first, "rennari_session", time.Second)
	if sess == nil || !sess.HasOffset {
		t.Fatalf("session frame = %+v", sess)
	}
	data, _ := sess.Data.(map[string]interface{})
	sid, _ := data["id"].(string)
	offset := sess.Offset
	first.conn.Close()

	waitFor(t, "session to go offline", func() bool {
		srv.mu.RLock()
		defer srv.mu.RUnlock()
		s := srv.sessions[sid]
		return s != nil && s.offline
	})

	second := dial(t, hs, nil)
	defer second.conn.Close()
	send(t, second, "shout", map[string]interface{}{"n": 1}, protocol.EncodeOptions{})
	if awaitFrame(second, "shouted", time.Second) == nil {
		t.Fatal("second did not receive its own broadcast")
	}

	third := dial(t, hs, nil)
	defer third.conn.Close()
	send(t, third, "rennari_resume", map[string]interface{}{"session_id": sid, "offset": offset}, protocol.EncodeOptions{})

	if awaitFrame(third, "shouted", time.Second) == nil {
		t.Fatal("missed frame was not replayed")
	}
	if awaitFrame(third, "rennari_resumed", time.Second) == nil {
		t.Fatal("no rennari_resumed")
	}
}

func TestResumeUnknownSession(t *testing.T) {
	srv, hs := startServer(t, Options{Mock: true, Recovery: true}, nil)
	defer hs.Close()
	defer srv.Close()

	p := dial(t, hs, nil)
	defer p.conn.Close()

	send(t, p, "rennari_resume", map[string]interface{}{"session_id": "nope", "offset": 0}, protocol.EncodeOptions{})
	if awaitFrame(p, "rennari_resume_failed", time.Second) == nil {
		t.Fatal("no rennari_resume_failed")
	}
}
