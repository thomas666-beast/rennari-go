package server

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/protocol"
)

const (
	DEFAULT_MAX_BYTES       = 64 * 1024
	DEFAULT_RECOVERY_WINDOW = 120 * time.Second
	DEFAULT_WRITE_TIMEOUT   = 10 * time.Second
	DEFAULT_OUTBOX_SIZE     = 256
)

type Handler func(ctx *Context, payload interface{}) interface{}

type Options struct {
	AuthCb         func(r *http.Request) (interface{}, error)
	Serializer     string
	MaxBytes       int
	Recovery       bool
	RecoveryWindow time.Duration
	Mock           bool
	ForceMock      bool
	Logger         *log.Logger
	CheckOrigin    func(r *http.Request) bool
}

type Server struct {
	authCb         func(r *http.Request) (interface{}, error)
	serializer     string
	maxBytes       int
	recovery       bool
	recoveryWindow time.Duration
	mock           bool
	forceMock      bool
	logger         *log.Logger

	mu          sync.RWMutex
	namespaces  map[string]*Namespace
	connections map[int64]*connection
	sessions    map[string]*session
	nextID      int64
	timers      map[*time.Timer]struct{}

	onConnect    func(ctx *Context, identity interface{})
	onDisconnect func(ctx *Context, identity interface{})
	onError      func(ctx *Context, kind string, detail string)

	upgrader websocket.Upgrader
}

type connection struct {
	id         int64
	ws         *websocket.Conn
	identity   interface{}
	sessionID  string
	namespaces map[string]bool
	offset     int64
	offline    bool
	outbox     chan []byte
	closed     chan struct{}
	closeOnce  sync.Once
}

type session struct {
	identity   interface{}
	namespaces map[string]bool
	rooms      map[string][]string
	offset     int64
	buffered   []bufferedFrame
	connID     int64
	offline    bool
	gen        int64
}

type bufferedFrame struct {
	offset int64
	bytes  []byte
}

func New(opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}
	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = DEFAULT_MAX_BYTES
	}
	window := opts.RecoveryWindow
	if window == 0 {
		window = DEFAULT_RECOVERY_WINDOW
	}
	checkOrigin := opts.CheckOrigin
	if checkOrigin == nil {
		checkOrigin = func(r *http.Request) bool { return true }
	}
	s := &Server{
		authCb:         opts.AuthCb,
		serializer:     opts.Serializer,
		maxBytes:       maxBytes,
		recovery:       opts.Recovery,
		recoveryWindow: window,
		mock:           opts.Mock,
		forceMock:      opts.ForceMock,
		logger:         logger,
		namespaces:     make(map[string]*Namespace),
		connections:    make(map[int64]*connection),
		sessions:       make(map[string]*session),
		timers:         make(map[*time.Timer]struct{}),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			CheckOrigin:     checkOrigin,
		},
	}
	s.namespaces["/"] = newNamespace("/")
	return s
}

func (s *Server) On(event string, h Handler) *Server {
	s.namespace("/").On(event, h)
	return s
}

func (s *Server) Namespace(name string) *Namespace {
	return s.namespace(name)
}

func (s *Server) OnConnect(h func(ctx *Context, identity interface{})) *Server {
	s.onConnect = h
	return s
}

func (s *Server) OnDisconnect(h func(ctx *Context, identity interface{})) *Server {
	s.onDisconnect = h
	return s
}

func (s *Server) OnError(h func(ctx *Context, kind, detail string)) *Server {
	s.onError = h
	return s
}

func (s *Server) Close() {
	s.mu.Lock()
	for t := range s.timers {
		t.Stop()
	}
	s.timers = make(map[*time.Timer]struct{})
	conns := make([]*connection, 0, len(s.connections))
	for _, c := range s.connections {
		conns = append(conns, c)
	}
	s.connections = make(map[int64]*connection)
	s.sessions = make(map[string]*session)
	s.mu.Unlock()

	for _, c := range conns {
		c.closeOnce.Do(func() { close(c.closed) })
		c.ws.Close()
	}
}

func (s *Server) namespace(name string) *Namespace {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.namespaces[name]
	if !ok {
		n = newNamespace(name)
		s.namespaces[name] = n
	}
	return n
}

func (s *Server) mockEnabled() bool {
	if !s.mock {
		return false
	}
	return true
}

func (s *Server) logf(format string, args ...interface{}) {
	s.logger.Printf(format, args...)
}

func (s *Server) fireConnect(ctx *Context, identity interface{}) {
	if s.onConnect == nil {
		return
	}
	defer func() { recover() }()
	s.onConnect(ctx, identity)
}

func (s *Server) fireDisconnect(ctx *Context, identity interface{}) {
	if s.onDisconnect == nil {
		return
	}
	defer func() { recover() }()
	s.onDisconnect(ctx, identity)
}

func (s *Server) fireError(ctx *Context, kind, detail string) {
	if s.onError == nil {
		return
	}
	defer func() { recover() }()
	s.onError(ctx, kind, detail)
}

func newSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func (s *Server) Serve(w http.ResponseWriter, r *http.Request) {
	var identity interface{}

	if s.mockEnabled() {
		identity = map[string]interface{}{"id": "mock", "mock": true}
	} else {
		if s.authCb == nil {
			http.Error(w, "server misconfigured", http.StatusInternalServerError)
			return
		}
		id, err := s.authCb(r)
		if err != nil {
			s.logf("auth failed: %v", err)
			http.Error(w, "auth error", http.StatusInternalServerError)
			return
		}
		if id == nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		identity = id
	}

	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.logf("upgrade failed: %v", err)
		return
	}

	s.onConnection(ws, identity)
}

func (s *Server) onConnection(ws *websocket.Conn, identity interface{}) {
	id := s.allocateID()
	sessionID := newSessionID()

	conn := &connection{
		id:         id,
		ws:         ws,
		identity:   identity,
		sessionID:  sessionID,
		namespaces: map[string]bool{"/": true},
		outbox:     make(chan []byte, DEFAULT_OUTBOX_SIZE),
		closed:     make(chan struct{}),
	}

	s.mu.Lock()
	s.connections[id] = conn
	if s.recovery {
		s.sessions[sessionID] = &session{
			identity:   identity,
			namespaces: map[string]bool{"/": true},
			rooms:      map[string][]string{},
			offline:    false,
			connID:     id,
		}
	}
	s.mu.Unlock()

	s.namespace("/").attach(id)

	go s.writeLoop(conn)
	go s.readLoop(conn)

	if s.recovery {
		s.sendToConnection(id, "rennari_session", map[string]interface{}{"id": sessionID}, "/")
	}

	s.logf("connection opened (%v)", identity)
	ctx := &Context{srv: s, connID: id, Namespace: "/"}
	s.fireConnect(ctx, identity)
}

func (s *Server) allocateID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	return s.nextID
}

func (s *Server) writeLoop(conn *connection) {
	for {
		select {
		case <-conn.closed:
			return
		case bytes, ok := <-conn.outbox:
			if !ok {
				return
			}
			conn.ws.SetWriteDeadline(time.Now().Add(DEFAULT_WRITE_TIMEOUT))
			if err := conn.ws.WriteMessage(websocket.BinaryMessage, bytes); err != nil {
				s.logf("write failed: %v", err)
				return
			}
		}
	}
}

func (s *Server) readLoop(conn *connection) {
	defer s.onClose(conn)
	for {
		_, bytes, err := conn.ws.ReadMessage()
		if err != nil {
			return
		}
		s.onMessage(conn, bytes)
	}
}

func (s *Server) onMessage(conn *connection, bytes []byte) {
	frame, err := protocol.Decode(bytes, protocol.DecodeOptions{
		Serializer: s.serializer,
		MaxBytes:   s.maxBytes,
	})
	if err != nil {
		s.fireError(&Context{srv: s, connID: conn.id, Namespace: "/"}, "bad_frame", "")
		s.closeWithCode(conn, 4002, "bad frame")
		return
	}

	switch frame.Event {
	case "rennari_resume":
		s.handleResume(conn, frame.Data)
		return
	case "rennari_nsp":
		s.handleNamespaceJoin(conn, frame.Data)
		return
	}

	nspName := frame.Namespace
	if nspName == "" {
		nspName = "/"
	}

	s.mu.RLock()
	_, joined := conn.namespaces[nspName]
	s.mu.RUnlock()
	if !joined {
		s.fireError(&Context{srv: s, connID: conn.id, Namespace: nspName}, "unknown_namespace", nspName)
		s.closeWithCode(conn, 4005, "unknown namespace")
		return
	}

	nsp := s.namespace(nspName)
	h, ok := nsp.handlerFor(frame.Event)
	if !ok {
		s.fireError(&Context{srv: s, connID: conn.id, Namespace: nspName}, "unknown_event", frame.Event)
		if s.mockEnabled() {
			return
		}
		s.closeWithCode(conn, 4003, "unknown event")
		return
	}

	ctx := &Context{srv: s, connID: conn.id, Namespace: nspName}
	reply := func() (out interface{}) {
		defer func() {
			if r := recover(); r != nil {
				s.logf("handler %q panicked: %v", frame.Event, r)
				s.fireError(ctx, "handler_error", frame.Event)
				s.closeWithCode(conn, 4004, "handler error")
				out = nil
			}
		}()
		return h(ctx, frame.Data)
	}()

	if reply != nil {
		s.sendToConnection(conn.id, "reply", reply, nspName)
	}
	if frame.HasID {
		s.sendToConnection(conn.id, "rennari_ack", map[string]interface{}{"id": frame.ID}, "")
	}
}

func (s *Server) handleNamespaceJoin(conn *connection, data interface{}) {
	name := "/"
	if m, ok := data.(map[string]interface{}); ok {
		if v, ok := m["name"].(string); ok {
			name = v
		}
	}

	s.mu.RLock()
	_, exists := s.namespaces[name]
	s.mu.RUnlock()
	if !exists {
		s.fireError(&Context{srv: s, connID: conn.id, Namespace: name}, "unknown_namespace", name)
		s.closeWithCode(conn, 4005, "unknown namespace")
		return
	}

	s.mu.Lock()
	conn.namespaces[name] = true
	s.mu.Unlock()

	s.namespace(name).attach(conn.id)
	s.sendToConnection(conn.id, "rennari_nsp_ok", map[string]interface{}{"name": name}, "")
}

func (s *Server) handleResume(conn *connection, data interface{}) {
	if !s.recovery {
		s.closeWithCode(conn, 4006, "recovery disabled")
		return
	}

	var sid string
	var offset int64 = -1
	if m, ok := data.(map[string]interface{}); ok {
		if v, ok := m["session_id"].(string); ok {
			sid = v
		}
		if v, ok := m["offset"].(int64); ok {
			offset = v
		}
	}

	s.mu.Lock()
	sess, ok := s.sessions[sid]
	if !ok || !sess.offline {
		s.mu.Unlock()
		s.sendToConnection(conn.id, "rennari_resume_failed", map[string]interface{}{"reason": "unknown_session"}, "")
		return
	}

	oldSessID := conn.sessionID
	delete(s.sessions, oldSessID)
	if sess.connID != 0 && sess.connID != conn.id {
		delete(s.connections, sess.connID)
	}

	conn.sessionID = sid
	conn.offset = sess.offset
	for name := range sess.namespaces {
		conn.namespaces[name] = true
		s.namespaces[name].attach(conn.id)
	}
	for nspName, rooms := range sess.rooms {
		nsp := s.namespaces[nspName]
		for _, room := range rooms {
			nsp.join(conn.id, room)
		}
	}
	buffered := sess.buffered
	sess.buffered = nil
	sess.connID = conn.id
	sess.offline = false
	sess.gen++
	s.mu.Unlock()

	for _, entry := range buffered {
		if entry.offset > offset {
			select {
			case conn.outbox <- entry.bytes:
			case <-conn.closed:
				return
			}
		}
	}

	s.sendToConnection(conn.id, "rennari_resumed", map[string]interface{}{
		"offset":     sess.offset,
		"session_id": sid,
	}, "")
}

func (s *Server) onClose(conn *connection) {
	conn.closeOnce.Do(func() { close(conn.closed) })

	s.logf("connection closed (%v)", conn.identity)

	ctx := &Context{srv: s, connID: conn.id, Namespace: "/"}

	s.mu.Lock()
	roomsByNsp := map[string][]string{}
	for name := range conn.namespaces {
		nsp, ok := s.namespaces[name]
		if !ok {
			continue
		}
		if r := nsp.roomsOf(conn.id); len(r) > 0 {
			roomsByNsp[name] = r
		}
	}
	for name := range conn.namespaces {
		if nsp, ok := s.namespaces[name]; ok {
			nsp.detach(conn.id)
		}
	}

	sess, hasSess := s.sessions[conn.sessionID]
	if s.recovery && hasSess {
		sess.namespaces = map[string]bool{}
		for name := range conn.namespaces {
			sess.namespaces[name] = true
		}
		sess.rooms = roomsByNsp
		sess.connID = conn.id
		sess.offline = true
		sess.gen++
		gen := sess.gen

		timer := time.AfterFunc(s.recoveryWindow, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			cur, ok := s.sessions[conn.sessionID]
			if !ok || !cur.offline || cur.gen != gen {
				return
			}
			delete(s.connections, cur.connID)
			delete(s.sessions, conn.sessionID)
		})
		s.timers[timer] = struct{}{}
	} else {
		delete(s.connections, conn.id)
	}
	s.mu.Unlock()

	s.fireDisconnect(ctx, conn.identity)
}

func (s *Server) closeWithCode(conn *connection, code int, reason string) {
	msg := websocket.FormatCloseMessage(code, reason)
	conn.ws.WriteControl(websocket.CloseMessage, msg, time.Now().Add(DEFAULT_WRITE_TIMEOUT))
	conn.ws.Close()
}

func (s *Server) sendToConnection(id int64, event string, payload interface{}, nsp string) bool {
	s.mu.Lock()
	conn, ok := s.connections[id]
	if !ok {
		s.mu.Unlock()
		return false
	}

	if !conn.offline {
		var offset *int64
		if s.recovery {
			conn.offset++
			off := conn.offset
			offset = &off
			if sess, ok := s.sessions[conn.sessionID]; ok {
				sess.offset = off
			}
		}
		bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{
			Serializer: s.serializer,
			Offset:     offset,
			Namespace:  nsp,
		})
		s.mu.Unlock()
		if err != nil {
			s.logf("encode failed: %v", err)
			return false
		}
		select {
		case conn.outbox <- bytes:
			return true
		case <-conn.closed:
			return false
		}
	}

	if !s.recovery {
		s.mu.Unlock()
		return false
	}
	sess, ok := s.sessions[conn.sessionID]
	if !ok {
		s.mu.Unlock()
		return false
	}
	sess.offset++
	off := sess.offset
	bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{
		Serializer: s.serializer,
		Offset:     &off,
		Namespace:  nsp,
	})
	if err != nil {
		s.mu.Unlock()
		s.logf("encode failed: %v", err)
		return false
	}
	sess.buffered = append(sess.buffered, bufferedFrame{offset: off, bytes: bytes})
	s.mu.Unlock()
	return true
}

var errUnused = errors.New("unused")
