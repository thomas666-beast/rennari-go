package server

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/protocol"
)

const (
	DefaultMaxBytes            = 64 * 1024
	DefaultRecoveryWindow      = 120 * time.Second
	DefaultRecoveryBufferLimit = 1000
	DefaultAuthTimeout         = 5 * time.Second
	DefaultWriteTimeout        = 10 * time.Second
	DefaultPingInterval        = 30 * time.Second
	DefaultOutboxSize          = 256

	// AppTokenHeader carries the raw app token during the handshake.
	AppTokenHeader = "X-Rennari-App-Token"
)

// Close codes.
const (
	CloseGoingAway    = 1001
	CloseSlowConsumer = 1013
	CloseAuthFailed   = 4001
	CloseBadFrame     = 4002
	CloseUnknownEvent = 4003
	CloseHandlerError = 4004
	CloseUnknownNsp   = 4005
	CloseRecoveryOff  = 4006
)

var tokenRe = regexp.MustCompile(`^[A-Za-z0-9._~-]{32,256}$`)

// ValidTokenFormat reports whether token is 32-256 characters from
// A-Za-z0-9._~- and not the CHANGE_ME placeholder.
func ValidTokenFormat(token string) bool {
	return tokenRe.MatchString(token) && token != "CHANGE_ME"
}

// TokensMatch compares two app tokens in constant time.
func TokensMatch(given, expected string) bool {
	if !ValidTokenFormat(given) || !ValidTokenFormat(expected) {
		return false
	}
	a := sha256.Sum256([]byte(given))
	b := sha256.Sum256([]byte(expected))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

type Handler func(ctx *Context, payload interface{}) interface{}

// AuthInfo is passed to the optional user-level auth callback after the app
// token was accepted.
type AuthInfo struct {
	// Request is the HTTP upgrade request (path, query, headers).
	Request *http.Request
	// Token is the user's bearer token: "Authorization: Bearer <token>" or the
	// "token" field of the first auth frame.
	Token string
	// Auth holds the other fields of the first auth frame (empty for header
	// logins). app_token is removed.
	Auth map[string]interface{}
}

type Options struct {
	// AppToken is required unless Mock is set.
	AppToken string
	// AllowedOrigins restricts browser origins. Empty means not checked.
	AllowedOrigins []string
	// AuthTimeout is how long a client may take to send its first auth frame.
	AuthTimeout time.Duration
	// AuthCb is the optional user-level check. A nil identity or an error
	// rejects the connection. Without it every connection gets an empty identity.
	AuthCb              func(info *AuthInfo) (interface{}, error)
	Serializer          string
	MaxBytes            int
	Recovery            bool
	RecoveryWindow      time.Duration
	RecoveryBufferLimit int
	PingInterval        time.Duration
	// Mock skips authentication. For local development only.
	Mock   bool
	Logger *log.Logger
}

type Server struct {
	appToken            string
	allowedOrigins      []string
	authTimeout         time.Duration
	authCb              func(info *AuthInfo) (interface{}, error)
	serializer          string
	maxBytes            int
	recovery            bool
	recoveryWindow      time.Duration
	recoveryBufferLimit int
	pingInterval        time.Duration
	mock                bool
	logger              *log.Logger

	mu          sync.RWMutex
	namespaces  map[string]*Namespace
	connections map[int64]*connection
	sessions    map[string]*session
	nextID      int64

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
	identity interface{}
	offset   int64
	buffered []bufferedFrame
	connID   int64
	offline  bool
	gen      int64
	timer    *time.Timer
}

type bufferedFrame struct {
	offset int64
	bytes  []byte
}

// New creates a server. It panics when AppToken is missing or malformed and
// Mock is not set, so a misconfigured server never starts.
func New(opts Options) *Server {
	if !opts.Mock && !ValidTokenFormat(opts.AppToken) {
		panic("rennari: Options.AppToken is required: 32-256 characters from A-Za-z0-9._~- (or set Options.Mock for development)")
	}
	if opts.Serializer != "" && opts.Serializer != "msgpack" && opts.Serializer != "json" {
		panic(fmt.Sprintf("rennari: unsupported serializer %q", opts.Serializer))
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}
	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxBytes
	}
	window := opts.RecoveryWindow
	if window == 0 {
		window = DefaultRecoveryWindow
	}
	bufferLimit := opts.RecoveryBufferLimit
	if bufferLimit == 0 {
		bufferLimit = DefaultRecoveryBufferLimit
	}
	authTimeout := opts.AuthTimeout
	if authTimeout == 0 {
		authTimeout = DefaultAuthTimeout
	}
	ping := opts.PingInterval
	if ping == 0 {
		ping = DefaultPingInterval
	}
	if len(opts.AllowedOrigins) == 0 && !opts.Mock {
		logger.Printf("rennari: warning: AllowedOrigins is not set: the browser Origin header is not checked")
	}
	s := &Server{
		appToken:            opts.AppToken,
		allowedOrigins:      append([]string(nil), opts.AllowedOrigins...),
		authTimeout:         authTimeout,
		authCb:              opts.AuthCb,
		serializer:          opts.Serializer,
		maxBytes:            maxBytes,
		recovery:            opts.Recovery,
		recoveryWindow:      window,
		recoveryBufferLimit: bufferLimit,
		pingInterval:        ping,
		mock:                opts.Mock,
		logger:              logger,
		namespaces:          make(map[string]*Namespace),
		connections:         make(map[int64]*connection),
		sessions:            make(map[string]*session),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			// Origins are checked in Serve against AllowedOrigins.
			CheckOrigin: func(r *http.Request) bool { return true },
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

// Close closes every connection with code 1001 and discards all sessions.
func (s *Server) Close() {
	s.mu.Lock()
	for _, sess := range s.sessions {
		if sess.timer != nil {
			sess.timer.Stop()
		}
	}
	conns := make([]*connection, 0, len(s.connections))
	for _, c := range s.connections {
		conns = append(conns, c)
	}
	s.connections = make(map[int64]*connection)
	s.sessions = make(map[string]*session)
	s.mu.Unlock()

	for _, c := range conns {
		s.closeConn(c, CloseGoingAway)
	}
}

func (s *Server) namespace(name string) *Namespace {
	s.mu.RLock()
	n, ok := s.namespaces[name]
	s.mu.RUnlock()
	if ok {
		return n
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok = s.namespaces[name]
	if !ok {
		n = newNamespace(name)
		s.namespaces[name] = n
	}
	return n
}

func (s *Server) context(connID int64) *Context {
	return &Context{srv: s, connID: connID, Namespace: "/"}
}

func (s *Server) fireConnect(ctx *Context, identity interface{}) {
	if s.onConnect == nil {
		return
	}
	defer func() { _ = recover() }()
	s.onConnect(ctx, identity)
}

func (s *Server) fireDisconnect(ctx *Context, identity interface{}) {
	if s.onDisconnect == nil {
		return
	}
	defer func() { _ = recover() }()
	s.onDisconnect(ctx, identity)
}

func (s *Server) fireError(ctx *Context, kind, detail string) {
	if s.onError == nil {
		return
	}
	defer func() { _ = recover() }()
	s.onError(ctx, kind, detail)
}

func newSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func (s *Server) originAllowed(origin string) bool {
	for _, allowed := range s.allowedOrigins {
		if allowed == origin {
			return true
		}
	}
	return false
}

func parseBearer(header string) string {
	fields := strings.Fields(header)
	if len(fields) == 2 && strings.EqualFold(fields[0], "bearer") {
		return fields[1]
	}
	return ""
}

// Serve is the http.HandlerFunc that upgrades a request to a Rennari socket.
func (s *Server) Serve(w http.ResponseWriter, r *http.Request) {
	if len(s.allowedOrigins) > 0 {
		if origin := r.Header.Get("Origin"); origin != "" && !s.originAllowed(origin) {
			http.Error(w, "origin not allowed", http.StatusForbidden)
			return
		}
	}

	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	ws.SetReadLimit(int64(s.maxBytes))

	identity, ok := s.authenticate(ws, r)
	if !ok {
		rejectSocket(ws, CloseAuthFailed)
		return
	}

	s.accept(ws, identity)
}

func rejectSocket(ws *websocket.Conn, code int) {
	_ = ws.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
	time.AfterFunc(time.Second, func() { _ = ws.Close() })
}

// authenticate runs the two login layers: the app token (header or first
// auth frame), then the optional user callback.
func (s *Server) authenticate(ws *websocket.Conn, r *http.Request) (interface{}, bool) {
	if s.mock {
		return map[string]interface{}{"id": "mock", "mock": true}, true
	}

	info := &AuthInfo{Request: r, Auth: map[string]interface{}{}}

	if values := r.Header.Values(AppTokenHeader); len(values) > 0 {
		if !TokensMatch(values[0], s.appToken) {
			return nil, false
		}
		info.Token = parseBearer(r.Header.Get("Authorization"))
	} else {
		_ = ws.SetReadDeadline(time.Now().Add(s.authTimeout))
		_, data, err := ws.ReadMessage()
		if err != nil {
			return nil, false
		}
		_ = ws.SetReadDeadline(time.Time{})

		frame, err := protocol.Decode(data, protocol.DecodeOptions{
			Serializer: s.serializer,
			MaxBytes:   s.maxBytes,
		})
		if err != nil || frame.Event != "auth" {
			return nil, false
		}
		fields, ok := frame.Data.(map[string]interface{})
		if !ok {
			return nil, false
		}
		given, _ := fields["app_token"].(string)
		if !TokensMatch(given, s.appToken) {
			return nil, false
		}
		delete(fields, "app_token")
		if token, ok := fields["token"].(string); ok {
			info.Token = token
		}
		info.Auth = fields
	}

	identity := s.callAuth(info)
	if identity == nil {
		return nil, false
	}
	return identity, true
}

func (s *Server) callAuth(info *AuthInfo) (identity interface{}) {
	if s.authCb == nil {
		return map[string]interface{}{}
	}
	defer func() {
		if recover() != nil {
			identity = nil
		}
	}()
	result, err := s.authCb(info)
	if err != nil {
		return nil
	}
	return result
}

func (s *Server) accept(ws *websocket.Conn, identity interface{}) {
	size := DefaultOutboxSize
	if s.recovery {
		size += s.recoveryBufferLimit
	}
	conn := &connection{
		ws:         ws,
		identity:   identity,
		namespaces: map[string]bool{"/": true},
		outbox:     make(chan []byte, size),
		closed:     make(chan struct{}),
	}

	s.mu.Lock()
	s.nextID++
	conn.id = s.nextID
	conn.sessionID = newSessionID()
	s.connections[conn.id] = conn
	s.namespaces["/"].attach(conn.id)
	if s.recovery {
		s.sessions[conn.sessionID] = &session{identity: identity, connID: conn.id}
	}
	s.mu.Unlock()

	go s.writeLoop(conn)

	if s.recovery {
		s.sendToConnection(conn.id, "rennari_session", map[string]interface{}{"id": conn.sessionID}, "")
	}

	s.fireConnect(s.context(conn.id), identity)
	s.readLoop(conn)
}

func (s *Server) writeLoop(conn *connection) {
	ticker := time.NewTicker(s.pingInterval)
	defer ticker.Stop()
	for {
		select {
		case bytes := <-conn.outbox:
			_ = conn.ws.SetWriteDeadline(time.Now().Add(DefaultWriteTimeout))
			if err := conn.ws.WriteMessage(websocket.BinaryMessage, bytes); err != nil {
				_ = conn.ws.Close()
				return
			}
		case <-ticker.C:
			_ = conn.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(DefaultWriteTimeout))
		case <-conn.closed:
			return
		}
	}
}

func (s *Server) readLoop(conn *connection) {
	pongWait := s.pingInterval * 5 / 2
	_ = conn.ws.SetReadDeadline(time.Now().Add(pongWait))
	conn.ws.SetPongHandler(func(string) error {
		return conn.ws.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, data, err := conn.ws.ReadMessage()
		if err != nil {
			break
		}
		_ = conn.ws.SetReadDeadline(time.Now().Add(pongWait))
		if !s.onMessage(conn, data) {
			break
		}
	}

	conn.closeOnce.Do(func() { close(conn.closed) })
	_ = conn.ws.Close()

	s.onClose(conn)
	s.fireDisconnect(s.context(conn.id), conn.identity)
}

func (s *Server) closeConn(conn *connection, code int) {
	conn.closeOnce.Do(func() {
		_ = conn.ws.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
		close(conn.closed)
		time.AfterFunc(time.Second, func() { _ = conn.ws.Close() })
	})
}

func (s *Server) closeByID(connID int64, code int) {
	s.mu.RLock()
	conn := s.connections[connID]
	s.mu.RUnlock()
	if conn != nil {
		s.closeConn(conn, code)
	}
}

func (s *Server) identityOf(connID int64) interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if conn := s.connections[connID]; conn != nil {
		return conn.identity
	}
	return nil
}

func (s *Server) closeWith(conn *connection, code int, kind, detail string) bool {
	s.fireError(s.context(conn.id), kind, detail)
	s.closeConn(conn, code)
	return false
}

func (s *Server) runHandler(h Handler, ctx *Context, payload interface{}) (reply interface{}, detail string, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			reply = nil
			detail = fmt.Sprint(r)
			panicked = true
		}
	}()
	return h(ctx, payload), "", false
}

func (s *Server) onMessage(conn *connection, data []byte) bool {
	frame, err := protocol.Decode(data, protocol.DecodeOptions{
		Serializer: s.serializer,
		MaxBytes:   s.maxBytes,
	})
	if err != nil {
		return s.closeWith(conn, CloseBadFrame, "bad_frame", err.Error())
	}

	switch frame.Event {
	case "rennari_resume":
		return s.handleResume(conn, frame.Data)
	case "rennari_nsp":
		return s.handleNamespaceJoin(conn, frame.Data)
	}

	nspName := frame.Namespace
	if nspName == "" {
		nspName = "/"
	}

	s.mu.RLock()
	joined := conn.namespaces[nspName]
	ns := s.namespaces[nspName]
	s.mu.RUnlock()

	if !joined || ns == nil {
		return s.closeWith(conn, CloseUnknownNsp, "unknown_namespace", nspName)
	}

	h, ok := ns.handlerFor(frame.Event)
	if !ok {
		if s.mock {
			return true
		}
		return s.closeWith(conn, CloseUnknownEvent, "unknown_event", frame.Event)
	}

	ctx := &Context{srv: s, connID: conn.id, Namespace: nspName}
	reply, detail, panicked := s.runHandler(h, ctx, frame.Data)
	if panicked {
		return s.closeWith(conn, CloseHandlerError, "handler_error", detail)
	}

	if reply != nil {
		s.sendToConnection(conn.id, "reply", reply, nspName)
	}
	if frame.HasID {
		s.sendToConnection(conn.id, "rennari_ack", map[string]interface{}{"id": frame.ID}, "")
	}
	return true
}

func (s *Server) handleNamespaceJoin(conn *connection, data interface{}) bool {
	name := "/"
	if m, ok := data.(map[string]interface{}); ok {
		if n, ok := m["name"].(string); ok {
			name = n
		}
	}

	s.mu.Lock()
	ns := s.namespaces[name]
	if ns == nil {
		s.mu.Unlock()
		return s.closeWith(conn, CloseUnknownNsp, "unknown_namespace", name)
	}
	conn.namespaces[name] = true
	ns.attach(conn.id)
	s.mu.Unlock()

	s.sendToConnection(conn.id, "rennari_nsp_ok", map[string]interface{}{"name": name}, "")
	return true
}

func (s *Server) handleResume(conn *connection, data interface{}) bool {
	s.mu.Lock()
	if !s.recovery {
		s.mu.Unlock()
		return s.closeWith(conn, CloseRecoveryOff, "recovery_disabled", "")
	}

	m, _ := data.(map[string]interface{})
	sid, _ := m["session_id"].(string)
	offset := int64(-1)
	if v, ok := m["offset"]; ok {
		if n, ok := protocol.ToInt64(v); ok {
			offset = n
		}
	}

	sess := s.sessions[sid]
	var old *connection
	if sess != nil && sess.offline && reflect.DeepEqual(sess.identity, conn.identity) {
		old = s.connections[sess.connID]
	}
	if old == nil || old == conn {
		s.enqueueRawLocked(conn, "rennari_resume_failed", map[string]interface{}{"reason": "unknown_session"})
		s.mu.Unlock()
		return true
	}

	// This connection's own fresh session is replaced by the resumed one.
	if conn.sessionID != sid {
		delete(s.sessions, conn.sessionID)
	}
	for name := range old.namespaces {
		if ns := s.namespaces[name]; ns != nil {
			ns.rebind(old.id, conn.id)
		}
		conn.namespaces[name] = true
	}
	delete(s.connections, old.id)

	if sess.timer != nil {
		sess.timer.Stop()
		sess.timer = nil
	}
	conn.sessionID = sid
	conn.offset = sess.offset
	buffered := sess.buffered
	sess.buffered = nil
	sess.connID = conn.id
	sess.offline = false
	sess.gen++

	for _, b := range buffered {
		if b.offset > offset {
			s.enqueueLocked(conn, b.bytes)
		}
	}
	s.enqueueRawLocked(conn, "rennari_resumed", map[string]interface{}{
		"offset":     sess.offset,
		"session_id": sid,
	})
	s.mu.Unlock()
	return true
}

func (s *Server) onClose(conn *connection) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if current, ok := s.connections[conn.id]; !ok || current != conn {
		return
	}

	sess := s.sessions[conn.sessionID]
	if s.recovery && sess != nil && sess.connID == conn.id {
		// Keep memberships while offline so broadcasts can be buffered.
		conn.offline = true
		sess.offline = true
		sess.gen++
		gen := sess.gen
		sid := conn.sessionID
		sess.timer = time.AfterFunc(s.recoveryWindow, func() { s.expireSession(sid, gen) })
		return
	}

	s.removeConnLocked(conn)
}

func (s *Server) expireSession(sid string, gen int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[sid]
	if sess == nil || !sess.offline || sess.gen != gen {
		return
	}
	s.dropSessionLocked(sid)
}

func (s *Server) dropSessionLocked(sid string) {
	sess := s.sessions[sid]
	if sess == nil {
		return
	}
	if sess.timer != nil {
		sess.timer.Stop()
	}
	delete(s.sessions, sid)
	if conn := s.connections[sess.connID]; conn != nil {
		s.removeConnLocked(conn)
	}
}

func (s *Server) removeConnLocked(conn *connection) {
	for name := range conn.namespaces {
		if ns := s.namespaces[name]; ns != nil {
			ns.detach(conn.id)
		}
	}
	delete(s.connections, conn.id)
}

// enqueueLocked queues bytes without blocking. A full outbox means a slow
// consumer, which is closed.
func (s *Server) enqueueLocked(conn *connection, bytes []byte) bool {
	select {
	case conn.outbox <- bytes:
		return true
	case <-conn.closed:
		return false
	default:
		go s.closeConn(conn, CloseSlowConsumer)
		return false
	}
}

func (s *Server) enqueueRawLocked(conn *connection, event string, payload interface{}) bool {
	bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{Serializer: s.serializer})
	if err != nil {
		return false
	}
	return s.enqueueLocked(conn, bytes)
}

func (s *Server) bufferLocked(conn *connection, event string, payload interface{}, nsp string) bool {
	if !s.recovery {
		return false
	}
	sess := s.sessions[conn.sessionID]
	if sess == nil {
		return false
	}
	if len(sess.buffered) >= s.recoveryBufferLimit {
		s.dropSessionLocked(conn.sessionID)
		return false
	}
	sess.offset++
	offset := sess.offset
	bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{
		Serializer: s.serializer,
		Offset:     &offset,
		Namespace:  nsp,
	})
	if err != nil {
		return false
	}
	sess.buffered = append(sess.buffered, bufferedFrame{offset: offset, bytes: bytes})
	return true
}

func (s *Server) sendToConnection(connID int64, event string, payload interface{}, nsp string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, ok := s.connections[connID]
	if !ok {
		return false
	}
	if conn.offline {
		return s.bufferLocked(conn, event, payload, nsp)
	}

	var offset *int64
	if s.recovery {
		conn.offset++
		o := conn.offset
		offset = &o
		if sess := s.sessions[conn.sessionID]; sess != nil {
			sess.offset = o
		}
	}

	bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{
		Serializer: s.serializer,
		Offset:     offset,
		Namespace:  nsp,
	})
	if err != nil {
		return false
	}
	return s.enqueueLocked(conn, bytes)
}
