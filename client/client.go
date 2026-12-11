package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/protocol"
)

const (
	DefaultAckTimeout   = 5 * time.Second
	DefaultRetries      = 3
	DefaultMaxBytes     = 64 * 1024
	DefaultWriteTimeout = 10 * time.Second

	// AppTokenHeader carries the raw app token during the handshake.
	AppTokenHeader = "X-Rennari-App-Token"
)

// ErrNotConnected is returned when emitting without a live connection.
var ErrNotConnected = errors.New("not connected")

type Handler func(payload interface{})

type Options struct {
	Serializer string
	MaxBytes   int
	AckTimeout time.Duration
	// Retries is the number of extra attempts after the first send. Zero means
	// the default (3); use a negative value for no retries.
	Retries int
	Dialer  *websocket.Dialer
	Header  http.Header
	// AppToken is sent as the X-Rennari-App-Token header.
	AppToken string
	// Token is the optional user token, sent as "Authorization: Bearer <token>".
	Token string
}

type Namespace struct {
	name string
	c    *Client
}

type Client struct {
	url        string
	serializer string
	maxBytes   int
	ackTimeout time.Duration
	retries    int
	dialer     *websocket.Dialer
	header     http.Header

	writeMu sync.Mutex

	mu            sync.Mutex
	conn          *websocket.Conn
	done          chan struct{}
	closeErr      error
	disconnecting bool
	handlers      map[string]map[string]Handler // nsp -> event -> handler
	namespaces    map[string]*Namespace
	nextID        int64
	pending       map[int64]chan interface{}
	sessionID     string
	lastOffset    int64
}

func New(url string, opts Options) *Client {
	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxBytes
	}
	ackTimeout := opts.AckTimeout
	if ackTimeout == 0 {
		ackTimeout = DefaultAckTimeout
	}
	retries := opts.Retries
	if retries == 0 {
		retries = DefaultRetries
	}
	if retries < 0 {
		retries = 0
	}
	dialer := opts.Dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	header := http.Header{}
	for k, v := range opts.Header {
		header[k] = append([]string(nil), v...)
	}
	if opts.AppToken != "" {
		header.Set(AppTokenHeader, opts.AppToken)
	}
	if opts.Token != "" {
		header.Set("Authorization", "Bearer "+opts.Token)
	}
	c := &Client{
		url:        url,
		serializer: opts.Serializer,
		maxBytes:   maxBytes,
		ackTimeout: ackTimeout,
		retries:    retries,
		dialer:     dialer,
		header:     header,
		handlers:   map[string]map[string]Handler{"/": {}},
		namespaces: map[string]*Namespace{},
		pending:    map[int64]chan interface{}{},
		lastOffset: -1,
	}
	c.namespaces["/"] = &Namespace{name: "/", c: c}
	return c
}

// SessionID returns the recovery session id, or "" when none was issued.
func (c *Client) SessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID
}

// LastOffset returns the highest frame offset seen, or -1.
func (c *Client) LastOffset() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastOffset
}

// Of returns a namespace handle. After Connect, it also joins the namespace.
func (c *Client) Of(name string) *Namespace {
	c.mu.Lock()
	ns, ok := c.namespaces[name]
	connected := c.conn != nil
	if !ok {
		ns = &Namespace{name: name, c: c}
		c.namespaces[name] = ns
		if _, has := c.handlers[name]; !has {
			c.handlers[name] = map[string]Handler{}
		}
	}
	c.mu.Unlock()

	if !ok && connected && name != "/" {
		_ = c.emitFrame("rennari_nsp", map[string]interface{}{"name": name}, "", nil)
	}
	return ns
}

func (c *Client) On(event string, h Handler) *Client {
	c.Of("/").On(event, h)
	return c
}

func (n *Namespace) On(event string, h Handler) *Namespace {
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	if _, ok := n.c.handlers[n.name]; !ok {
		n.c.handlers[n.name] = map[string]Handler{}
	}
	n.c.handlers[n.name][event] = h
	return n
}

// Connect dials the server. A failed login is reported through Wait: the
// server closes the socket with code 4001 after the handshake. If the client
// holds a session from an earlier connection, Connect asks the server to
// resume it.
func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	if c.conn != nil {
		c.mu.Unlock()
		return errors.New("already connected")
	}
	header := c.header.Clone()
	c.mu.Unlock()

	conn, resp, err := c.dialer.DialContext(ctx, c.url, header)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("server refused the connection (HTTP %d): %w", resp.StatusCode, err)
		}
		return err
	}
	conn.SetReadLimit(int64(c.maxBytes))

	done := make(chan struct{})

	c.mu.Lock()
	if c.conn != nil {
		c.mu.Unlock()
		_ = conn.Close()
		return errors.New("already connected")
	}
	c.conn = conn
	c.done = done
	c.closeErr = nil
	c.disconnecting = false
	sid := c.sessionID
	offset := c.lastOffset
	namespaces := make([]string, 0, len(c.namespaces))
	for name := range c.namespaces {
		if name != "/" {
			namespaces = append(namespaces, name)
		}
	}
	c.mu.Unlock()

	go c.readLoop(conn, done)

	if sid != "" {
		if err := c.emitFrame("rennari_resume", map[string]interface{}{"session_id": sid, "offset": offset}, "", nil); err != nil {
			return err
		}
	}
	for _, name := range namespaces {
		if err := c.emitFrame("rennari_nsp", map[string]interface{}{"name": name}, "", nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) readLoop(conn *websocket.Conn, done chan struct{}) {
	var readErr error
	defer func() {
		c.mu.Lock()
		if c.conn == conn {
			c.conn = nil
		}
		c.closeErr = readErr
		pending := c.pending
		c.pending = map[int64]chan interface{}{}
		c.mu.Unlock()

		// Waiting acknowledgements fail when the connection disappears.
		for _, ch := range pending {
			close(ch)
		}
		_ = conn.Close()
		close(done)
	}()

	for {
		_, bytes, err := conn.ReadMessage()
		if err != nil {
			readErr = err
			return
		}
		c.onMessage(bytes)
	}
}

func callHandler(h Handler, payload interface{}) {
	// A panicking application callback must not stop the reader.
	defer func() { _ = recover() }()
	h(payload)
}

func (c *Client) onMessage(bytes []byte) {
	frame, err := protocol.Decode(bytes, protocol.DecodeOptions{
		Serializer: c.serializer,
		MaxBytes:   c.maxBytes,
	})
	if err != nil {
		return
	}

	c.mu.Lock()
	if frame.HasOffset && frame.Offset > c.lastOffset {
		c.lastOffset = frame.Offset
	}
	c.mu.Unlock()

	switch frame.Event {
	case "rennari_session":
		if m, ok := frame.Data.(map[string]interface{}); ok {
			if sid, ok := m["id"].(string); ok {
				c.mu.Lock()
				c.sessionID = sid
				c.mu.Unlock()
			}
		}
		return
	case "rennari_nsp_ok":
		return
	case "rennari_resumed":
		if m, ok := frame.Data.(map[string]interface{}); ok {
			if sid, ok := m["session_id"].(string); ok {
				c.mu.Lock()
				c.sessionID = sid
				c.mu.Unlock()
			}
		}
		return
	case "rennari_resume_failed":
		c.mu.Lock()
		c.sessionID = ""
		c.lastOffset = -1
		c.mu.Unlock()
		return
	case "rennari_ack":
		if m, ok := frame.Data.(map[string]interface{}); ok {
			if id, ok := protocol.ToInt64(m["id"]); ok {
				c.resolveAck(id, frame.Data)
			}
		}
		return
	}

	nsp := frame.Namespace
	if nsp == "" {
		nsp = "/"
	}

	c.mu.Lock()
	h := c.handlers[nsp][frame.Event]
	c.mu.Unlock()
	if h != nil {
		callHandler(h, frame.Data)
	}
}

func (c *Client) resolveAck(id int64, payload interface{}) {
	c.mu.Lock()
	ch, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
	}
	c.mu.Unlock()
	if ok {
		ch <- payload
	}
}

func (c *Client) Emit(event string, payload interface{}) error {
	return c.emitFrame(event, payload, "", nil)
}

func (n *Namespace) Emit(event string, payload interface{}) error {
	return n.c.emitFrame(event, payload, n.name, nil)
}

func (c *Client) emitFrame(event string, payload interface{}, nsp string, id *int64) error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return ErrNotConnected
	}
	bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{
		Serializer: c.serializer,
		ID:         id,
		Namespace:  nsp,
	})
	if err != nil {
		return err
	}

	// gorilla/websocket allows only one concurrent writer.
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = conn.SetWriteDeadline(time.Now().Add(DefaultWriteTimeout))
	return conn.WriteMessage(websocket.BinaryMessage, bytes)
}

func (c *Client) EmitWithAck(event string, payload interface{}) (interface{}, error) {
	return c.emitWithAck(context.Background(), "/", event, payload)
}

func (c *Client) EmitWithAckContext(ctx context.Context, event string, payload interface{}) (interface{}, error) {
	return c.emitWithAck(ctx, "/", event, payload)
}

func (n *Namespace) EmitWithAck(event string, payload interface{}) (interface{}, error) {
	return n.c.emitWithAck(context.Background(), n.name, event, payload)
}

func (n *Namespace) EmitWithAckContext(ctx context.Context, event string, payload interface{}) (interface{}, error) {
	return n.c.emitWithAck(ctx, n.name, event, payload)
}

// emitWithAck sends the event and waits for the acknowledgement. Every retry
// reuses the same protocol id, so the server can recognise duplicates.
func (c *Client) emitWithAck(ctx context.Context, nsp, event string, payload interface{}) (interface{}, error) {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	ch := make(chan interface{}, 1)
	c.pending[id] = ch
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()

	for attempt := 0; ; attempt++ {
		if err := c.emitFrame(event, payload, nsp, &id); err != nil {
			return nil, err
		}

		timer := time.NewTimer(c.ackTimeout)
		select {
		case value, ok := <-ch:
			timer.Stop()
			if !ok {
				return nil, errors.New("connection closed before ack")
			}
			return value, nil
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
			if attempt >= c.retries {
				return nil, fmt.Errorf("ack timeout for %q", event)
			}
		}
	}
}

// Disconnect closes the connection normally and waits for the reader to stop.
func (c *Client) Disconnect() error {
	c.mu.Lock()
	conn := c.conn
	done := c.done
	c.disconnecting = true
	c.mu.Unlock()
	if conn == nil {
		return nil
	}

	_ = conn.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "client_disconnect"),
		time.Now().Add(time.Second))
	err := conn.Close()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
	return err
}

// Wait blocks until the current connection ends. It returns nil after a normal
// close or Disconnect, and the close error otherwise, for example a
// *websocket.CloseError with code 4001 when the server rejected the login.
func (c *Client) Wait() error {
	c.mu.Lock()
	done := c.done
	c.mu.Unlock()
	if done == nil {
		return nil
	}
	<-done

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.disconnecting || websocket.IsCloseError(c.closeErr, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
		return nil
	}
	return c.closeErr
}
