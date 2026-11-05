package client

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/thomas666-beast/rennari-go/protocol"
)

const (
	DEFAULT_ACK_TIMEOUT = 5 * time.Second
	DEFAULT_RETRIES     = 3
	DEFAULT_MAX_BYTES   = 64 * 1024
)

type Handler func(payload interface{})

type Options struct {
	Serializer  string
	MaxBytes    int
	AckTimeout  time.Duration
	Retries     int
	Dialer      *websocket.Dialer
	Header      map[string][]string
}

type Namespace struct {
	name string
	c    *Client
}

type Client struct {
	url         string
	serializer  string
	maxBytes    int
	ackTimeout  time.Duration
	retries     int
	dialer      *websocket.Dialer
	header      map[string][]string

	mu         sync.Mutex
	conn       *websocket.Conn
	closed     chan struct{}
	handlers   map[string]map[string]Handler // nsp -> event -> handler
	namespaces map[string]*Namespace
	nextID     int64
	pending    map[int64]*pendingAck

	SessionID  string
	LastOffset int64
}

type pendingAck struct {
	event    string
	payload  interface{}
	nsp      string
	id       int64
	attempts int
	retries  int
	timeout  time.Duration
	done     chan ackResult
	timer    *time.Timer
}

type ackResult struct {
	payload interface{}
	err     error
}

func New(url string, opts Options) *Client {
	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = DEFAULT_MAX_BYTES
	}
	ackTimeout := opts.AckTimeout
	if ackTimeout == 0 {
		ackTimeout = DEFAULT_ACK_TIMEOUT
	}
	retries := opts.Retries
	if retries == 0 {
		retries = DEFAULT_RETRIES
	}
	dialer := opts.Dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	c := &Client{
		url:        url,
		serializer: opts.Serializer,
		maxBytes:   maxBytes,
		ackTimeout: ackTimeout,
		retries:    retries,
		dialer:     dialer,
		header:     opts.Header,
		handlers:   map[string]map[string]Handler{},
		namespaces: map[string]*Namespace{},
		pending:    map[int64]*pendingAck{},
		LastOffset: -1,
	}
	c.namespaces["/"] = &Namespace{name: "/", c: c}
	c.handlers["/"] = map[string]Handler{}
	return c
}

func (c *Client) Of(name string) *Namespace {
	c.mu.Lock()
	defer c.mu.Unlock()
	ns, ok := c.namespaces[name]
	if !ok {
		ns = &Namespace{name: name, c: c}
		c.namespaces[name] = ns
		if _, ok := c.handlers[name]; !ok {
			c.handlers[name] = map[string]Handler{}
		}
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

func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	header := map[string][]string{}
	for k, v := range c.header {
		header[k] = v
	}
	c.mu.Unlock()

	conn, _, err := c.dialer.DialContext(ctx, c.url, header)
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.conn = conn
	c.closed = make(chan struct{})
	namespaces := make([]string, 0, len(c.namespaces))
	for name := range c.namespaces {
		if name != "/" {
			namespaces = append(namespaces, name)
		}
	}
	c.mu.Unlock()

	go c.readLoop(conn)

	for _, name := range namespaces {
		if err := c.emitFrame("rennari_nsp", map[string]interface{}{"name": name}, "", nil); err != nil {
			return err
		}
	}

	return nil
}

func (c *Client) readLoop(conn *websocket.Conn) {
	defer func() {
		c.mu.Lock()
		close(c.closed)
		c.conn = nil
		c.mu.Unlock()
		conn.Close()
	}()
	for {
		_, bytes, err := conn.ReadMessage()
		if err != nil {
			return
		}
		c.onMessage(bytes)
	}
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
	if frame.HasOffset && frame.Offset > c.LastOffset {
		c.LastOffset = frame.Offset
	}
	c.mu.Unlock()

	switch frame.Event {
	case "rennari_session":
		if m, ok := frame.Data.(map[string]interface{}); ok {
			if sid, ok := m["id"].(string); ok {
				c.mu.Lock()
				c.SessionID = sid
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
				c.SessionID = sid
				c.mu.Unlock()
			}
		}
		return
	case "rennari_resume_failed":
		c.mu.Lock()
		c.SessionID = ""
		c.LastOffset = -1
		c.mu.Unlock()
		return
	case "rennari_ack":
		if m, ok := frame.Data.(map[string]interface{}); ok {
			if idf, ok := m["id"].(float64); ok {
				c.resolveAck(int64(idf), frame.Data)
			} else if idi, ok := m["id"].(int64); ok {
				c.resolveAck(idi, frame.Data)
			}
		}
		return
	}

	nsp := frame.Namespace
	if nsp == "" {
		nsp = "/"
	}

	c.mu.Lock()
	h, ok := c.handlers[nsp][frame.Event]
	c.mu.Unlock()
	if ok && h != nil {
		h(frame.Data)
	}
}

func (c *Client) resolveAck(id int64, payload interface{}) {
	c.mu.Lock()
	p, ok := c.pending[id]
	if ok {
		delete(c.pending, id)
		if p.timer != nil {
			p.timer.Stop()
		}
	}
	c.mu.Unlock()
	if ok {
		p.done <- ackResult{payload: payload}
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
		return errors.New("not connected")
	}
	bytes, err := protocol.Encode(event, payload, protocol.EncodeOptions{
		Serializer: c.serializer,
		ID:         id,
		Namespace:  nsp,
	})
	if err != nil {
		return err
	}
	return conn.WriteMessage(websocket.BinaryMessage, bytes)
}

func (c *Client) EmitWithAck(event string, payload interface{}) (interface{}, error) {
	return c.emitWithAck("/", event, payload, nil)
}

func (n *Namespace) EmitWithAck(event string, payload interface{}) (interface{}, error) {
	return n.c.emitWithAck(n.name, event, payload, nil)
}

func (c *Client) emitWithAck(nsp, event string, payload interface{}, opts *struct{}) (interface{}, error) {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	p := &pendingAck{
		event:   event,
		payload: payload,
		nsp:     nsp,
		id:      id,
		retries: c.retries,
		timeout: c.ackTimeout,
		done:    make(chan ackResult, 1),
	}
	c.pending[id] = p
	c.mu.Unlock()

	p.send(c)

	return c.waitAck(p)
}

func (p *pendingAck) send(c *Client) {
	p.attempts++
	id := p.id
	if err := c.emitFrame(p.event, p.payload, p.nsp, &id); err != nil {
		if p.timer != nil {
			p.timer.Stop()
		}
		c.mu.Lock()
		delete(c.pending, p.id)
		c.mu.Unlock()
		select {
		case p.done <- ackResult{err: err}:
		default:
		}
		return
	}
	if p.timer != nil {
		p.timer.Stop()
	}
	p.timer = time.AfterFunc(p.timeout, func() {
		c.mu.Lock()
		_, still := c.pending[p.id]
		c.mu.Unlock()
		if !still {
			return
		}
		if p.attempts > p.retries {
			c.mu.Lock()
			delete(c.pending, p.id)
			c.mu.Unlock()
			select {
			case p.done <- ackResult{err: errors.New("ack timeout")}:
			default:
			}
			return
		}
		p.send(c)
	})
}

func (c *Client) waitAck(p *pendingAck) (interface{}, error) {
	r := <-p.done
	return r.payload, r.err
}

func (c *Client) Disconnect() error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return nil
	}
	conn.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(1000, "client_disconnect"),
		time.Now().Add(5*time.Second))
	return conn.Close()
}

func (c *Client) Wait() {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed != nil {
		<-closed
	}
}
