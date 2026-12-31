package socketio

import (
	"net/http"
	"sync"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

// Direct translation of socket.io/packages/socket.io/lib/client.ts.

type writeOptions struct {
	Compress *bool
	Volatile bool
	OnSent   func(engineio.Transport)
}

// dispatchQueue executes per-client Socket.IO packets in strict FIFO order on a dedicated goroutine,
// preserving per-socket event ordering while keeping Engine.IO's transport dispatchLoop completely unblocked.
type dispatchQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []func()
	head   int
	closed bool
}

func newDispatchQueue() *dispatchQueue {
	q := &dispatchQueue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *dispatchQueue) enqueue(fn func()) {
	if fn == nil {
		return
	}
	q.mu.Lock()
	if !q.closed {
		q.items = append(q.items, fn)
		q.cond.Signal()
	}
	q.mu.Unlock()
}

func (q *dispatchQueue) enqueueAndClose(fn func()) {
	q.mu.Lock()
	if !q.closed {
		if fn != nil {
			q.items = append(q.items, fn)
		}
		q.closed = true
		q.cond.Signal()
	}
	q.mu.Unlock()
}

func (q *dispatchQueue) closeNow() {
	q.mu.Lock()
	q.closed = true
	q.items = nil
	q.head = 0
	q.cond.Signal()
	q.mu.Unlock()
}

func (q *dispatchQueue) run() {
	for {
		q.mu.Lock()
		for q.head >= len(q.items) && !q.closed {
			q.cond.Wait()
		}
		if q.head >= len(q.items) {
			q.mu.Unlock()
			return
		}
		fn := q.items[q.head]
		q.items[q.head] = nil
		q.head++
		if q.head == len(q.items) {
			q.items = q.items[:0]
			q.head = 0
		} else if q.head > 64 && q.head*2 >= len(q.items) {
			n := copy(q.items, q.items[q.head:])
			clear(q.items[n:])
			q.items = q.items[:n]
			q.head = 0
		}
		q.mu.Unlock()
		fn()
	}
}

// Client translates official Client (socket.io/packages/socket.io/lib/client.ts:38-367).
type Client struct {
	conn    *engineio.Socket
	id      string
	server  *Server
	encoder PacketEncoder
	decoder PacketDecoder
	queue   *dispatchQueue

	mu              sync.Mutex
	sockets         map[SocketID]*Socket
	nsps            map[string]*Socket
	connectingNsps  map[string]struct{}
	connectTimer    *time.Timer
	removeOnMessage func()
	removeOnClose   func()
	closed          bool
	destroyed       bool
}

func newClient(server *Server, conn *engineio.Socket) *Client {
	parser := server.Parser()
	c := &Client{
		conn:           conn,
		id:             conn.ID(),
		server:         server,
		encoder:        parser.NewEncoder(),
		decoder:        parser.NewDecoder(server.decoderOpts),
		queue:          newDispatchQueue(),
		sockets:        make(map[SocketID]*Socket),
		nsps:           make(map[string]*Socket),
		connectingNsps: make(map[string]struct{}),
	}
	go c.queue.run()
	c.setup()
	return c
}

// ID returns the underlying Engine.IO session ID for this client (matching client.ts:46, 81).
func (c *Client) ID() string { return c.id }

// Request returns the originating HTTP request (matching client.ts:90-92).
func (c *Client) request() *http.Request {
	if c.conn == nil {
		return nil
	}
	return c.conn.Request()
}

func (c *Client) setup() {
	c.decoder.SetOnDecoded(c.onDecoded)
	c.removeOnMessage = c.conn.AddOnMessage(c.onData)
	c.removeOnClose = c.conn.AddOnClose(c.onClose)

	timeout := c.server.getConnectTimeout()
	// Official client.ts:111-118: arm connectTimeout (<=0 closes immediately if unconnected).
	c.mu.Lock()
	if !c.closed && !c.destroyed {
		if timeout <= 0 {
			c.connectTimer = time.AfterFunc(0, c.onConnectTimeout)
		} else {
			c.connectTimer = time.AfterFunc(timeout, c.onConnectTimeout)
		}
	}
	c.mu.Unlock()
}

func (c *Client) onConnectTimeout() {
	c.mu.Lock()
	if c.closed || len(c.nsps) > 0 || len(c.connectingNsps) > 0 {
		c.mu.Unlock()
		return
	}
	c.connectTimer = nil
	c.mu.Unlock()
	c.close()
}

func (c *Client) connect(name string, auth map[string]any) {
	if auth == nil {
		auth = make(map[string]any)
	}
	if c.server.hasNamespace(name) {
		c.doConnect(name, auth)
		return
	}
	c.server.checkNamespace(name, auth, func(child *Namespace) {
		if child != nil {
			c.doConnect(name, auth)
			return
		}
		c.packet(Packet{
			Type: PacketConnectError,
			NSP:  name,
			Data: map[string]any{
				"message": "Invalid namespace",
			},
		}, writeOptions{})
	})
}

func (c *Client) clearConnectingNsp(name string) {
	c.mu.Lock()
	delete(c.connectingNsps, name)
	c.mu.Unlock()
}

func (c *Client) doConnect(name string, auth map[string]any) {
	c.doConnectAttempt(name, auth, true)
}

func (c *Client) doConnectAttempt(name string, auth map[string]any, retryOnCleanup bool) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if _, pending := c.connectingNsps[name]; pending {
		c.mu.Unlock()
		return
	}
	if maxNsps := c.server.getMaxNamespacesPerClient(); maxNsps > 0 {
		if _, already := c.nsps[name]; !already && len(c.nsps)+len(c.connectingNsps) >= maxNsps {
			c.mu.Unlock()
			c.packet(Packet{
				Type: PacketConnectError,
				NSP:  name,
				Data: map[string]any{
					"message": "Too many namespaces",
				},
			}, writeOptions{})
			return
		}
	}
	c.connectingNsps[name] = struct{}{}
	c.mu.Unlock()

	nsp := c.server.Of(name)
	if nsp == nil {
		c.clearConnectingNsp(name)
		return
	}
	ok := nsp.add(
		c,
		auth,
		func(sock *Socket) bool {
			c.mu.Lock()
			delete(c.connectingNsps, name)
			if c.closed {
				c.mu.Unlock()
				return false
			}
			c.sockets[sock.id] = sock
			c.nsps[nsp.name] = sock
			if c.connectTimer != nil {
				c.connectTimer.Stop()
				c.connectTimer = nil
			}
			c.mu.Unlock()
			return true
		},
		func() {
			c.clearConnectingNsp(name)
		},
	)
	if !ok && retryOnCleanup {
		// Dynamic child namespace was concurrently cleaned up as it emptied; re-resolve once.
		c.connect(name, auth)
	}
}

func (c *Client) disconnect() {
	c.mu.Lock()
	socks := make([]*Socket, 0, len(c.sockets))
	for _, s := range c.sockets {
		socks = append(socks, s)
	}
	c.sockets = make(map[SocketID]*Socket)
	c.nsps = make(map[string]*Socket)
	c.connectingNsps = make(map[string]struct{})
	c.mu.Unlock()

	for _, s := range socks {
		s.Disconnect()
	}
	c.queue.closeNow()
	if c.conn != nil && c.conn.ReadyState() == engineio.SocketReadyOpen {
		c.destroy()
		c.conn.Close(false)
	}
}

func (c *Client) remove(sock *Socket) {
	c.mu.Lock()
	if existing, ok := c.sockets[sock.id]; ok && existing == sock {
		delete(c.sockets, sock.id)
		if sock.nsp != nil {
			if cur, ok := c.nsps[sock.nsp.name]; ok && cur == sock {
				delete(c.nsps, sock.nsp.name)
			}
		}
	}
	c.mu.Unlock()
}

func (c *Client) close() {
	// Official client.ts:216-220: only force close and emit "forced server close" when transport is open.
	if c.conn == nil || c.conn.ReadyState() != engineio.SocketReadyOpen {
		return
	}
	c.destroy()
	c.conn.Close(false)
	c.onClose(engineio.CloseReasonForcedServerClose, nil)
}

func (c *Client) packet(pkt Packet, opts writeOptions) {
	_ = c.packetChecked(pkt, opts)
}

func (c *Client) packetChecked(pkt Packet, opts writeOptions) error {
	if c.conn == nil || c.conn.ReadyState() != engineio.SocketReadyOpen {
		return nil
	}
	items, err := c.encoder.Encode(pkt)
	if err != nil {
		return err
	}
	c.writeToEngine(items, opts)
	return nil
}

func (c *Client) writeToEngine(items []EncodedItem, opts writeOptions) {
	if c.conn == nil || c.conn.ReadyState() != engineio.SocketReadyOpen {
		return
	}
	if opts.Volatile {
		trans := c.conn.Transport()
		if trans == nil || !trans.IsWritable() {
			return
		}
	}
	for i, item := range items {
		itemOpts := engineio.SendOptions{
			Compress: opts.Compress,
		}
		if i == len(items)-1 {
			itemOpts.OnSent = opts.OnSent
		}
		if item.IsBinary {
			c.conn.SendBinary(item.Binary, itemOpts)
		} else {
			c.conn.SendText(item.Text, itemOpts)
		}
	}
}

func (c *Client) onData(msg engineio.Message) {
	var err error
	if msg.IsBinary {
		err = c.decoder.AddBinary(msg.Data)
	} else {
		err = c.decoder.AddString(string(msg.Data))
	}
	if err != nil {
		c.onError(err)
	}
}

func (c *Client) onDecoded(pkt Packet) {
	// Dispatch incoming ACK packets outside the serial per-client event queue (matching official
	// client.ts:130-143) so calling EmitWithAck synchronously inside an On() handler never deadlocks
	// waiting for the client's ACK response.
	if pkt.Type == PacketAck || pkt.Type == PacketBinaryAck {
		go c.handleDecoded(pkt)
		return
	}
	// Enqueue onto the per-client FIFO dispatch goroutine so Engine.IO's dispatchLoop never blocks
	// and event/connect packets on this client are delivered strictly in arrival order.
	c.queue.enqueue(func() {
		c.handleDecoded(pkt)
	})
}

func (c *Client) handleDecoded(pkt Packet) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	nspName := pkt.NSP
	if nspName == "" {
		nspName = "/"
	}
	sock := c.nsps[nspName]
	c.mu.Unlock()

	if sock == nil && pkt.Type == PacketConnect {
		auth := make(map[string]any)
		if m, ok := pkt.Data.(map[string]any); ok && m != nil {
			auth = m
		}
		c.connect(nspName, auth)
		return
	}
	if sock != nil && pkt.Type != PacketConnect && pkt.Type != PacketConnectError {
		sock.onPacket(pkt)
		return
	}
	c.close()
}

func (c *Client) onError(err error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	socks := make([]*Socket, 0, len(c.sockets))
	for _, s := range c.sockets {
		socks = append(socks, s)
	}
	c.mu.Unlock()

	for _, s := range socks {
		s.fireError(err)
	}
	if c.conn != nil {
		if c.conn.ReadyState() == engineio.SocketReadyOpen || c.conn.ReadyState() == engineio.SocketReadyClosing {
			c.destroy()
			c.conn.Close(true)
			c.onClose(engineio.CloseReasonParseError, err)
		}
	}
}

func (c *Client) onClose(reason engineio.CloseReason, err error) {
	c.destroy()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	socks := make([]*Socket, 0, len(c.sockets))
	for _, s := range c.sockets {
		socks = append(socks, s)
	}
	c.sockets = make(map[SocketID]*Socket)
	c.nsps = make(map[string]*Socket)
	c.connectingNsps = make(map[string]struct{})
	c.mu.Unlock()

	c.decoder.Destroy()
	if c.server != nil {
		c.server.cleanupPreConnectForClient(c)
	}

	dReason := mapEngineCloseReason(reason)
	c.queue.enqueueAndClose(func() {
		for _, s := range socks {
			s.onClose(dReason, err)
		}
	})
}

func (c *Client) destroy() {
	c.mu.Lock()
	if c.destroyed {
		c.mu.Unlock()
		return
	}
	c.destroyed = true
	if c.connectTimer != nil {
		c.connectTimer.Stop()
		c.connectTimer = nil
	}
	rmMsg := c.removeOnMessage
	rmClose := c.removeOnClose
	c.removeOnMessage = nil
	c.removeOnClose = nil
	c.decoder.SetOnDecoded(nil)
	c.mu.Unlock()

	if rmMsg != nil {
		rmMsg()
	}
	if rmClose != nil {
		rmClose()
	}
}

func mapEngineCloseReason(r engineio.CloseReason) DisconnectReason {
	switch r {
	case engineio.CloseReasonTransportClose:
		return ReasonTransportClose
	case engineio.CloseReasonTransportError:
		return ReasonTransportError
	case engineio.CloseReasonForcedClose:
		return ReasonForcedClose
	case engineio.CloseReasonPingTimeout:
		return ReasonPingTimeout
	case engineio.CloseReasonParseError:
		return ReasonParseError
	case engineio.CloseReasonServerShutdown:
		return ReasonServerShutdown
	case engineio.CloseReasonForcedServerClose:
		return ReasonForcedServerClose
	default:
		return DisconnectReason(r)
	}
}
