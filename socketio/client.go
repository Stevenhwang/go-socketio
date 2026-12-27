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

// Client translates official Client (socket.io/packages/socket.io/lib/client.ts:38-367).
type Client struct {
	conn    *engineio.Socket
	id      string
	server  *Server
	encoder *Encoder
	decoder *Decoder

	mu           sync.Mutex
	sockets      map[SocketID]*Socket
	nsps         map[string]*Socket
	connectTimer *time.Timer
	closed       bool
	destroyed    bool
}

func newClient(server *Server, conn *engineio.Socket) *Client {
	c := &Client{
		conn:    conn,
		id:      conn.ID(),
		server:  server,
		encoder: &Encoder{},
		decoder: NewDecoder(DecoderOptions{}),
		sockets: make(map[SocketID]*Socket),
		nsps:    make(map[string]*Socket),
	}
	c.setup()
	return c
}

// Request returns the originating HTTP request (matching client.ts:90-92).
func (c *Client) request() *http.Request {
	if c.conn == nil {
		return nil
	}
	return c.conn.Request()
}

func (c *Client) setup() {
	c.decoder.SetOnDecoded(c.onDecoded)
	c.conn.SetOnMessage(c.onData)
	c.conn.SetOnClose(c.onClose)

	timeout := c.server.getConnectTimeout()
	// Official client.ts:111-118: arm connectTimeout (<=0 closes immediately if unconnected).
	if timeout <= 0 {
		c.connectTimer = time.AfterFunc(0, c.onConnectTimeout)
	} else {
		c.connectTimer = time.AfterFunc(timeout, c.onConnectTimeout)
	}
}

func (c *Client) onConnectTimeout() {
	c.mu.Lock()
	hasNsp := len(c.nsps) > 0
	c.mu.Unlock()
	if !hasNsp {
		c.close()
	}
}

func (c *Client) connect(name string, auth map[string]any) {
	if auth == nil {
		auth = make(map[string]any)
	}
	if c.server.hasNamespace(name) {
		c.doConnect(name, auth)
		return
	}
	child := c.server.checkNamespace(name, auth)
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
}

func (c *Client) doConnect(name string, auth map[string]any) {
	nsp := c.server.Of(name)
	nsp.add(c, auth, func(sock *Socket) {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return
		}
		c.sockets[sock.id] = sock
		c.nsps[nsp.name] = sock
		if c.connectTimer != nil {
			c.connectTimer.Stop()
			c.connectTimer = nil
		}
		c.mu.Unlock()
	})
}

func (c *Client) disconnect() {
	c.mu.Lock()
	socks := make([]*Socket, 0, len(c.sockets))
	for _, s := range c.sockets {
		socks = append(socks, s)
	}
	c.mu.Unlock()

	for _, s := range socks {
		s.Disconnect()
	}
	c.mu.Lock()
	c.sockets = make(map[SocketID]*Socket)
	c.nsps = make(map[string]*Socket)
	c.mu.Unlock()
	c.close()
}

func (c *Client) remove(sock *Socket) {
	c.mu.Lock()
	if existing, ok := c.sockets[sock.id]; ok && existing == sock {
		delete(c.sockets, sock.id)
		delete(c.nsps, sock.nsp.name)
	}
	c.mu.Unlock()
}

func (c *Client) close() {
	// Official client.ts:216-220: force transport close and disconnect sockets with "forced server close".
	c.onClose(engineio.CloseReasonForcedServerClose, nil)
	if c.conn != nil && c.conn.ReadyState() == engineio.SocketReadyOpen {
		c.conn.Close(false)
	}
}

func (c *Client) packet(pkt Packet, opts writeOptions) {
	if c.conn == nil || c.conn.ReadyState() != engineio.SocketReadyOpen {
		return
	}
	items, err := c.encoder.Encode(pkt)
	if err != nil {
		return
	}
	c.writeToEngine(items, opts)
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
	sendOpts := engineio.SendOptions{
		Compress: opts.Compress,
		OnSent:   opts.OnSent,
	}
	for _, item := range items {
		if item.IsBinary {
			c.conn.SendBinary(item.Binary, sendOpts)
		} else {
			c.conn.SendText(item.Text, sendOpts)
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
	nspName := pkt.NSP
	if nspName == "" {
		nspName = "/"
	}

	c.mu.Lock()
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
		// Dispatch user event handlers asynchronously (mirroring official client.ts:290-292 nextTick)
		// so blocking user callbacks (such as Socket.EmitWithAck) never stall dispatchLoop from delivering
		// ACKs, heartbeats, or disconnect packets.
		if pkt.Type == PacketEvent || pkt.Type == PacketBinaryEvent {
			go sock.onPacket(pkt)
		} else {
			sock.onPacket(pkt)
		}
		return
	}
	c.close()
}

func (c *Client) onError(err error) {
	c.mu.Lock()
	socks := make([]*Socket, 0, len(c.sockets))
	for _, s := range c.sockets {
		socks = append(socks, s)
	}
	c.mu.Unlock()

	for _, s := range socks {
		s.fireError(err)
	}
	if c.conn != nil {
		c.conn.Close(false)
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
	c.mu.Unlock()

	dReason := mapEngineCloseReason(reason)
	for _, s := range socks {
		s.onClose(dReason, err)
	}
	c.decoder.Destroy()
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
	c.decoder.SetOnDecoded(nil)
	c.mu.Unlock()

	if c.conn != nil {
		c.conn.ClearCallbacks()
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
