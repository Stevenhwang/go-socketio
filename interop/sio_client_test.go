package interop

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

type sioServerInfo struct {
	MainURL          string `json:"mainUrl"`
	PollingOnlyURL   string `json:"pollingOnlyUrl"`
	WSOnlyURL        string `json:"wsOnlyUrl"`
	CompressedURL    string `json:"compressedUrl"`
	CustomPathURL    string `json:"customPathUrl"`
	CustomPath       string `json:"customPath"`
	CSRDefaultURL    string `json:"csrDefaultUrl"`
	CSRRunMWURL      string `json:"csrRunMwUrl"`
	RejectAllowURL   string `json:"rejectAllowUrl"`
	ProtocolCheckURL string `json:"protocolCheckUrl"`
	NetHTTPURL       string `json:"netHttpUrl"`
}

func registerInteractiveNamespace(nsp *socketio.Namespace) {
	nsp.OnConnection(func(s *socketio.Socket) {
		s.On("getId", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				ack(s.ID())
			}
		})
		s.On("getHandshake", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				h := s.Handshake()
				ack(map[string]any{
					"auth":    h.Auth,
					"query":   h.Query,
					"headers": map[string]string{"x-custom": h.Headers.Get("X-Custom")},
				})
			}
		})
		s.On("setData", func(args []any, ack socketio.AckFunc) {
			var val any
			if len(args) > 0 {
				val = args[0]
			}
			s.SetData(val)
			if ack != nil {
				ack("ok")
			}
		})
		s.On("getServerInfo", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				ack(map[string]any{
					"id":    s.ID(),
					"rooms": s.Rooms(),
					"data":  s.Data(),
				})
			}
		})
		s.On("join", func(args []any, ack socketio.AckFunc) {
			rooms := make([]string, 0, len(args))
			for _, a := range args {
				if r, ok := a.(string); ok && r != "" {
					rooms = append(rooms, r)
				}
			}
			if len(rooms) > 0 {
				_ = s.Join(rooms...)
			}
			if ack != nil {
				ack(s.Rooms())
			}
		})
		s.On("leave", func(args []any, ack socketio.AckFunc) {
			rooms := make([]string, 0, len(args))
			for _, a := range args {
				if r, ok := a.(string); ok && r != "" {
					rooms = append(rooms, r)
				}
			}
			for _, r := range rooms {
				_ = s.Leave(r)
			}
			if ack != nil {
				ack(s.Rooms())
			}
		})
		s.On("broadcastRoom", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				room, _ := args[0].(string)
				ev, _ := args[1].(string)
				rest := args[2:]
				_ = s.To(room).Emit(ev, rest...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("broadcastRoomExcept", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 3 {
				targetRoom, _ := args[0].(string)
				exceptRoom, _ := args[1].(string)
				ev, _ := args[2].(string)
				rest := args[3:]
				_ = s.To(targetRoom).Except(exceptRoom).Emit(ev, rest...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("serverBroadcastRoom", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				room, _ := args[0].(string)
				ev, _ := args[1].(string)
				rest := args[2:]
				_ = nsp.To(room).Emit(ev, rest...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("serverBroadcastRoomExcept", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 3 {
				targetRoom, _ := args[0].(string)
				exceptRoom, _ := args[1].(string)
				ev, _ := args[2].(string)
				rest := args[3:]
				_ = nsp.To(targetRoom).Except(exceptRoom).Emit(ev, rest...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("broadcastOther", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 1 {
				ev, _ := args[0].(string)
				_ = s.Broadcast().Emit(ev, args[1:]...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("broadcastVolatile", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				room, _ := args[0].(string)
				ev, _ := args[1].(string)
				_ = s.To(room).Volatile().Emit(ev, args[2:]...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("broadcastCompressFalse", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				room, _ := args[0].(string)
				ev, _ := args[1].(string)
				_ = s.To(room).Compress(false).Emit(ev, args[2:]...)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("broadcastWithAck", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				room, _ := args[0].(string)
				ev, _ := args[1].(string)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				resps, err := nsp.To(room).EmitWithAck(ctx, ev, args[2:]...)
				if err != nil {
					if ack != nil {
						ack("ERR:" + err.Error())
					}
					return
				}
				if ack != nil {
					ack(resps)
				}
				return
			}
			if ack != nil {
				ack(nil)
			}
		})
		s.On("serverAckBinary", func(args []any, ack socketio.AckFunc) {
			if ack != nil {
				var out []byte
				if len(args) > 0 {
					if b, ok := args[0].([]byte); ok {
						out = append([]byte("echo:"), b...)
					}
				}
				ack(out)
			}
		})
		s.On("askClientAck", func(args []any, ack socketio.AckFunc) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			res, err := s.EmitWithAck(ctx, "js-ack-req", args...)
			if err != nil {
				if ack != nil {
					ack("ERR:" + err.Error())
				}
				return
			}
			if ack != nil {
				ack(res)
			}
		})
		s.On("askClientAckBinary", func(_ []any, ack socketio.AckFunc) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			res, err := s.EmitWithAck(ctx, "js-bin-ack-req", "give-bytes")
			if err != nil {
				if ack != nil {
					ack("ERR:" + err.Error())
				}
				return
			}
			if ack != nil {
				ack(res)
			}
		})
		s.On("silent", func(_ []any, _ socketio.AckFunc) {
			// Intentionally never calls ack to exercise client timeout().
		})
		s.On("slowAck", func(args []any, ack socketio.AckFunc) {
			go func() {
				time.Sleep(200 * time.Millisecond)
				if ack != nil {
					ack(args...)
				}
			}()
		})
		s.On("echo", func(args []any, ack socketio.AckFunc) {
			if ack != nil {
				ack(args...)
			} else if len(args) > 0 {
				_ = s.Emit("echoed", args...)
			}
		})
		s.On("echoBinary", func(args []any, ack socketio.AckFunc) {
			if ack != nil {
				ack(args...)
			} else if len(args) > 0 {
				_ = s.Emit("echoed-binary", args...)
			}
		})
		s.On("echoSend", func(args []any, _ socketio.AckFunc) {
			_ = s.Send(args...)
		})
		s.On("message", func(args []any, _ socketio.AckFunc) {
			_ = s.Send(args...)
		})
		s.On("burst", func(args []any, ack socketio.AckFunc) {
			n := 30
			if len(args) > 0 {
				if f, ok := args[0].(float64); ok && f > 0 && f <= 100 {
					n = int(f)
				}
			}
			for i := 0; i < n; i++ {
				_ = s.Emit("burst-item", i)
			}
			if ack != nil {
				ack(n)
			}
		})
		s.On("disconnectServer", func(args []any, ack socketio.AckFunc) {
			closeConn := false
			if len(args) > 0 {
				if b, ok := args[0].(bool); ok {
					closeConn = b
				}
			}
			if ack != nil {
				ack("disconnecting")
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				s.Disconnect(closeConn)
			}()
		})
		s.On("serverCloseTransport", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				ack("closing")
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				if conn := s.Conn(); conn != nil {
					conn.Close(true)
				}
			}()
		})
		s.On("serverLeaveMe", func(args []any, ack socketio.AckFunc) {
			room := ""
			if len(args) > 0 {
				room, _ = args[0].(string)
			}
			if room != "" {
				_ = nsp.SocketsLeave(room)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("serverJoinAll", func(args []any, ack socketio.AckFunc) {
			room := ""
			if len(args) > 0 {
				room, _ = args[0].(string)
			}
			if room != "" {
				_ = nsp.To(s.ID()).SocketsJoin(room)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("serverJoinAllToRoom", func(args []any, ack socketio.AckFunc) {
			room := ""
			if len(args) > 0 {
				room, _ = args[0].(string)
			}
			if room != "" {
				_ = nsp.SocketsJoin(room)
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("serverFetchCount", func(args []any, ack socketio.AckFunc) {
			room := ""
			if len(args) > 0 {
				room, _ = args[0].(string)
			}
			var socks []*socketio.RemoteSocket
			var err error
			if room != "" {
				socks, err = nsp.To(room).FetchSockets()
			} else {
				socks, err = nsp.FetchSockets()
			}
			if err != nil {
				if ack != nil {
					ack("ERR:" + err.Error())
				}
				return
			}
			ids := make([]string, 0, len(socks))
			for _, rs := range socks {
				ids = append(ids, rs.ID)
			}
			if ack != nil {
				ack(ids)
			}
		})
		s.On("serverRemoteEmit", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 2 {
				targetID, _ := args[0].(string)
				ev, _ := args[1].(string)
				socks, _ := nsp.To(targetID).FetchSockets()
				for _, rs := range socks {
					_ = rs.Emit(ev, args[2:]...)
				}
			}
			if ack != nil {
				ack("ok")
			}
		})
		s.On("serverRemoteDisconnect", func(args []any, ack socketio.AckFunc) {
			if len(args) >= 1 {
				targetID, _ := args[0].(string)
				socks, _ := nsp.To(targetID).FetchSockets()
				for _, rs := range socks {
					_ = rs.Disconnect(false)
				}
			}
			if ack != nil {
				ack("ok")
			}
		})
	})
}

func attachCSRHandlers(srv *socketio.Server, mwCounter *atomic.Int32) {
	srv.Use(func(s *socketio.Socket, next func(error)) {
		if mwCounter != nil {
			mwCounter.Add(1)
		}
		auth := s.Handshake().Auth
		if auth != nil {
			if bad, _ := auth["rejectOnMW"].(bool); bad {
				next(socketio.ConnectError{
					Message: "Rejected by middleware",
					Data:    map[string]any{"code": 401},
				})
				return
			}
		}
		next(nil)
	})
	srv.OnConnection(func(s *socketio.Socket) {
		s.SetData(map[string]any{"tag": "persisted-tag", "bin": []byte{1, 2, 3}})
		s.On("join", func(args []any, ack socketio.AckFunc) {
			for _, a := range args {
				if r, ok := a.(string); ok && r != "" {
					_ = s.Join(r)
				}
			}
			if ack != nil {
				ack(s.Rooms())
			}
		})
		s.On("emitToVip", func(args []any, ack socketio.AckFunc) {
			ev := "missed-vip"
			var payload any
			if len(args) >= 1 {
				payload = args[0]
			}
			_ = srv.To("vip").Emit(ev, payload)
			if ack != nil {
				ack("ok")
			}
		})
		s.On("emitToOther", func(_ []any, ack socketio.AckFunc) {
			_ = srv.To("other").Emit("missed-other", "should-not-replay")
			if ack != nil {
				ack("ok")
			}
		})
		s.On("emitBinaryToVip", func(_ []any, ack socketio.AckFunc) {
			_ = srv.To("vip").Emit("missed-bin", []byte{0xaa, 0xbb, 0xcc})
			if ack != nil {
				ack("ok")
			}
		})
		s.On("getServerInfo", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				ack(map[string]any{
					"id":    s.ID(),
					"pid":   s.PID(),
					"rooms": s.Rooms(),
					"data":  s.Data(),
				})
			}
		})
		s.On("dropRecoverable", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				ack("dropping")
			}
			go func() {
				time.Sleep(20 * time.Millisecond)
				if conn := s.Conn(); conn != nil {
					conn.Close(true)
				}
			}()
		})
		s.On("initOffset", func(_ []any, ack socketio.AckFunc) {
			_ = s.Emit("init-ready", "go")
			if ack != nil {
				ack("ok")
			}
		})
	})
}

// TestInteropOfficialSocketIOClient runs the real official socket.io-client v4.8.4 against
// Go socketio.Server covering transports, namespaces, dynamic namespaces, middleware/ConnectError,
// binary payloads, bidirectional ACKs, rooms/broadcasts/utilities, volatile, compression, and CSR.
func TestInteropOfficialSocketIOClient(t *testing.T) {
	// 1. Main full-featured server.
	srvMain := socketio.NewServer(socketio.Config{
		PingInterval:                15 * time.Second,
		PingTimeout:                 10 * time.Second,
		MaxHTTPBufferSize:           512 * 1024,
		CleanupEmptyChildNamespaces: true,
		CORS:                        &socketio.CORSConfig{AllowOrigins: []string{"*"}},
	})
	defer srvMain.Close()

	srvMain.Use(func(s *socketio.Socket, next func(error)) {
		q := s.Handshake().Query
		auth := s.Handshake().Auth
		failFlag := (q != nil && q["fail"] != "") || (auth != nil && auth["fail"] == true)
		if failFlag {
			next(socketio.ConnectError{
				Message: "Auth failed (main)",
				Data:    map[string]any{"code": 401, "details": "Invalid token"},
			})
			return
		}
		next(nil)
	})
	registerInteractiveNamespace(srvMain.Sockets())

	nspFoo := srvMain.Of("/foo")
	registerInteractiveNamespace(nspFoo)

	nspAdmin := srvMain.Of("/admin")
	registerInteractiveNamespace(nspAdmin)

	nspNo := srvMain.Of("/no")
	nspNo.Use(func(_ *socketio.Socket, next func(error)) {
		next(socketio.ConnectError{
			Message: "Auth failed (custom)",
			Data:    map[string]any{"code": 403, "details": "Forbidden"},
		})
	})
	registerInteractiveNamespace(nspNo)

	// Dynamic namespaces via OfRegexp & OfFunc.
	tenantParent := srvMain.OfRegexp(regexp.MustCompile(`^/tenant/[a-z0-9]+$`))
	registerInteractiveNamespace(tenantParent.Namespace)
	// Also ensure newly created dynamic children get handlers registered via OnNewNamespace.
	srvMain.OnNewNamespace(func(child *socketio.Namespace) {
		if strings.HasPrefix(child.Name(), "/tenant/") || strings.HasPrefix(child.Name(), "/dyn/") {
			registerInteractiveNamespace(child)
		}
	})
	_ = srvMain.OfFunc(func(name string, auth map[string]any) bool {
		return strings.HasPrefix(name, "/dyn/")
	})

	tsMain := httptest.NewServer(srvMain)
	defer tsMain.Close()

	// 2. Polling-only server.
	srvPolling := socketio.NewServer(socketio.Config{
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
		Transports:   []string{"polling"},
	})
	defer srvPolling.Close()
	registerInteractiveNamespace(srvPolling.Sockets())
	tsPolling := httptest.NewServer(srvPolling)
	defer tsPolling.Close()

	// 3. WebSocket-only server.
	srvWS := socketio.NewServer(socketio.Config{
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
		Transports:   []string{"websocket"},
	})
	defer srvWS.Close()
	registerInteractiveNamespace(srvWS.Sockets())
	tsWS := httptest.NewServer(srvWS)
	defer tsWS.Close()

	// 4. Compressed server.
	srvComp := socketio.NewServer(socketio.Config{
		PingInterval:             15 * time.Second,
		PingTimeout:              10 * time.Second,
		HTTPCompressionThreshold: 128,
		PerMessageDeflate:        &engineio.PerMessageDeflateConfig{Threshold: 128},
	})
	defer srvComp.Close()
	registerInteractiveNamespace(srvComp.Sockets())
	tsComp := httptest.NewServer(srvComp)
	defer tsComp.Close()

	// 5. Custom path + DisableTrailingSlash server.
	srvCustomPath := socketio.NewServer(socketio.Config{
		Path:                 "/custom-sio",
		DisableTrailingSlash: true,
		PingInterval:         15 * time.Second,
		PingTimeout:          10 * time.Second,
	})
	defer srvCustomPath.Close()
	registerInteractiveNamespace(srvCustomPath.Sockets())
	tsCustomPath := httptest.NewServer(srvCustomPath)
	defer tsCustomPath.Close()

	// 6. CSR server (SkipMiddlewares: true default).
	var mwDefault atomic.Int32
	srvCSRDefault := socketio.NewServer(socketio.Config{
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
		},
	})
	defer srvCSRDefault.Close()
	attachCSRHandlers(srvCSRDefault, &mwDefault)
	csrDefaultHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trigger" {
			switch r.URL.Query().Get("type") {
			case "vip":
				_ = srvCSRDefault.To("vip").Emit("missed-vip", "hello-missed-vip")
			case "bin":
				_ = srvCSRDefault.To("vip").Emit("missed-bin", []byte{0xaa, 0xbb, 0xcc})
			case "other":
				_ = srvCSRDefault.To("other").Emit("missed-other", "secret")
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/mw-count" {
			_, _ = fmt.Fprintf(w, "%d", mwDefault.Load())
			return
		}
		srvCSRDefault.ServeHTTP(w, r)
	})
	tsCSRDefault := httptest.NewServer(csrDefaultHandler)
	defer tsCSRDefault.Close()

	// 7. CSR server (SkipMiddlewares: false).
	var mwRun atomic.Int32
	srvCSRRunMW := socketio.NewServer(socketio.Config{
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 5 * time.Second,
			SkipMiddlewares:          new(false),
		},
	})
	defer srvCSRRunMW.Close()
	attachCSRHandlers(srvCSRRunMW, &mwRun)
	csrRunMWHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trigger" {
			_ = srvCSRRunMW.To("vip").Emit("missed-after-mw", "ok")
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/mw-count" {
			_, _ = fmt.Fprintf(w, "%d", mwRun.Load())
			return
		}
		srvCSRRunMW.ServeHTTP(w, r)
	})
	tsCSRRunMW := httptest.NewServer(csrRunMWHandler)
	defer tsCSRRunMW.Close()

	// 8. AllowRequest rejection server.
	srvRejectAllow := socketio.NewServer(socketio.Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	srvRejectAllow.Engine() // bind engine before serving via ServeHTTP
	// Use custom http.Handler wrapper or Bind engineio.Server directly.
	eioReject := engineio.NewServer(engineio.Config{Path: "/socket.io", PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	eioReject.AllowRequest = func(r *http.Request) (bool, string) {
		return false, "denied"
	}
	srvRejectAllow.Bind(eioReject)
	defer srvRejectAllow.Close()
	tsRejectAllow := httptest.NewServer(eioReject)
	defer tsRejectAllow.Close()

	// 9. Protocol-violation server (raw binary / malformed packet / maxHttpBufferSize).
	srvProto := socketio.NewServer(socketio.Config{
		PingInterval:      15 * time.Second,
		PingTimeout:       10 * time.Second,
		MaxHTTPBufferSize: 200,
	})
	defer srvProto.Close()
	registerInteractiveNamespace(srvProto.Sockets())
	tsProto := httptest.NewServer(srvProto)
	defer tsProto.Close()

	// 10. Shared net/http ServeMux server: REST API + direct ServeHTTP (/socket.io & /socket.io/)
	//     + http.StripPrefix (/ws/) + Bind(engineio.Server) (/bound) + HTTP middleware.
	sioHTTP := socketio.NewServer(socketio.Config{
		Path:                 "/socket.io",
		DisableTrailingSlash: true,
		PingInterval:         15 * time.Second,
		PingTimeout:          10 * time.Second,
	})
	defer sioHTTP.Close()
	sioHTTP.OnConnection(func(s *socketio.Socket) {
		s.On("join", func(args []any, ack socketio.AckFunc) {
			for _, a := range args {
				if r, ok := a.(string); ok && r != "" {
					_ = s.Join(r)
				}
			}
			if ack != nil {
				ack(map[string]any{
					"rooms": s.Rooms(),
					"user":  s.Handshake().Headers.Get("X-User-ID"),
				})
			}
		})
	})

	eioBound := engineio.NewServer(engineio.Config{
		Path:         "/bound",
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
	})
	sioBound := socketio.NewServer(socketio.Config{}).Bind(eioBound)
	defer sioBound.Close()
	sioBound.OnConnection(func(s *socketio.Socket) {
		s.On("whoami", func(_ []any, ack socketio.AckFunc) {
			if ack != nil {
				ack("bound-eio")
			}
		})
	})

	httpMux := http.NewServeMux()
	httpMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	httpMux.HandleFunc("POST /api/notify", func(w http.ResponseWriter, r *http.Request) {
		room := r.URL.Query().Get("room")
		if room == "" {
			room = "lobby"
		}
		_ = sioHTTP.To(room).Emit("alert", "from-rest")
		w.WriteHeader(http.StatusAccepted)
	})
	// Direct ServeHTTP on both /socket.io and /socket.io/ (with DisableTrailingSlash: true, no 301 redirect).
	httpMux.Handle("/socket.io", sioHTTP)
	httpMux.Handle("/socket.io/", sioHTTP)
	// Sub-path mounting via http.StripPrefix -> clients use { path: "/ws/socket.io" }.
	httpMux.Handle("/ws/", http.StripPrefix("/ws", sioHTTP))
	// Native IgnorePath: true + http.StripPrefix -> clients use { path: "/stripped/socket.io" } (or any subpath).
	sioIgnorePath := socketio.NewServer(socketio.Config{
		IgnorePath:   true,
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
	})
	sioIgnorePath.OnConnection(func(s *socketio.Socket) {
		s.On("ping-strip", func(args []any, ack socketio.AckFunc) {
			if ack != nil {
				ack(append([]any{"ignored-path-ok"}, args...)...)
			}
		})
	})
	httpMux.Handle("/stripped/", http.StripPrefix("/stripped", sioIgnorePath))
	// Explicit Bind(engineio.Server) mounted directly on ServeMux -> clients use { path: "/bound" }.
	httpMux.Handle("/bound", eioBound)
	httpMux.Handle("/bound/", eioBound)

	httpWrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-User-ID", "http-middleware-user")
		httpMux.ServeHTTP(w, r)
	})
	tsNetHTTP := httptest.NewServer(httpWrapped)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sioHTTP.Shutdown(ctx)
		_ = sioIgnorePath.Shutdown(ctx)
		_ = sioBound.Shutdown(ctx)
		tsNetHTTP.Close()
	}()

	_ = fmt.Sprint(mwDefault.Load(), mwRun.Load())

	info := sioServerInfo{
		MainURL:          tsMain.URL,
		PollingOnlyURL:   tsPolling.URL,
		WSOnlyURL:        tsWS.URL,
		CompressedURL:    tsComp.URL,
		CustomPathURL:    tsCustomPath.URL,
		CustomPath:       "/custom-sio",
		CSRDefaultURL:    tsCSRDefault.URL,
		CSRRunMWURL:      tsCSRRunMW.URL,
		RejectAllowURL:   tsRejectAllow.URL,
		ProtocolCheckURL: tsProto.URL,
		NetHTTPURL:       tsNetHTTP.URL,
	}
	raw, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}

	script := jsHarnessDir(t) + "/sio_client_interop.mjs"
	runNodeScript(t, script, string(raw))
}
