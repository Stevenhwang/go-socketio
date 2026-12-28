package interop

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

type eioServerInfo struct {
	EchoURL             string `json:"echoUrl"`
	EchoPath            string `json:"echoPath"`
	SmallBufURL         string `json:"smallBufUrl"`
	RejectAllowURL      string `json:"rejectAllowUrl"`
	RejectMWURL         string `json:"rejectMwUrl"`
	CompressedURL       string `json:"compressedUrl"`
	CustomOptsURL       string `json:"customOptsUrl"`
	CustomOptsPath      string `json:"customOptsPath"`
	NoUpgradesURL       string `json:"noUpgradesUrl"`
	CloseServerURL      string `json:"closeServerUrl"`
	AllowPollingOnlyURL string `json:"allowPollingOnlyUrl"`
}

func ptrBool(b bool) *bool { return &b }

func startEchoEIOServer(t *testing.T, cfg engineio.Config) (*engineio.Server, *httptest.Server) {
	t.Helper()
	if cfg.PingInterval == 0 {
		cfg.PingInterval = 15 * time.Second
	}
	if cfg.PingTimeout == 0 {
		cfg.PingTimeout = 10 * time.Second
	}
	srv := engineio.NewServer(cfg)
	srv.OnConnection = func(sock *engineio.Socket) {
		sock.SetOnMessage(func(msg engineio.Message) {
			if msg.IsBinary {
				sock.SendBinary(msg.Data)
			} else {
				sock.SendText(string(msg.Data))
			}
		})
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		_ = srv.Close()
	})
	return srv, ts
}

// TestInteropOfficialEngineIOClient runs the real official engine.io-client v6.6.9 against
// multiple Go engineio.Server configurations covering polling, WebSocket, upgrade, binary,
// base64, cookies, compression, heartbeat, error paths, and graceful/forced close.
func TestInteropOfficialEngineIOClient(t *testing.T) {
	// 1. Primary echo server with Cookie, CORS, short heartbeat.
	_, tsEcho := startEchoEIOServer(t, engineio.Config{
		Path:              "/engine.io",
		PingInterval:      150 * time.Millisecond,
		PingTimeout:       150 * time.Millisecond,
		MaxHTTPBufferSize: 512 * 1024,
		CORS:              &engineio.CORSConfig{AllowOrigins: []string{"*"}},
		Cookie: &engineio.CookieConfig{
			Name:     "eio_interop",
			Path:     "/",
			HTTPOnly: ptrBool(true),
		},
	})

	// 2. Small MaxHTTPBufferSize (100 bytes) server.
	_, tsSmallBuf := startEchoEIOServer(t, engineio.Config{
		Path:              "/engine.io",
		MaxHTTPBufferSize: 100,
	})

	// 3. AllowRequest rejection server.
	srvRejectAllow, tsRejectAllow := startEchoEIOServer(t, engineio.Config{
		Path: "/engine.io",
	})
	srvRejectAllow.AllowRequest = func(r *http.Request) (bool, string) {
		return false, "forbidden-by-allowRequest"
	}

	// 4. Engine middleware rejection server.
	srvRejectMW := engineio.NewServer(engineio.Config{
		Path: "/engine.io",
	})
	srvRejectMW.Use(func(w http.ResponseWriter, r *http.Request) error {
		return fmt.Errorf("denied-by-middleware")
	})
	tsRejectMW := httptest.NewServer(srvRejectMW)
	t.Cleanup(func() {
		tsRejectMW.Close()
		_ = srvRejectMW.Close()
	})

	// 5. Compression-enabled server (HTTP gzip + WS permessage-deflate).
	_, tsCompressed := startEchoEIOServer(t, engineio.Config{
		Path:                     "/engine.io",
		HTTPCompressionThreshold: 128,
		PerMessageDeflate: &engineio.PerMessageDeflateConfig{
			Threshold: 128,
		},
	})

	// 6. Custom path + InitialPacket + DisableTrailingSlash.
	initMsg := engineio.Message{Data: []byte("welcome-initial-packet")}
	_, tsCustomOpts := startEchoEIOServer(t, engineio.Config{
		Path:                 "/custom-eio",
		DisableTrailingSlash: true,
		DisableUpgrades:      true,
		InitialPacket:        &initMsg,
	})

	// 7. Server with DisableUpgrades: true (polling only).
	_, tsNoUpgrades := startEchoEIOServer(t, engineio.Config{
		Path:            "/engine.io",
		DisableUpgrades: true,
	})

	// 8. Server with WebSocket-only transport (rejects polling).
	_, tsWSOnly := startEchoEIOServer(t, engineio.Config{
		Path:       "/engine.io",
		Transports: []string{"websocket"},
	})

	// 9. Server supporting server-initiated close & reconnect.
	srvClose := engineio.NewServer(engineio.Config{
		Path:         "/engine.io",
		PingInterval: 15 * time.Second,
		PingTimeout:  10 * time.Second,
	})
	srvClose.OnConnection = func(sock *engineio.Socket) {
		sock.SetOnMessage(func(msg engineio.Message) {
			if !msg.IsBinary {
				switch string(msg.Data) {
				case "cmd:close-orderly":
					go func() {
						sock.SendText("goodbye-orderly", engineio.SendOptions{})
						sock.Close(false)
					}()
					return
				case "cmd:close-force":
					go sock.Close(true)
					return
				}
				sock.SendText(string(msg.Data))
			} else {
				sock.SendBinary(msg.Data)
			}
		})
	}
	tsClose := httptest.NewServer(srvClose)
	t.Cleanup(func() {
		tsClose.Close()
		_ = srvClose.Close()
	})

	info := eioServerInfo{
		EchoURL:             tsEcho.URL,
		EchoPath:            "/engine.io",
		SmallBufURL:         tsSmallBuf.URL,
		RejectAllowURL:      tsRejectAllow.URL,
		RejectMWURL:         tsRejectMW.URL,
		CompressedURL:       tsCompressed.URL,
		CustomOptsURL:       tsCustomOpts.URL,
		CustomOptsPath:      "/custom-eio",
		NoUpgradesURL:       tsNoUpgrades.URL,
		CloseServerURL:      tsClose.URL,
		AllowPollingOnlyURL: tsWSOnly.URL,
	}
	raw, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}

	script := jsHarnessDir(t) + "/eio_client_interop.mjs"
	runNodeScript(t, script, string(raw))
}
