package engineio_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func ExampleServer() {
	srv := engineio.NewServer(engineio.Config{
		Path:              "/engine.io",
		MaxHTTPBufferSize: 1_000_000,
	})
	defer srv.Close()

	srv.OnConnection = func(sock *engineio.Socket) {
		sock.SetOnMessage(func(msg engineio.Message) {
			if msg.IsBinary {
				sock.SendBinary(msg.Data)
			} else {
				sock.SendText("echo: " + string(msg.Data))
			}
		})
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Open an Engine.IO v4 HTTP long-polling session.
	openResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		panic(err)
	}
	openBody, _ := io.ReadAll(openResp.Body)
	openResp.Body.Close()

	pkts, err := engineio.DecodePayload(string(openBody))
	if err != nil || len(pkts) == 0 || pkts[0].Type != engineio.PacketOpen {
		panic("expected Engine.IO open packet")
	}
	var open engineio.OpenPayload
	if err := json.Unmarshal(pkts[0].Data, &open); err != nil {
		panic(err)
	}

	// 2. Send a plain-text Engine.IO packet ("4hello") and read back the echoed packet.
	postResp, err := http.Post(
		ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID,
		"text/plain",
		strings.NewReader("4hello"),
	)
	if err != nil {
		panic(err)
	}
	_, _ = io.ReadAll(postResp.Body)
	postResp.Body.Close()

	pollResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		panic(err)
	}
	pollBody, _ := io.ReadAll(pollResp.Body)
	pollResp.Body.Close()

	fmt.Printf("protocol=%d upgrades=%v reply=%s\n", engineio.Protocol, open.Upgrades, string(pollBody))
	// Output: protocol=4 upgrades=[websocket] reply=4echo: hello
}

func ExampleServer_netHTTP() {
	srv := engineio.NewServer(engineio.Config{Path: "/engine.io"})
	defer srv.Close()

	srv.OnConnection = func(sock *engineio.Socket) {
		sock.SetOnMessage(func(msg engineio.Message) {
			if !msg.IsBinary {
				sock.SendText(string(msg.Data))
			}
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("/engine.io", srv)
	mux.Handle("/engine.io/", srv)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		panic(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	fmt.Printf("health=%s path=%s\n", string(body), srv.Path())
	// Output: health=ok path=/engine.io/
}
