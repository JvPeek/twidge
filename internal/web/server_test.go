package web

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"twidge/internal/config"
)

func TestMQTTWebSocketProxy(t *testing.T) {
	// Start local TCP echo server simulating an MQTT broker socket.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()

	srv, err := NewServer(config.Config{
		HTTPAddr:  ":0",
		PublicURL: "http://localhost:7342",
		SysTopic:  "twidge/_sys",
		MQTTURL:   "tcp://" + ln.Addr().String(),
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ts := httptest.NewServer(http.HandlerFunc(srv.handleMQTTProxy))
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	wsConn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{"mqtt"}})
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer wsConn.CloseNow()

	want := []byte{0x10, 0x0c, 0x00, 0x04, 'M', 'Q', 'T', 'T'}
	if err := wsConn.Write(ctx, websocket.MessageBinary, want); err != nil {
		t.Fatalf("write ws: %v", err)
	}

	_, got, err := wsConn.Read(ctx)
	if err != nil {
		t.Fatalf("read ws: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("expected %x, got %x", want, got)
	}
}
