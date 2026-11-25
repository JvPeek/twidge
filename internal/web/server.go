package web

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"twidge/internal/account"
	"twidge/internal/auth"
	"twidge/internal/config"
)

//go:embed static/*
var staticFS embed.FS

// Server serves the embedded WebUI, OAuth routes, and /mqtt WebSocket-to-TCP proxy.
type Server struct {
	cfg        config.Config
	oauth      *auth.Manager
	supervisor *account.Supervisor
	mqttTarget string
	httpServer *http.Server

	addrMu      sync.RWMutex
	cachedAddr  string
	addrExpires time.Time
}

// NewServer creates the HTTP/WebSocket server.
func NewServer(cfg config.Config, oauth *auth.Manager, sup *account.Supervisor) (*Server, error) {
	target, err := parseMQTTTarget(cfg.MQTTURL)
	if err != nil {
		return nil, err
	}

	s := &Server{
		cfg:        cfg,
		oauth:      oauth,
		supervisor: sup,
		mqttTarget: target,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/mqtt", s.handleMQTTProxy)
	mux.HandleFunc("/auth/start", s.handleAuthStart)
	mux.HandleFunc("/auth/callback", s.handleAuthCallback)
	mux.HandleFunc("/config.js", s.handleConfigJS)

	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, err
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))

	s.httpServer = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

// Start runs the HTTP server until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		log.Printf("[web] listening on %s (public URL %s)", s.cfg.HTTPAddr, s.cfg.PublicURL)
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return s.httpServer.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (s *Server) handleConfigJS(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	payload, _ := json.Marshal(map[string]string{
		"sysTopic":    s.cfg.SysTopic,
		"redirectURI": s.oauth.RedirectURI(),
	})
	_, _ = fmt.Fprintf(w, "window.TWIDGE_CONFIG = %s;\n", payload)
}

func (s *Server) handleAuthStart(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	accountName := q.Get("account")
	baseTopic := q.Get("base_topic")
	preset := q.Get("preset")
	custom := q.Get("scopes")

	authURL, err := s.oauth.StartAuthURL(accountName, baseTopic, preset, custom)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	http.Redirect(w, r, authURL, http.StatusFound)
}

func (s *Server) handleAuthCallback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if errMsg := q.Get("error_description"); errMsg != "" {
		http.Error(w, "Twitch OAuth error: "+errMsg, http.StatusBadRequest)
		return
	}
	code := q.Get("code")
	state := q.Get("state")
	if code == "" || state == "" {
		http.Error(w, "missing code or state", http.StatusBadRequest)
		return
	}

	res, err := s.oauth.HandleCallback(r.Context(), code, state)
	if err != nil {
		http.Error(w, "OAuth failed: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.supervisor.UpsertFromOAuth(res); err != nil {
		http.Error(w, "Save account failed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	http.Redirect(w, r, "/?connected="+url.QueryEscape(res.AccountName), http.StatusFound)
}

// handleMQTTProxy transparently bridges WebSocket binary frames to the configured MQTT TCP broker.
func (s *Server) handleMQTTProxy(w http.ResponseWriter, r *http.Request) {
	// Dial TCP broker concurrently while completing the WebSocket handshake.
	type dialRes struct {
		conn net.Conn
		err  error
	}
	dialCh := make(chan dialRes, 1)
	go func() {
		addr := s.resolveMQTTAddr()
		c, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err == nil {
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
		}
		dialCh <- dialRes{conn: c, err: err}
	}()

	wsConn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{"mqtt", "mqttv3.1"},
		InsecureSkipVerify: true,
	})
	if err != nil {
		go func() {
			if res := <-dialCh; res.conn != nil {
				_ = res.conn.Close()
			}
		}()
		return
	}
	defer wsConn.CloseNow()

	res := <-dialCh
	if res.err != nil {
		_ = wsConn.Close(websocket.StatusInternalError, "mqtt broker unreachable")
		return
	}
	tcpConn := res.conn
	defer tcpConn.Close()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// WS -> TCP
	go func() {
		defer cancel()
		for {
			msgType, data, err := wsConn.Read(ctx)
			if err != nil {
				return
			}
			if msgType != websocket.MessageBinary && msgType != websocket.MessageText {
				continue
			}
			if _, err := tcpConn.Write(data); err != nil {
				return
			}
		}
	}()

	// TCP -> WS
	buf := make([]byte, 32*1024)
	for {
		n, err := tcpConn.Read(buf)
		if n > 0 {
			if werr := wsConn.Write(ctx, websocket.MessageBinary, buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				_ = wsConn.Close(websocket.StatusNormalClosure, "tcp closed")
			}
			return
		}
	}
}

func (s *Server) resolveMQTTAddr() string {
	s.addrMu.RLock()
	if s.cachedAddr != "" && time.Now().Before(s.addrExpires) {
		addr := s.cachedAddr
		s.addrMu.RUnlock()
		return addr
	}
	s.addrMu.RUnlock()

	host, port, err := net.SplitHostPort(s.mqttTarget)
	if err != nil {
		return s.mqttTarget
	}
	ips, err := net.LookupHost(host)
	if err != nil || len(ips) == 0 {
		return s.mqttTarget
	}
	// Prefer IPv4 address first to avoid slow IPv6 fallback in container networks.
	chosen := ips[0]
	for _, ip := range ips {
		if parsed := net.ParseIP(ip); parsed != nil && parsed.To4() != nil {
			chosen = ip
			break
		}
	}
	resolved := net.JoinHostPort(chosen, port)
	s.addrMu.Lock()
	s.cachedAddr = resolved
	s.addrExpires = time.Now().Add(60 * time.Second)
	s.addrMu.Unlock()
	return resolved
}

func parseMQTTTarget(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		if strings.Contains(raw, ":") && !strings.Contains(raw, "://") {
			return raw, nil
		}
		return "", fmt.Errorf("invalid TWIDGE_MQTT_URL %q", raw)
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = "1883"
	}
	return net.JoinHostPort(host, port), nil
}
