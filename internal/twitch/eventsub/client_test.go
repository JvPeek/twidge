package eventsub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"twidge/internal/config"
)

type mockCreator struct {
	mu   sync.Mutex
	subs []string
}

func (m *mockCreator) CreateEventSubSubscription(_ context.Context, subType, _ string, _ map[string]string, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subs = append(m.subs, subType)
	return "sub-" + subType, nil
}

func (m *mockCreator) DeleteEventSubSubscription(_ context.Context, _ string) error {
	return nil
}

func TestEventSubWelcomeAndNotification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		welcome := `{"metadata":{"message_id":"1","message_type":"session_welcome","message_timestamp":"2026-01-01T00:00:00Z"},"payload":{"session":{"id":"sess-1","status":"connected","keepalive_timeout_seconds":10}}}`
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(welcome))

		notif := `{"metadata":{"message_id":"2","message_type":"notification","message_timestamp":"2026-01-01T00:00:01Z","subscription_type":"channel.chat.message"},"payload":{"subscription":{"id":"s1","type":"channel.chat.message"},"event":{"message":{"text":"hi mqtt"}}}}`
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(notif))

		<-r.Context().Done()
	}))
	defer srv.Close()

	creator := &mockCreator{}
	gotEvent := make(chan string, 1)
	client := NewClient(creator, func(subType string, _ json.RawMessage, event json.RawMessage) {
		gotEvent <- subType + ":" + string(event)
	}, nil, nil)
	client.SetWSURL("ws" + strings.TrimPrefix(srv.URL, "http"))
	client.UpdateTarget("u1", []string{"user:read:chat"}, []config.ChannelTarget{{ID: "u1", Login: "me"}})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go client.Run(ctx)

	select {
	case ev := <-gotEvent:
		if !strings.Contains(ev, "channel.chat.message") || !strings.Contains(ev, "hi mqtt") {
			t.Fatalf("unexpected event: %s", ev)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for EventSub notification")
	}
}
