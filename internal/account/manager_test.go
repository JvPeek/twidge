package account

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"twidge/internal/config"
	"twidge/internal/mqtt"
)

type fakePub struct {
	mu       sync.Mutex
	messages map[string][]byte
}

func newFakePub() *fakePub {
	return &fakePub{messages: make(map[string][]byte)}
}

func (f *fakePub) PublishJSON(topic string, _ bool, v any) error {
	b, _ := json.Marshal(v)
	f.mu.Lock()
	f.messages[topic] = b
	f.mu.Unlock()
	return nil
}

func (f *fakePub) Subscribe(_ string, _ mqtt.MessageHandler) error { return nil }
func (f *fakePub) Unsubscribe(_ string) error                      { return nil }
func (f *fakePub) IsConnected() bool                               { return true }

func TestInsufficientPermissionsGuard(t *testing.T) {
	store, err := config.NewStateStore(t.TempDir(), "twidge/_sys")
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}
	rec := config.AccountRecord{
		Name:      "bot",
		BaseTopic: "twidge/bot",
		Enabled:   true,
		Token: config.TokenData{
			AccessToken: "tok",
			ExpiresAt:   time.Now().Add(time.Hour),
			UserID:      "999",
			Login:       "mybot",
			Scopes:      []string{"user:read:chat"}, // lacks channel:manage:broadcast
		},
	}
	pub := newFakePub()
	mgr := newManager(config.Config{SysTopic: "twidge/_sys"}, store, nil, pub, rec, nil)

	mgr.handleCommand("twidge/bot/cmd/channel/update", []byte(`{"title":"new title","request_id":"req-1"}`))

	pub.mu.Lock()
	errBytes := pub.messages["twidge/bot/error"]
	respBytes := pub.messages["twidge/bot/resp/req-1"]
	pub.mu.Unlock()

	if len(errBytes) == 0 || len(respBytes) == 0 {
		t.Fatalf("expected error and resp messages, got err=%q resp=%q", string(errBytes), string(respBytes))
	}

	var parsed map[string]any
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		t.Fatalf("unmarshal resp: %v", err)
	}
	if parsed["code"] != "insufficient_permissions" {
		t.Fatalf("expected insufficient_permissions, got %v", parsed["code"])
	}
}

func TestSettingsUpdateDoesNotLeakSecret(t *testing.T) {
	store, err := config.NewStateStore(t.TempDir(), "twidge/_sys")
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}
	pub := newFakePub()
	sup := NewSupervisor(config.Config{SysTopic: "twidge/_sys"}, store, nil, pub)

	sup.handleSysCommand("twidge/_sys/cmd/settings/update", []byte(`{"client_id":"cid-abc","client_secret":"super-secret","request_id":"s-1"}`))

	pub.mu.Lock()
	settingsBytes := pub.messages["twidge/_sys/settings"]
	respBytes := pub.messages["twidge/_sys/resp/s-1"]
	pub.mu.Unlock()

	if len(settingsBytes) == 0 || len(respBytes) == 0 {
		t.Fatalf("expected settings and resp messages")
	}
	if string(settingsBytes) == "" || string(respBytes) == "" {
		t.Fatal("empty messages")
	}
	if contains(string(settingsBytes), "super-secret") || contains(string(respBytes), "super-secret") {
		t.Fatal("client_secret leaked to MQTT!")
	}
	cid, sec := store.GetTwitchApp()
	if cid != "cid-abc" || sec != "super-secret" {
		t.Fatalf("expected stored creds, got %q / %q", cid, sec)
	}
}

func TestEmulateChatEventPublishesEventNotLog(t *testing.T) {
	store, err := config.NewStateStore(t.TempDir(), "twidge/_sys")
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}
	rec := config.AccountRecord{
		Name:      "bot",
		BaseTopic: "twidge/bot",
		Enabled:   true,
		Token: config.TokenData{
			UserID: "100",
			Login:  "streamer",
		},
	}
	pub := newFakePub()
	mgr := newManager(config.Config{SysTopic: "twidge/_sys"}, store, nil, pub, rec, nil)
	mgr.EmulateEvent("channel.chat.message", []byte(`{"broadcaster_user_id":"100","broadcaster_user_login":"streamer","chatter_user_id":"200","chatter_user_login":"viewer","message_id":"m1","message":{"text":"hi"}}`))

	pub.mu.Lock()
	evTopic := pub.messages["twidge/bot/events/channel.chat.message"]
	chatTopic := pub.messages["twidge/bot/chat/message"]
	logTopic := pub.messages["twidge/bot/logs"]
	pub.mu.Unlock()

	if len(evTopic) == 0 || len(chatTopic) == 0 {
		t.Fatalf("expected both events/channel.chat.message and chat/message, got ev=%q chat=%q", string(evTopic), string(chatTopic))
	}
	if len(logTopic) != 0 {
		t.Fatalf("chat event must not be published to logs, got %q", string(logTopic))
	}
	if len(mgr.eventHistory.Recent(10)) != 1 {
		t.Fatalf("expected 1 event in eventHistory")
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || indexString(s, sub) >= 0)
}

func indexString(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
