package config

import (
	"testing"
	"time"
)

func TestStateStoreUpsertAndValidation(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStateStore(dir, "twidge/_sys")
	if err != nil {
		t.Fatalf("NewStateStore: %v", err)
	}

	rec1 := AccountRecord{
		Name:      "streamer",
		BaseTopic: "/twidge/streamer/",
		Enabled:   true,
		Channels:  []ChannelTarget{{ID: "1", Login: "streamer"}},
		Token: TokenData{
			AccessToken: "tok1",
			ExpiresAt:   time.Now().Add(time.Hour),
			UserID:      "1",
			Login:       "streamer",
			Scopes:      []string{"user:read:chat"},
		},
	}
	if err := store.Upsert(rec1); err != nil {
		t.Fatalf("Upsert rec1: %v", err)
	}

	got, ok := store.Get("streamer")
	if !ok || got.BaseTopic != "twidge/streamer" {
		t.Fatalf("unexpected stored record: ok=%v got=%+v", ok, got)
	}

	// Duplicate base_topic must fail.
	err = store.Upsert(AccountRecord{Name: "bot", BaseTopic: "twidge/streamer", Enabled: true})
	if err == nil {
		t.Fatal("expected duplicate base_topic error")
	}

	// Wildcard or system topic conflict must fail.
	if err := store.Upsert(AccountRecord{Name: "bad1", BaseTopic: "twidge/+", Enabled: true}); err == nil {
		t.Fatal("expected wildcard error")
	}
	if err := store.Upsert(AccountRecord{Name: "bad2", BaseTopic: "twidge/_sys", Enabled: true}); err == nil {
		t.Fatal("expected sys topic conflict error")
	}

	// Reload from disk.
	reloaded, err := NewStateStore(dir, "twidge/_sys")
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(reloaded.List()) != 1 {
		t.Fatalf("expected 1 account after reload, got %d", len(reloaded.List()))
	}

	if err := reloaded.SetTwitchApp("cid-123", "sec-456"); err != nil {
		t.Fatalf("SetTwitchApp: %v", err)
	}
	reloaded2, err := NewStateStore(dir, "twidge/_sys")
	if err != nil {
		t.Fatalf("reload2: %v", err)
	}
	cid, sec := reloaded2.GetTwitchApp()
	if cid != "cid-123" || sec != "sec-456" {
		t.Fatalf("expected cid-123/sec-456, got %q/%q", cid, sec)
	}
}
