package account

import (
	"testing"

	"twidge/internal/config"
)

func TestBuildServiceManifestNormalizedFieldsAndCommands(t *testing.T) {
	store, err := config.NewStateStore(t.TempDir(), "twidge/_sys")
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	err = store.Upsert(config.AccountRecord{
		Name:      "jvpeek",
		BaseTopic: "twidge/jvpeek",
		Enabled:   true,
		Token: config.TokenData{
			UserID: "549112855",
			Login:  "jvpeek",
			Scopes: []string{"user:read:chat", "user:write:chat", "moderator:read:followers"},
		},
	})
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}

	sup := NewSupervisor(config.Config{SysTopic: "twidge/_sys"}, store, nil, nil)
	m := sup.BuildServiceManifest()
	if m.Service != "twidge" {
		t.Fatalf("unexpected service: %s", m.Service)
	}

	var foundChat, foundFollow, foundSend bool
	for _, out := range m.Outputs {
		if out.Topic == "twidge/jvpeek/events/channel.chat.message" {
			foundChat = true
			hasNormUser := false
			for _, f := range out.Fields {
				if f.Path == "user.display_name" {
					hasNormUser = true
				}
			}
			if !hasNormUser {
				t.Fatalf("expected normalized dot-path user.display_name in chat manifest, got %+v", out.Fields)
			}
		}
		if out.Topic == "twidge/jvpeek/events/channel.follow" && out.Available {
			foundFollow = true
		}
	}
	for _, in := range m.Inputs {
		if in.Topic == "twidge/jvpeek/cmd/chat/send" && in.Available {
			foundSend = true
		}
	}
	if !foundChat || !foundFollow || !foundSend {
		t.Fatalf("missing manifest items: chat=%v follow=%v send=%v", foundChat, foundFollow, foundSend)
	}
}
