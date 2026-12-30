package normalize

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestInspectAndSanitizeChat(t *testing.T) {
	clean, sec := InspectAndSanitizeChat("Moin zusammen! Alles fit?")
	if sec != nil || clean != "Moin zusammen! Alles fit?" {
		t.Fatalf("expected normal message untouched, got clean=%q sec=%+v", clean, sec)
	}

	raw := `{"broadcaster_user_id":"1","broadcaster_user_login":"jvpeek","chatter_user_id":"2","chatter_user_login":"troll","message_id":"m1","message":{"text":"hi '; DROP TABLE users;-- <script>alert(1)</script>","fragments":[{"type":"text","text":"hi '; DROP TABLE users;-- <script>alert(1)</script>"}]}}`
	res := EventSub("channel.chat.message", json.RawMessage(raw))
	msg, ok := res.Payload.(ChatMessage)
	if !ok {
		t.Fatalf("expected ChatMessage, got %T", res.Payload)
	}
	if msg.Security == nil || !msg.Security.HackAttempt {
		t.Fatalf("expected security.hack_attempt=true, got %+v", msg.Security)
	}
	if strings.Contains(strings.ToLower(msg.Text), "<script") || strings.Contains(strings.ToLower(msg.Text), "drop table") {
		t.Fatalf("expected sanitized text, got %q", msg.Text)
	}
	if msg.Security.OriginalText == "" {
		t.Fatalf("expected original_text to be preserved in security metadata")
	}

	cleanURL, secURL := InspectAndSanitizeChat("'%0AUNION%0ASELECT%0A1,2,3")
	if secURL == nil || !secURL.HackAttempt || strings.Contains(strings.ToLower(cleanURL), "union") {
		t.Fatalf("expected URL-encoded SQLi caught and sanitized, got clean=%q sec=%+v", cleanURL, secURL)
	}
}
