package normalize

import (
	"encoding/json"
	"testing"
)

func TestNormalizeChatMessage(t *testing.T) {
	raw := json.RawMessage(`{
		"broadcaster_user_id": "100",
		"broadcaster_user_login": "streamer",
		"broadcaster_user_name": "Streamer",
		"chatter_user_id": "200",
		"chatter_user_login": "viewer",
		"chatter_user_name": "Viewer",
		"message_id": "msg-1",
		"color": "#9146FF",
		"message": {"text": "hello world"},
		"badges": [{"set_id": "subscriber", "id": "12"}],
		"cheer": {"bits": 100}
	}`)

	res := EventSub("channel.chat.message", raw)
	if res.Subtopic != "chat/message" {
		t.Fatalf("expected chat/message, got %s", res.Subtopic)
	}
	msg, ok := res.Payload.(ChatMessage)
	if !ok {
		t.Fatalf("expected ChatMessage, got %T", res.Payload)
	}
	if msg.User.Login != "viewer" || msg.Text != "hello world" || msg.Bits != 100 || msg.Color != "#9146FF" {
		t.Fatalf("unexpected normalized message: %+v", msg)
	}
}

func TestNormalizeFollowEvent(t *testing.T) {
	raw := json.RawMessage(`{"user_id":"300","user_login":"newfan","broadcaster_user_id":"100"}`)
	res := EventSub("channel.follow", raw)
	if res.Subtopic != "events/channel.follow" {
		t.Fatalf("expected events/channel.follow, got %s", res.Subtopic)
	}
}
