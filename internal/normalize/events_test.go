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
	if len(msg.Fragments) != 0 || len(msg.Emotes) != 0 {
		t.Fatalf("expected empty fragments and emotes when omitted, got fragments=%+v emotes=%+v", msg.Fragments, msg.Emotes)
	}
}

func TestNormalizeChatMessageFragmentsAndEmotes(t *testing.T) {
	raw := json.RawMessage(`{
		"broadcaster_user_id": "549112855",
		"broadcaster_user_login": "jvpeek",
		"broadcaster_user_name": "JvPeek",
		"chatter_user_id": "236190869",
		"chatter_user_login": "zermalmerdoc",
		"chatter_user_name": "ZermalmerDoc",
		"message_id": "d8f94e24-6af3-48c4-961d-34aaf50e362d",
		"color": "#00FF7F",
		"message": {
			"text": "hi thedel34Alarm @jvpeek thedel34Alarm Cheer100",
			"fragments": [
				{"type": "text", "text": "hi "},
				{
					"type": "emote",
					"text": "thedel34Alarm",
					"emote": {
						"id": "emotesv2_abc123",
						"emote_set_id": "set_1",
						"owner_id": "999",
						"format": ["static", "animated"]
					}
				},
				{"type": "text", "text": " "},
				{
					"type": "mention",
					"text": "@jvpeek",
					"mention": {"user_id": "549112855", "user_login": "jvpeek", "user_name": "JvPeek"}
				},
				{"type": "text", "text": " "},
				{
					"type": "emote",
					"text": "thedel34Alarm",
					"emote": {
						"id": "emotesv2_abc123",
						"emote_set_id": "set_1",
						"owner_id": "999",
						"format": ["static", "animated"]
					}
				},
				{"type": "text", "text": " "},
				{
					"type": "cheermote",
					"text": "Cheer100",
					"cheermote": {"prefix": "Cheer", "bits": 100, "tier": 100}
				}
			]
		},
		"badges": [{"set_id": "moments", "id": "2"}],
		"cheer": {"bits": 100}
	}`)

	res := EventSub("channel.chat.message", raw)
	msg, ok := res.Payload.(ChatMessage)
	if !ok {
		t.Fatalf("expected ChatMessage, got %T", res.Payload)
	}
	if len(msg.Fragments) != 8 {
		t.Fatalf("expected 8 fragments, got %d", len(msg.Fragments))
	}
	if msg.Fragments[1].Emote == nil || msg.Fragments[1].Emote.ID != "emotesv2_abc123" {
		t.Fatalf("expected emote fragment metadata, got %+v", msg.Fragments[1])
	}
	if msg.Fragments[3].Mention == nil || msg.Fragments[3].Mention.UserLogin != "jvpeek" {
		t.Fatalf("expected mention fragment metadata, got %+v", msg.Fragments[3])
	}
	if msg.Fragments[7].Cheermote == nil || msg.Fragments[7].Cheermote.Bits != 100 {
		t.Fatalf("expected cheermote fragment metadata, got %+v", msg.Fragments[7])
	}
	if len(msg.Emotes) != 1 {
		t.Fatalf("expected 1 deduplicated emote, got %d: %+v", len(msg.Emotes), msg.Emotes)
	}
	em := msg.Emotes[0]
	if em.ID != "emotesv2_abc123" || em.Name != "thedel34Alarm" || em.EmoteSetID != "set_1" || em.OwnerID != "999" || len(em.Format) != 2 {
		t.Fatalf("unexpected ChatEmote: %+v", em)
	}
}

func TestNormalizeFollowEvent(t *testing.T) {
	raw := json.RawMessage(`{"user_id":"300","user_login":"newfan","broadcaster_user_id":"100"}`)
	res := EventSub("channel.follow", raw)
	if res.Subtopic != "events/channel.follow" {
		t.Fatalf("expected events/channel.follow, got %s", res.Subtopic)
	}
}
