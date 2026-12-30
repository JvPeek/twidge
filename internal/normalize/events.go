package normalize

import (
	"encoding/json"
	"time"
)

// UserInfo is a unified Twitch user identity across normalized events.
type UserInfo struct {
	ID          string `json:"id"`
	Login       string `json:"login"`
	DisplayName string `json:"display_name,omitempty"`
}

// ChatBadge represents a chat badge in normalized chat messages.
type ChatBadge struct {
	SetID string `json:"set_id"`
	ID    string `json:"id"`
	Info  string `json:"info,omitempty"`
}

// ChatCheermote holds cheermote metadata on a chat message fragment.
type ChatCheermote struct {
	Prefix string `json:"prefix"`
	Bits   int    `json:"bits"`
	Tier   int    `json:"tier"`
}

// ChatFragmentEmote holds emote metadata on a chat message fragment.
type ChatFragmentEmote struct {
	ID         string   `json:"id"`
	EmoteSetID string   `json:"emote_set_id,omitempty"`
	OwnerID    string   `json:"owner_id,omitempty"`
	Format     []string `json:"format,omitempty"`
}

// ChatMention holds mentioned user metadata on a chat message fragment.
type ChatMention struct {
	UserID    string `json:"user_id"`
	UserLogin string `json:"user_login"`
	UserName  string `json:"user_name,omitempty"`
}

// ChatFragment represents a single ordered segment of a Twitch chat message.
type ChatFragment struct {
	Type      string             `json:"type"`
	Text      string             `json:"text"`
	Cheermote *ChatCheermote     `json:"cheermote,omitempty"`
	Emote     *ChatFragmentEmote `json:"emote,omitempty"`
	Mention   *ChatMention       `json:"mention,omitempty"`
}

// ChatEmote summarizes a unique emote used in a normalized chat message.
type ChatEmote struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	EmoteSetID string   `json:"emote_set_id,omitempty"`
	OwnerID    string   `json:"owner_id,omitempty"`
	Format     []string `json:"format,omitempty"`
}

// ChatMessage is the normalized MQTT payload for <base_topic>/chat/message.
type ChatMessage struct {
	ID        string         `json:"id"`
	Channel   UserInfo       `json:"channel"`
	User      UserInfo       `json:"user"`
	Text      string         `json:"text"`
	Fragments []ChatFragment `json:"fragments,omitempty"`
	Emotes    []ChatEmote    `json:"emotes,omitempty"`
	Color     string         `json:"color,omitempty"`
	Badges    []ChatBadge    `json:"badges,omitempty"`
	Bits      int            `json:"bits,omitempty"`
	ReplyTo   *ReplyInfo     `json:"reply,omitempty"`
	Security  *SecurityInfo  `json:"security,omitempty"`
	Bot       *BotInfo       `json:"bot,omitempty"`
	Timestamp string         `json:"timestamp"`
}

// ReplyInfo holds parent message metadata for chat replies.
type ReplyInfo struct {
	ParentMessageID string   `json:"parent_message_id"`
	ParentUser      UserInfo `json:"parent_user"`
	ParentText      string   `json:"parent_text,omitempty"`
}

// NormalizedResult holds the relative MQTT subtopic and JSON payload for an EventSub event.
type NormalizedResult struct {
	Subtopic string
	Payload  any
}

// EventSub converts a Twitch EventSub event into a clean MQTT subtopic and normalized payload.
func EventSub(subType string, rawEvent json.RawMessage) NormalizedResult {
	switch subType {
	case "channel.chat.message":
		return NormalizedResult{Subtopic: "chat/message", Payload: normalizeChatMessage(rawEvent)}
	case "channel.chat.notification":
		return NormalizedResult{Subtopic: "chat/notification", Payload: passthroughWithType(subType, rawEvent)}
	case "channel.chat.message_delete":
		return NormalizedResult{Subtopic: "chat/delete", Payload: passthroughWithType(subType, rawEvent)}
	case "channel.chat.clear", "channel.chat.clear_user_messages":
		return NormalizedResult{Subtopic: "chat/clear", Payload: passthroughWithType(subType, rawEvent)}
	default:
		return NormalizedResult{Subtopic: "events/" + subType, Payload: passthroughWithType(subType, rawEvent)}
	}
}

func normalizeChatMessage(raw json.RawMessage) ChatMessage {
	var ev struct {
		BroadcasterUserID    string `json:"broadcaster_user_id"`
		BroadcasterUserLogin string `json:"broadcaster_user_login"`
		BroadcasterUserName  string `json:"broadcaster_user_name"`
		ChatterUserID        string `json:"chatter_user_id"`
		ChatterUserLogin     string `json:"chatter_user_login"`
		ChatterUserName      string `json:"chatter_user_name"`
		MessageID            string `json:"message_id"`
		Color                string `json:"color"`
		Message              struct {
			Text      string         `json:"text"`
			Fragments []ChatFragment `json:"fragments"`
		} `json:"message"`
		Badges []ChatBadge `json:"badges"`
		Cheer  *struct {
			Bits int `json:"bits"`
		} `json:"cheer"`
		Reply *struct {
			ParentMessageID   string `json:"parent_message_id"`
			ParentMessageBody string `json:"parent_message_body"`
			ParentUserID      string `json:"parent_user_id"`
			ParentUserLogin   string `json:"parent_user_login"`
			ParentUserName    string `json:"parent_user_name"`
		} `json:"reply"`
	}
	_ = json.Unmarshal(raw, &ev)

	cleanText, sec := InspectAndSanitizeChat(ev.Message.Text)
	frags := ev.Message.Fragments
	if sec != nil && len(frags) > 0 {
		sanitized := make([]ChatFragment, len(frags))
		copy(sanitized, frags)
		for i := range sanitized {
			if sanitized[i].Type == "text" {
				sanitized[i].Text = sanitizeText(sanitized[i].Text)
			}
		}
		frags = sanitized
	}

	msg := ChatMessage{
		ID: ev.MessageID,
		Channel: UserInfo{
			ID:          ev.BroadcasterUserID,
			Login:       ev.BroadcasterUserLogin,
			DisplayName: ev.BroadcasterUserName,
		},
		User: UserInfo{
			ID:          ev.ChatterUserID,
			Login:       ev.ChatterUserLogin,
			DisplayName: ev.ChatterUserName,
		},
		Text:      cleanText,
		Fragments: frags,
		Emotes:    extractChatEmotes(ev.Message.Fragments),
		Color:     ev.Color,
		Badges:    ev.Badges,
		Security:  sec,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	if ev.Cheer != nil {
		msg.Bits = ev.Cheer.Bits
	}
	if ev.Reply != nil {
		msg.ReplyTo = &ReplyInfo{
			ParentMessageID: ev.Reply.ParentMessageID,
			ParentText:      ev.Reply.ParentMessageBody,
			ParentUser: UserInfo{
				ID:          ev.Reply.ParentUserID,
				Login:       ev.Reply.ParentUserLogin,
				DisplayName: ev.Reply.ParentUserName,
			},
		}
	}
	return msg
}

func extractChatEmotes(fragments []ChatFragment) []ChatEmote {
	if len(fragments) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var emotes []ChatEmote
	for _, f := range fragments {
		if f.Type != "emote" || f.Emote == nil {
			continue
		}
		key := f.Emote.ID + "\x00" + f.Text
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		emotes = append(emotes, ChatEmote{
			ID:         f.Emote.ID,
			Name:       f.Text,
			EmoteSetID: f.Emote.EmoteSetID,
			OwnerID:    f.Emote.OwnerID,
			Format:     f.Emote.Format,
		})
	}
	return emotes
}

func passthroughWithType(subType string, raw json.RawMessage) map[string]any {
	m := make(map[string]any)
	_ = json.Unmarshal(raw, &m)
	m["_type"] = subType
	if _, ok := m["timestamp"]; !ok {
		m["timestamp"] = time.Now().UTC().Format(time.RFC3339)
	}
	return m
}
