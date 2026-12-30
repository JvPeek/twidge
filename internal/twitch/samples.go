package twitch

import "encoding/json"

// SampleEventPayload returns a realistic EventSub event JSON object for emulation and docs.
func SampleEventPayload(subType, broadcasterID, broadcasterLogin string) json.RawMessage {
	if broadcasterID == "" {
		broadcasterID = "123456"
	}
	if broadcasterLogin == "" {
		broadcasterLogin = "streamer"
	}

	base := map[string]any{
		"broadcaster_user_id":    broadcasterID,
		"broadcaster_user_login": broadcasterLogin,
		"broadcaster_user_name":  broadcasterLogin,
	}

	switch subType {
	case "channel.chat.message":
		base["chatter_user_id"] = "987654"
		base["chatter_user_login"] = "emulated_viewer"
		base["chatter_user_name"] = "EmulatedViewer"
		base["message_id"] = "emu-msg-001"
		base["color"] = "#9146FF"
		base["message"] = map[string]any{
			"text": "Hello from the twidge emulator! Kappa",
			"fragments": []map[string]any{
				{"type": "text", "text": "Hello from the twidge emulator! "},
				{
					"type": "emote",
					"text": "Kappa",
					"emote": map[string]any{
						"id":           "25",
						"emote_set_id": "0",
						"format":       []string{"static"},
					},
				},
			},
		}
		base["badges"] = []map[string]any{{"set_id": "subscriber", "id": "12"}}
	case "channel.chat.notification":
		base["chatter_user_id"] = "987654"
		base["chatter_user_login"] = "emulated_viewer"
		base["chatter_user_name"] = "EmulatedViewer"
		base["notice_type"] = "sub"
		base["system_message"] = "EmulatedViewer subscribed at Tier 1!"
	case "channel.chat.message_delete":
		base["target_user_id"] = "987654"
		base["target_user_login"] = "emulated_viewer"
		base["message_id"] = "emu-msg-001"
	case "channel.chat.clear":
		// only broadcaster fields
	case "channel.chat.clear_user_messages":
		base["target_user_id"] = "987654"
		base["target_user_login"] = "emulated_viewer"
	case "stream.online":
		base["id"] = "emu-stream-1"
		base["type"] = "live"
		base["started_at"] = "2026-01-01T12:00:00Z"
	case "stream.offline":
		// only broadcaster fields
	case "channel.update":
		base["title"] = "Emulated Stream Title"
		base["language"] = "en"
		base["category_id"] = "509658"
		base["category_name"] = "Just Chatting"
	case "channel.follow":
		base["user_id"] = "987654"
		base["user_login"] = "new_follower"
		base["user_name"] = "NewFollower"
		base["followed_at"] = "2026-01-01T12:00:00Z"
	case "channel.subscribe", "channel.subscription.end":
		base["user_id"] = "987654"
		base["user_login"] = "new_sub"
		base["user_name"] = "NewSub"
		base["tier"] = "1000"
		base["is_gift"] = false
	case "channel.subscription.gift":
		base["user_id"] = "987654"
		base["user_login"] = "gifter"
		base["user_name"] = "Gifter"
		base["total"] = 5
		base["tier"] = "1000"
		base["is_anonymous"] = false
	case "channel.subscription.message":
		base["user_id"] = "987654"
		base["user_login"] = "resub_user"
		base["user_name"] = "ResubUser"
		base["tier"] = "1000"
		base["cumulative_months"] = 12
		base["message"] = map[string]any{"text": "Happy 1 year!"}
	case "channel.cheer":
		base["user_id"] = "987654"
		base["user_login"] = "cheerer"
		base["user_name"] = "Cheerer"
		base["bits"] = 500
		base["message"] = "Cheer500 Great stream!"
		base["is_anonymous"] = false
	case "channel.raid":
		delete(base, "broadcaster_user_id")
		delete(base, "broadcaster_user_login")
		delete(base, "broadcaster_user_name")
		base["from_broadcaster_user_id"] = "555555"
		base["from_broadcaster_user_login"] = "raiding_streamer"
		base["from_broadcaster_user_name"] = "RaidingStreamer"
		base["to_broadcaster_user_id"] = broadcasterID
		base["to_broadcaster_user_login"] = broadcasterLogin
		base["to_broadcaster_user_name"] = broadcasterLogin
		base["viewers"] = 42
	case "channel.channel_points_custom_reward_redemption.add", "channel.channel_points_custom_reward_redemption.update":
		base["id"] = "emu-redemption-1"
		base["user_id"] = "987654"
		base["user_login"] = "redeemer"
		base["user_name"] = "Redeemer"
		base["user_input"] = "Hydrate!"
		base["status"] = "unfulfilled"
		base["reward"] = map[string]any{"id": "reward-1", "title": "Hydrate", "cost": 100}
	case "channel.poll.begin", "channel.poll.progress", "channel.poll.end":
		base["id"] = "emu-poll-1"
		base["title"] = "Next game?"
		base["choices"] = []map[string]any{{"id": "c1", "title": "Option A", "votes": 10}, {"id": "c2", "title": "Option B", "votes": 5}}
		base["status"] = "active"
	case "channel.prediction.begin", "channel.prediction.progress", "channel.prediction.lock", "channel.prediction.end":
		base["id"] = "emu-pred-1"
		base["title"] = "Win this match?"
		base["outcomes"] = []map[string]any{{"id": "o1", "title": "Yes", "color": "blue"}, {"id": "o2", "title": "No", "color": "pink"}}
		base["status"] = "active"
	case "channel.hype_train.begin", "channel.hype_train.progress", "channel.hype_train.end":
		base["id"] = "emu-ht-1"
		base["total"] = 1500
		base["progress"] = 500
		base["goal"] = 1000
		base["level"] = 2
	case "channel.ad_break.begin":
		base["duration_seconds"] = 60
		base["is_automatic"] = false
	case "channel.ban", "channel.unban":
		base["user_id"] = "987654"
		base["user_login"] = "bad_user"
		base["user_name"] = "BadUser"
		base["moderator_user_id"] = broadcasterID
		base["moderator_user_login"] = broadcasterLogin
		base["reason"] = "Emulated moderation action"
	case "channel.shield_mode.begin", "channel.shield_mode.end":
		base["moderator_user_id"] = broadcasterID
		base["moderator_user_login"] = broadcasterLogin
	case "channel.shoutout.create", "channel.shoutout.receive":
		base["to_broadcaster_user_id"] = "555555"
		base["to_broadcaster_user_login"] = "friend_streamer"
		base["viewer_count"] = 25
	case "user.whisper.message":
		delete(base, "broadcaster_user_id")
		delete(base, "broadcaster_user_login")
		delete(base, "broadcaster_user_name")
		base["from_user_id"] = "987654"
		base["from_user_login"] = "whisperer"
		base["to_user_id"] = broadcasterID
		base["to_user_login"] = broadcasterLogin
		base["whisper"] = map[string]any{"text": "Secret emulated whisper"}
	}

	b, _ := json.MarshalIndent(base, "", "  ")
	return b
}
