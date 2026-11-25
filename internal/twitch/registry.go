package twitch

import "strings"

// ConditionMode defines how an EventSub subscription condition is constructed.
type ConditionMode string

const (
	CondBroadcaster        ConditionMode = "broadcaster"
	CondBroadcasterAndMod  ConditionMode = "broadcaster_and_mod"
	CondUserAndBroadcaster ConditionMode = "user_and_broadcaster"
	CondUserOnly           ConditionMode = "user_only"
	CondToBroadcaster      ConditionMode = "to_broadcaster"
)

// EventSpec describes a supported Twitch EventSub subscription and its required scopes.
// RequiredScopes is a slice of OR-groups: every outer group must be satisfied by at least one inner scope.
type EventSpec struct {
	Type           string
	Version        string
	RequiredScopes [][]string
	ConditionMode  ConditionMode
}

// CommandSpec describes a supported MQTT command and its required scopes.
type CommandSpec struct {
	Action         string
	RequiredScopes [][]string
	Description    string
}

// Capabilities summarizes what an account can and cannot do given its token scopes.
type Capabilities struct {
	UserID              string              `json:"user_id"`
	Login               string              `json:"login"`
	Scopes              []string            `json:"scopes"`
	EnabledEvents       []string            `json:"enabled_events"`
	DisabledEvents      map[string][]string `json:"disabled_events"`
	AvailableCommands   []string            `json:"available_commands"`
	UnavailableCommands map[string][]string `json:"unavailable_commands"`
}

// EventSpecs lists all EventSub subscriptions managed by twidge.
var EventSpecs = []EventSpec{
	// Chat
	{Type: "channel.chat.message", Version: "1", RequiredScopes: req("user:read:chat"), ConditionMode: CondUserAndBroadcaster},
	{Type: "channel.chat.notification", Version: "1", RequiredScopes: req("user:read:chat"), ConditionMode: CondUserAndBroadcaster},
	{Type: "channel.chat.message_delete", Version: "1", RequiredScopes: req("user:read:chat"), ConditionMode: CondUserAndBroadcaster},
	{Type: "channel.chat.clear", Version: "1", RequiredScopes: req("user:read:chat"), ConditionMode: CondUserAndBroadcaster},
	{Type: "channel.chat.clear_user_messages", Version: "1", RequiredScopes: req("user:read:chat"), ConditionMode: CondUserAndBroadcaster},

	// Stream & Channel
	{Type: "stream.online", Version: "1", ConditionMode: CondBroadcaster},
	{Type: "stream.offline", Version: "1", ConditionMode: CondBroadcaster},
	{Type: "channel.update", Version: "2", ConditionMode: CondBroadcaster},

	// Followers, Subs, Bits, Raids
	{Type: "channel.follow", Version: "2", RequiredScopes: req("moderator:read:followers"), ConditionMode: CondBroadcasterAndMod},
	{Type: "channel.subscribe", Version: "1", RequiredScopes: req("channel:read:subscriptions"), ConditionMode: CondBroadcaster},
	{Type: "channel.subscription.end", Version: "1", RequiredScopes: req("channel:read:subscriptions"), ConditionMode: CondBroadcaster},
	{Type: "channel.subscription.gift", Version: "1", RequiredScopes: req("channel:read:subscriptions"), ConditionMode: CondBroadcaster},
	{Type: "channel.subscription.message", Version: "1", RequiredScopes: req("channel:read:subscriptions"), ConditionMode: CondBroadcaster},
	{Type: "channel.cheer", Version: "1", RequiredScopes: req("bits:read"), ConditionMode: CondBroadcaster},
	{Type: "channel.raid", Version: "1", ConditionMode: CondToBroadcaster},

	// Channel Points
	{Type: "channel.channel_points_custom_reward_redemption.add", Version: "1", RequiredScopes: reqOr("channel:read:redemptions", "channel:manage:redemptions"), ConditionMode: CondBroadcaster},
	{Type: "channel.channel_points_custom_reward_redemption.update", Version: "1", RequiredScopes: reqOr("channel:read:redemptions", "channel:manage:redemptions"), ConditionMode: CondBroadcaster},

	// Polls & Predictions
	{Type: "channel.poll.begin", Version: "1", RequiredScopes: reqOr("channel:read:polls", "channel:manage:polls"), ConditionMode: CondBroadcaster},
	{Type: "channel.poll.progress", Version: "1", RequiredScopes: reqOr("channel:read:polls", "channel:manage:polls"), ConditionMode: CondBroadcaster},
	{Type: "channel.poll.end", Version: "1", RequiredScopes: reqOr("channel:read:polls", "channel:manage:polls"), ConditionMode: CondBroadcaster},
	{Type: "channel.prediction.begin", Version: "1", RequiredScopes: reqOr("channel:read:predictions", "channel:manage:predictions"), ConditionMode: CondBroadcaster},
	{Type: "channel.prediction.progress", Version: "1", RequiredScopes: reqOr("channel:read:predictions", "channel:manage:predictions"), ConditionMode: CondBroadcaster},
	{Type: "channel.prediction.lock", Version: "1", RequiredScopes: reqOr("channel:read:predictions", "channel:manage:predictions"), ConditionMode: CondBroadcaster},
	{Type: "channel.prediction.end", Version: "1", RequiredScopes: reqOr("channel:read:predictions", "channel:manage:predictions"), ConditionMode: CondBroadcaster},

	// Hype Train & Ads
	{Type: "channel.hype_train.begin", Version: "1", RequiredScopes: req("channel:read:hype_train"), ConditionMode: CondBroadcaster},
	{Type: "channel.hype_train.progress", Version: "1", RequiredScopes: req("channel:read:hype_train"), ConditionMode: CondBroadcaster},
	{Type: "channel.hype_train.end", Version: "1", RequiredScopes: req("channel:read:hype_train"), ConditionMode: CondBroadcaster},
	{Type: "channel.ad_break.begin", Version: "1", RequiredScopes: req("channel:read:ads"), ConditionMode: CondBroadcaster},

	// Moderation & Shoutouts
	{Type: "channel.ban", Version: "1", RequiredScopes: req("channel:moderate"), ConditionMode: CondBroadcaster},
	{Type: "channel.unban", Version: "1", RequiredScopes: req("channel:moderate"), ConditionMode: CondBroadcaster},
	{Type: "channel.shield_mode.begin", Version: "1", RequiredScopes: reqOr("moderator:read:shield_mode", "moderator:manage:shield_mode"), ConditionMode: CondBroadcasterAndMod},
	{Type: "channel.shield_mode.end", Version: "1", RequiredScopes: reqOr("moderator:read:shield_mode", "moderator:manage:shield_mode"), ConditionMode: CondBroadcasterAndMod},
	{Type: "channel.shoutout.create", Version: "1", RequiredScopes: reqOr("moderator:read:shoutouts", "moderator:manage:shoutouts"), ConditionMode: CondBroadcasterAndMod},
	{Type: "channel.shoutout.receive", Version: "1", RequiredScopes: reqOr("moderator:read:shoutouts", "moderator:manage:shoutouts"), ConditionMode: CondBroadcasterAndMod},

	// Whispers
	{Type: "user.whisper.message", Version: "1", RequiredScopes: reqOr("user:read:whispers", "user:manage:whispers"), ConditionMode: CondUserOnly},
}

// CommandSpecs lists all MQTT commands supported by twidge.
var CommandSpecs = []CommandSpec{
	{Action: "chat/send", RequiredScopes: req("user:write:chat"), Description: "Send chat message"},
	{Action: "chat/announcement", RequiredScopes: req("moderator:manage:announcements"), Description: "Send chat announcement"},
	{Action: "chat/delete", RequiredScopes: req("moderator:manage:chat_messages"), Description: "Delete a chat message"},
	{Action: "chat/clear", RequiredScopes: req("moderator:manage:chat_messages"), Description: "Clear channel chat"},
	{Action: "channel/update", RequiredScopes: req("channel:manage:broadcast"), Description: "Update stream title, category, language, or tags"},
	{Action: "moderation/ban", RequiredScopes: req("moderator:manage:banned_users"), Description: "Ban or timeout a user"},
	{Action: "moderation/unban", RequiredScopes: req("moderator:manage:banned_users"), Description: "Unban a user"},
	{Action: "moderation/shield", RequiredScopes: req("moderator:manage:shield_mode"), Description: "Toggle Shield Mode"},
	{Action: "raid/start", RequiredScopes: req("channel:manage:raids"), Description: "Start a raid"},
	{Action: "raid/cancel", RequiredScopes: req("channel:manage:raids"), Description: "Cancel an active raid"},
	{Action: "shoutout/send", RequiredScopes: req("moderator:manage:shoutouts"), Description: "Send a shoutout"},
	{Action: "poll/create", RequiredScopes: req("channel:manage:polls"), Description: "Create a channel poll"},
	{Action: "poll/end", RequiredScopes: req("channel:manage:polls"), Description: "End or archive a poll"},
	{Action: "prediction/create", RequiredScopes: req("channel:manage:predictions"), Description: "Create a prediction"},
	{Action: "prediction/resolve", RequiredScopes: req("channel:manage:predictions"), Description: "Resolve a prediction"},
	{Action: "prediction/cancel", RequiredScopes: req("channel:manage:predictions"), Description: "Cancel a prediction"},
	{Action: "reward/redemption/update", RequiredScopes: req("channel:manage:redemptions"), Description: "Fulfill or cancel a channel point redemption"},
	{Action: "clip/create", RequiredScopes: req("clips:edit"), Description: "Create a clip"},
	{Action: "marker/create", RequiredScopes: req("channel:manage:broadcast"), Description: "Create a stream marker"},
	{Action: "ads/commercial", RequiredScopes: req("channel:edit:commercial"), Description: "Start a commercial break"},
	{Action: "vip/add", RequiredScopes: req("channel:manage:vips"), Description: "Add a VIP"},
	{Action: "vip/remove", RequiredScopes: req("channel:manage:vips"), Description: "Remove a VIP"},
	{Action: "whisper/send", RequiredScopes: req("user:manage:whispers"), Description: "Send a whisper"},
	{Action: "api/raw", Description: "Raw Helix API escape hatch (Twitch enforces scopes)"},
}

var commandIndex = func() map[string]CommandSpec {
	m := make(map[string]CommandSpec, len(CommandSpecs))
	for _, c := range CommandSpecs {
		m[c.Action] = c
	}
	return m
}()

// LookupCommand returns the CommandSpec for an action, if known.
func LookupCommand(action string) (CommandSpec, bool) {
	c, ok := commandIndex[action]
	return c, ok
}

// EvaluateCapabilities computes enabled/disabled events and commands for a scope set.
func EvaluateCapabilities(userID, login string, granted []string) Capabilities {
	caps := Capabilities{
		UserID:              userID,
		Login:               login,
		Scopes:              append([]string(nil), granted...),
		EnabledEvents:       make([]string, 0),
		DisabledEvents:      make(map[string][]string),
		AvailableCommands:   make([]string, 0),
		UnavailableCommands: make(map[string][]string),
	}

	for _, ev := range EventSpecs {
		missing := MissingScopes(granted, ev.RequiredScopes)
		if len(missing) == 0 {
			caps.EnabledEvents = append(caps.EnabledEvents, ev.Type)
		} else {
			caps.DisabledEvents[ev.Type] = missing
		}
	}

	for _, cmd := range CommandSpecs {
		missing := MissingScopes(granted, cmd.RequiredScopes)
		if len(missing) == 0 {
			caps.AvailableCommands = append(caps.AvailableCommands, cmd.Action)
		} else {
			caps.UnavailableCommands[cmd.Action] = missing
		}
	}

	return caps
}

// MissingScopes returns human-readable missing scope requirements.
func MissingScopes(granted []string, required [][]string) []string {
	if len(required) == 0 {
		return nil
	}
	have := make(map[string]struct{}, len(granted))
	for _, s := range granted {
		have[s] = struct{}{}
	}
	var missing []string
	for _, orGroup := range required {
		satisfied := false
		for _, candidate := range orGroup {
			if _, ok := have[candidate]; ok {
				satisfied = true
				break
			}
		}
		if !satisfied && len(orGroup) > 0 {
			missing = append(missing, strings.Join(orGroup, " | "))
		}
	}
	return missing
}

func req(scopes ...string) [][]string {
	out := make([][]string, len(scopes))
	for i, s := range scopes {
		out[i] = []string{s}
	}
	return out
}

func reqOr(alternatives ...string) [][]string {
	return [][]string{alternatives}
}
