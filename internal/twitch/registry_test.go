package twitch

import "testing"

func TestEvaluateCapabilities(t *testing.T) {
	caps := EvaluateCapabilities("123", "botuser", []string{"user:read:chat", "user:write:chat", "channel:read:polls"})

	has := func(list []string, target string) bool {
		for _, item := range list {
			if item == target {
				return true
			}
		}
		return false
	}

	if !has(caps.EnabledEvents, "channel.chat.message") {
		t.Fatal("expected channel.chat.message to be enabled")
	}
	if !has(caps.EnabledEvents, "channel.poll.begin") {
		t.Fatal("expected channel.poll.begin to be enabled via OR scope")
	}
	if !has(caps.EnabledEvents, "stream.online") {
		t.Fatal("expected stream.online to be enabled with no scope")
	}
	if _, ok := caps.DisabledEvents["channel.follow"]; !ok {
		t.Fatal("expected channel.follow to be disabled")
	}
	if !has(caps.AvailableCommands, "chat/send") {
		t.Fatal("expected chat/send to be available")
	}
	if missing, ok := caps.UnavailableCommands["channel/update"]; !ok || len(missing) != 1 {
		t.Fatalf("expected channel/update unavailable, got %v", caps.UnavailableCommands["channel/update"])
	}
}
