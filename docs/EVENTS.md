# `twidge` Event & MQTT Reference

Everything that happens on a Twitch channel is published as an event under `<base_topic>/events/<eventsub_type>`.

## Topic Overview

### Per-Account Topics (`<base_topic>`)
| Topic | Direction | Description |
|---|---|---|
| `<base_topic>/status` | Out (retained) | Account & EventSub WebSocket health (`online`, `ws_connected`, `active_subs`, `channels`) |
| `<base_topic>/meta/capabilities` | Out (retained) | Granted scopes, `enabled_events`, `disabled_events`, `available_commands`, `unavailable_commands` |
| `<base_topic>/events/<type>` | Out | **All** normalized channel & stream events (including chat) |
| `<base_topic>/chat/message` | Out | Convenience alias for `events/channel.chat.message` |
| `<base_topic>/chat/notification` | Out | Convenience alias for `events/channel.chat.notification` |
| `<base_topic>/raw/<type>` | Out | Raw Twitch EventSub envelope (when `publish_raw: true`) |
| `<base_topic>/logs` | Out | Operational bot logs (`info`, `warn`, `cmd`, `error` — never chat/channel spam) |
| `<base_topic>/cmd/<action>` | In | Execute Twitch Helix actions (include `"request_id"` for response) |
| `<base_topic>/resp/<request_id>` | Out | Command result (`{"ok": true/false, ...}`) |
| `<base_topic>/error` | Out | Permission denials (`insufficient_permissions`) and Helix errors |

### Global Control Plane (`twidge/_sys`)
- `twidge/_sys/status` (retained): Daemon health
- `twidge/_sys/settings` (retained): `twitch_configured`, `client_id`
- `twidge/_sys/accounts` (retained): Configured accounts, channels, WS state
- `twidge/_sys/docs` (retained): Machine-readable JSON catalog of all events and commands
- `twidge/_sys/cmd/settings/update`: `{"client_id": "...", "client_secret": "...", "request_id": "..."}`
- `twidge/_sys/cmd/account/update`: `{"account": "...", "base_topic": "...", "publish_raw": true, "enabled": true}`
- `twidge/_sys/cmd/account/delete` / `account/reconnect`
- `twidge/_sys/cmd/channel/add` / `channel/remove`: `{"account": "...", "channel": "login"}`
- `twidge/_sys/cmd/event/emulate`: `{"account": "...", "type": "channel.follow", "event": {...}}`
- `twidge/_sys/cmd/logs/history`, `events/history`, `chat/history`

---

## Supported Channel Events (`<base_topic>/events/<type>`)

| Event Type | Version | Required Scope(s) |
|---|---|---|
| `channel.chat.message` | v1 | `user:read:chat` |
| `channel.chat.notification` | v1 | `user:read:chat` |
| `channel.chat.message_delete` | v1 | `user:read:chat` |
| `channel.chat.clear` | v1 | `user:read:chat` |
| `channel.chat.clear_user_messages` | v1 | `user:read:chat` |
| `stream.online` | v1 | *none* |
| `stream.offline` | v1 | *none* |
| `channel.update` | v2 | *none* |
| `channel.follow` | v2 | `moderator:read:followers` |
| `channel.subscribe` | v1 | `channel:read:subscriptions` |
| `channel.subscription.end` | v1 | `channel:read:subscriptions` |
| `channel.subscription.gift` | v1 | `channel:read:subscriptions` |
| `channel.subscription.message` | v1 | `channel:read:subscriptions` |
| `channel.cheer` | v1 | `bits:read` |
| `channel.raid` | v1 | *none* |
| `channel.channel_points_custom_reward_redemption.add` | v1 | `channel:read:redemptions` \| `channel:manage:redemptions` |
| `channel.channel_points_custom_reward_redemption.update` | v1 | `channel:read:redemptions` \| `channel:manage:redemptions` |
| `channel.poll.begin` / `progress` / `end` | v1 | `channel:read:polls` \| `channel:manage:polls` |
| `channel.prediction.begin` / `progress` / `lock` / `end` | v1 | `channel:read:predictions` \| `channel:manage:predictions` |
| `channel.hype_train.begin` / `progress` / `end` | v2 | `channel:read:hype_train` |
| `channel.ad_break.begin` | v1 | `channel:read:ads` |
| `channel.ban` / `unban` | v1 | `channel:moderate` |
| `channel.shield_mode.begin` / `end` | v1 | `moderator:read:shield_mode` \| `moderator:manage:shield_mode` |
| `channel.shoutout.create` / `receive` | v1 | `moderator:read:shoutouts` \| `moderator:manage:shoutouts` |
| `user.whisper.message` | v1 | `user:read:whispers` \| `user:manage:whispers` |

---

## Emulating Events via MQTT
You can emulate any event from the WebUI **Emulator** tab or by publishing directly to `twidge/_sys/cmd/event/emulate`:
```json
{
  "account": "mybot",
  "type": "channel.follow",
  "event": {
    "broadcaster_user_id": "123456",
    "broadcaster_user_login": "streamer",
    "user_id": "987654",
    "user_login": "new_follower",
    "user_name": "NewFollower"
  },
  "request_id": "emu-1"
}
```
If `"event"` is omitted, `twidge` automatically generates a realistic sample payload for that account.
