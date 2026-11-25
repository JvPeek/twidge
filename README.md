# twidge

**Twitch + bridge = twidge.**

`twidge` is a Docker-ready Go daemon that bridges Twitch's EventSub WebSocket API and Helix REST API to MQTT and back across multiple Twitch accounts. Write bots and automation against clean MQTT topics without dealing with Twitch OAuth, WebSocket reconnects, or REST endpoints directly.

## Features

- **Multi-Account & Per-Account Base Topics**: Connect multiple Twitch accounts (broadcasters and/or bots), each isolated under its own configurable `base_topic`.
- **Automatic Scope Introspection & Permission Guard**: Validates OAuth tokens via `/oauth2/validate`, publishes live capabilities to `<base_topic>/meta/capabilities`, subscribes only to permitted EventSub topics, and rejects unauthorized MQTT commands upfront with structured `insufficient_permissions` errors.
- **Everything Is an Event**: All channel activity (chat messages, notifications, follows, subscriptions, gift subs, raids, bits, channel point redemptions, polls, predictions, hype trains, ad breaks, moderation actions, stream online/offline) is published under `<base_topic>/events/<type>`.
- **100% MQTT-Driven WebUI (`:7342`)**: Embedded Twitch-dark WebUI communicating with the backend over MQTT via a built-in `/mqtt` WebSocket-to-TCP proxy—no extra WebSocket listener needed on your MQTT broker.
  - **Zero `.env` Twitch Secrets**: Enter your Twitch App Client ID and Client Secret directly in the WebUI when connecting your first account.
  - **Interactive Chat**: Live chat feed and message composer per bot and channel.
  - **Events & Emulator**: Real-time event inspector plus a built-in Event Emulator to simulate any EventSub payload through the full normalizer and MQTT pipeline.
  - **Bot Logs & Capabilities**: Operational logs separated from channel/chat traffic, plus live scope/command availability views.
  - **In-App Docs**: Searchable reference generated from the live event and command registry.

## Requirements

- Docker and Docker Compose (or Go 1.23+ to build locally)
- An existing MQTT broker (e.g. Mosquitto) reachable over TCP
- A Twitch Developer Application (`https://dev.twitch.tv/console/apps`) with OAuth Redirect URL set to `http://localhost:7342/auth/callback` (or your `TWIDGE_PUBLIC_URL` + `/auth/callback`)

## Quick Start

1. Configure your MQTT broker URL (optional if your broker is on `host.docker.internal:1883`):
   ```bash
   cp .env.example .env
   ```
   Edit `.env` and set `TWIDGE_MQTT_URL` (e.g. `tcp://192.168.1.10:1883` or `tcp://mosquitto:1883`).

2. Start `twidge`:
   ```bash
   docker compose up -d --build
   ```

3. Open `http://localhost:7342`, click **Connect**, enter your Twitch App Client ID and Client Secret, and authorize your Twitch account.

All credentials, tokens, accounts, and watched channels are persisted in `./data/state.json`.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `TWIDGE_MQTT_URL` | `tcp://localhost:1883` | External MQTT broker TCP URL |
| `TWIDGE_MQTT_USER` | *(empty)* | Optional MQTT username |
| `TWIDGE_MQTT_PASS` | *(empty)* | Optional MQTT password |
| `TWIDGE_HTTP_ADDR` | `:7342` | Listen address for WebUI, `/mqtt` WS proxy, and OAuth callback |
| `TWIDGE_PUBLIC_URL` | `http://localhost:7342` | Base URL used to construct the Twitch OAuth redirect URI |
| `TWIDGE_SYS_TOPIC` | `twidge/_sys` | Global MQTT control-plane prefix |
| `TWIDGE_DATA_DIR` | `/data` | Directory where `state.json` is stored |
| `TWIDGE_CLIENT_ID` | *(optional)* | Optional pre-seed for Twitch Client ID |
| `TWIDGE_CLIENT_SECRET` | *(optional)* | Optional pre-seed for Twitch Client Secret |

## MQTT Topics

### Per-Account (`<base_topic>`)

- `<base_topic>/status` *(retained)*: Account and EventSub WebSocket health
- `<base_topic>/meta/capabilities` *(retained)*: Granted scopes, enabled/disabled events, available/unavailable commands
- `<base_topic>/events/<eventsub_type>`: All normalized channel and stream events (including `events/channel.chat.message`)
- `<base_topic>/chat/message`: Convenience alias for `events/channel.chat.message`
- `<base_topic>/raw/<eventsub_type>`: Raw Twitch EventSub envelope (when `publish_raw` is enabled)
- `<base_topic>/logs`: Operational bot logs (connection state, command execution, errors)
- `<base_topic>/cmd/<action>`: Inbound commands (`chat/send`, `channel/update`, `moderation/ban`, `raid/start`, `poll/create`, `prediction/create`, `ads/commercial`, `api/raw`, etc.)
- `<base_topic>/resp/<request_id>`: Command execution result when `request_id` is included in the payload
- `<base_topic>/error`: Permission denials (`insufficient_permissions`) and Helix API errors

### Global Control Plane (`twidge/_sys`)

- `twidge/_sys/status` *(retained)*, `twidge/_sys/settings` *(retained)*, `twidge/_sys/accounts` *(retained)*, `twidge/_sys/docs` *(retained)*
- `twidge/_sys/cmd/channel/add`, `twidge/_sys/cmd/channel/remove`
- `twidge/_sys/cmd/account/update`, `twidge/_sys/cmd/account/delete`, `twidge/_sys/cmd/account/reconnect`
- `twidge/_sys/cmd/event/emulate`

For the full list of supported events, required scopes, and example payloads, see [docs/EVENTS.md](docs/EVENTS.md).

## Development

```bash
go vet ./...
go test ./...
go build ./cmd/twidge
```

---

Disclaimer: This project was written using AI by a real but lazy software engineer.
