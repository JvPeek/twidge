package account

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"twidge/internal/normalize"
	"twidge/internal/twitch"
)

// ManifestField describes a single JSON field path in an MQTT payload.
type ManifestField struct {
	Path     string `json:"path"`
	Type     string `json:"type"`
	Label    string `json:"label,omitempty"`
	Required bool   `json:"required,omitempty"`
	Example  any    `json:"example,omitempty"`
}

// ManifestEndpoint describes a published output or consumed input MQTT topic.
type ManifestEndpoint struct {
	ID          string          `json:"id"`
	Topic       string          `json:"topic"`
	Label       string          `json:"label"`
	Description string          `json:"description,omitempty"`
	Available   bool            `json:"available"`
	Retained    bool            `json:"retained,omitempty"`
	Fields      []ManifestField `json:"fields"`
}

// ServiceManifest is published retained on <sysTopic>/manifests/<service>.
type ServiceManifest struct {
	Service   string             `json:"service"`
	Title     string             `json:"title"`
	Version   string             `json:"version"`
	UpdatedAt string             `json:"updated_at"`
	Outputs   []ManifestEndpoint `json:"outputs"`
	Inputs    []ManifestEndpoint `json:"inputs"`
}

// PublishServiceManifest publishes the standardized suite discovery manifest on <sysTopic>/manifests/twidge.
func (s *Supervisor) PublishServiceManifest() {
	if s.mq == nil {
		return
	}
	m := s.BuildServiceManifest()
	_ = s.mq.PublishJSON(s.sysTopic+"/manifests/twidge", true, m)
}

// BuildServiceManifest builds the normalized EventSub outputs and Command inputs for all configured accounts.
func (s *Supervisor) BuildServiceManifest() ServiceManifest {
	recs := s.store.List()
	outputs := make([]ManifestEndpoint, 0, len(recs)*len(twitch.EventSpecs))
	inputs := make([]ManifestEndpoint, 0, len(recs)*len(twitch.CommandSpecs))

	for _, rec := range recs {
		if !rec.Enabled || strings.TrimSpace(rec.BaseTopic) == "" {
			continue
		}
		base := strings.TrimRight(rec.BaseTopic, "/")
		login := rec.Token.Login
		if login == "" {
			login = rec.Name
		}

		for _, ev := range twitch.EventSpecs {
			rawSample := twitch.SampleEventPayload(ev.Type, rec.Token.UserID, login)
			norm := normalize.EventSub(ev.Type, rawSample)
			fields := extractFields(norm.Payload)
			avail := len(twitch.MissingScopes(rec.Token.Scopes, ev.RequiredScopes)) == 0
			outputs = append(outputs, ManifestEndpoint{
				ID:          fmt.Sprintf("%s:event:%s", rec.Name, ev.Type),
				Topic:       base + "/events/" + ev.Type,
				Label:       fmt.Sprintf("%s — %s", rec.Name, ev.Type),
				Description: fmt.Sprintf("Twitch EventSub %s (v%s)", ev.Type, ev.Version),
				Available:   avail,
				Fields:      fields,
			})
		}

		for _, cmd := range twitch.CommandSpecs {
			avail := len(twitch.MissingScopes(rec.Token.Scopes, cmd.RequiredScopes)) == 0
			inputs = append(inputs, ManifestEndpoint{
				ID:          fmt.Sprintf("%s:cmd:%s", rec.Name, cmd.Action),
				Topic:       base + "/cmd/" + cmd.Action,
				Label:       fmt.Sprintf("%s — cmd/%s", rec.Name, cmd.Action),
				Description: cmd.Description,
				Available:   avail,
				Fields:      commandFields(cmd.Action),
			})
		}
	}

	return ServiceManifest{
		Service:   "twidge",
		Title:     "Twidge Twitch-MQTT Bridge",
		Version:   "1.0",
		UpdatedAt: time.Now().UTC().Format(time.RFC3339),
		Outputs:   outputs,
		Inputs:    inputs,
	}
}

func extractFields(payload any) []ManifestField {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil
	}
	var out []ManifestField
	flattenMap("", m, &out)
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

func flattenMap(prefix string, m map[string]any, out *[]ManifestField) {
	for k, v := range m {
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}
		switch val := v.(type) {
		case map[string]any:
			if len(val) == 0 {
				*out = append(*out, ManifestField{Path: path, Type: "json", Example: val})
			} else {
				flattenMap(path, val, out)
			}
		case []any:
			*out = append(*out, ManifestField{Path: path, Type: "json", Example: val})
		case bool:
			*out = append(*out, ManifestField{Path: path, Type: "boolean", Example: val})
		case float64:
			*out = append(*out, ManifestField{Path: path, Type: "number", Example: val})
		case string:
			*out = append(*out, ManifestField{Path: path, Type: "string", Example: val})
		default:
			*out = append(*out, ManifestField{Path: path, Type: "string", Example: ""})
		}
	}
}

func commandFields(action string) []ManifestField {
	switch action {
	case "chat/send":
		return []ManifestField{
			{Path: "message", Type: "string", Label: "Chat-Nachricht", Required: true, Example: "Hallo Chat!"},
			{Path: "reply_parent_message_id", Type: "string", Label: "Antwort auf Message-ID"},
			{Path: "channel", Type: "string", Label: "Ziel-Channel (optional)"},
		}
	case "chat/announcement":
		return []ManifestField{
			{Path: "message", Type: "string", Label: "Ankündigung", Required: true, Example: "Wichtige Ansage!"},
			{Path: "color", Type: "string", Label: "Farbe (blue/green/orange/purple/primary)", Example: "primary"},
		}
	case "shoutout/send":
		return []ManifestField{
			{Path: "to_broadcaster_id", Type: "string", Label: "Ziel Broadcaster-ID", Required: true, Example: "123456"},
		}
	case "channel/update":
		return []ManifestField{
			{Path: "title", Type: "string", Label: "Stream-Titel", Example: "Homelab Hacking"},
			{Path: "game_id", Type: "string", Label: "Kategorie-ID", Example: "1469308723"},
		}
	case "moderation/ban":
		return []ManifestField{
			{Path: "user_id", Type: "string", Label: "User-ID", Required: true},
			{Path: "duration", Type: "number", Label: "Timeout in Sekunden (0=Ban)", Example: 600},
			{Path: "reason", Type: "string", Label: "Grund"},
		}
	case "ads/commercial":
		return []ManifestField{
			{Path: "length", Type: "number", Label: "Länge in Sekunden", Required: true, Example: 30},
		}
	case "marker/create":
		return []ManifestField{
			{Path: "description", Type: "string", Label: "Marker-Beschreibung", Example: "Highlight"},
		}
	case "raid/start":
		return []ManifestField{
			{Path: "to_broadcaster_id", Type: "string", Label: "Ziel Broadcaster-ID", Required: true},
		}
	default:
		return []ManifestField{
			{Path: "channel", Type: "string", Label: "Ziel-Channel (optional)"},
		}
	}
}
