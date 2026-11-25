package eventsub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"twidge/internal/config"
	"twidge/internal/twitch"
)

const DefaultWSURL = "wss://eventsub.wss.twitch.tv/ws"

// EventCallback is invoked for every incoming EventSub notification.
type EventCallback func(subType string, rawEnvelope json.RawMessage, event json.RawMessage)

// StatusCallback is invoked when WebSocket connection state or subscription count changes.
type StatusCallback func(connected bool, activeSubs int, err error)

// LogCallback emits structured log lines for the account.
type LogCallback func(level, category, message string, details any)

// SubscriptionCreator abstracts Helix EventSub subscription API calls.
type SubscriptionCreator interface {
	CreateEventSubSubscription(ctx context.Context, subType, version string, condition map[string]string, sessionID string) (string, error)
	DeleteEventSubSubscription(ctx context.Context, id string) error
}

type wsEnvelope struct {
	Metadata struct {
		MessageID        string `json:"message_id"`
		MessageType      string `json:"message_type"`
		MessageTimestamp string `json:"message_timestamp"`
		SubscriptionType string `json:"subscription_type"`
	} `json:"metadata"`
	Payload json.RawMessage `json:"payload"`
}

type sessionPayload struct {
	Session struct {
		ID                      string  `json:"id"`
		Status                  string  `json:"status"`
		KeepaliveTimeoutSeconds int     `json:"keepalive_timeout_seconds"`
		ReconnectURL            *string `json:"reconnect_url"`
	} `json:"session"`
}

type notificationPayload struct {
	Subscription struct {
		ID   string `json:"id"`
		Type string `json:"type"`
	} `json:"subscription"`
	Event json.RawMessage `json:"event"`
}

type desiredSub struct {
	Key       string
	Type      string
	Version   string
	Condition map[string]string
}

// Client manages a persistent Twitch EventSub WebSocket session with zero-drop reconnects.
type Client struct {
	wsURL   string
	creator SubscriptionCreator
	onEvent EventCallback
	onState StatusCallback
	onLog   LogCallback

	mu         sync.Mutex
	userID     string
	scopes     []string
	channels   []config.ChannelTarget
	sessionID  string
	activeSubs map[string]string // desiredKey -> subscriptionID
	syncCh     chan struct{}
}

// NewClient creates an EventSub WebSocket client.
func NewClient(creator SubscriptionCreator, onEvent EventCallback, onState StatusCallback, onLog LogCallback) *Client {
	return &Client{
		wsURL:      DefaultWSURL,
		creator:    creator,
		onEvent:    onEvent,
		onState:    onState,
		onLog:      onLog,
		activeSubs: make(map[string]string),
		syncCh:     make(chan struct{}, 1),
	}
}

// SetWSURL overrides the WebSocket URL (for testing).
func (c *Client) SetWSURL(u string) {
	c.wsURL = u
}

// UpdateTarget updates the account identity, granted scopes, and watched channels, triggering subscription sync.
func (c *Client) UpdateTarget(userID string, scopes []string, channels []config.ChannelTarget) {
	c.mu.Lock()
	c.userID = userID
	c.scopes = append([]string(nil), scopes...)
	c.channels = append([]config.ChannelTarget(nil), channels...)
	c.mu.Unlock()

	select {
	case c.syncCh <- struct{}{}:
	default:
	}
}

// Run maintains the EventSub WebSocket loop until ctx is cancelled.
func (c *Client) Run(ctx context.Context) {
	backoff := time.Second
	nextURL := c.wsURL

	for {
		if ctx.Err() != nil {
			return
		}

		reconnectURL, err := c.runSession(ctx, nextURL)
		if ctx.Err() != nil {
			c.notifyState(false, 0, nil)
			return
		}

		if reconnectURL != "" {
			nextURL = reconnectURL
			backoff = time.Second
			continue
		}

		nextURL = c.wsURL
		c.notifyState(false, 0, err)
		if err != nil && c.onLog != nil {
			c.onLog("warn", "eventsub", fmt.Sprintf("WebSocket disconnected: %v (reconnecting in %s)", err, backoff), nil)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

func (c *Client) runSession(ctx context.Context, connectURL string) (string, error) {
	conn, _, err := websocket.Dial(ctx, connectURL, nil)
	if err != nil {
		return "", err
	}
	defer conn.Close(websocket.StatusNormalClosure, "closing")
	conn.SetReadLimit(1 << 20) // 1 MiB

	welcome, err := c.readEnvelope(ctx, conn, 15*time.Second)
	if err != nil {
		return "", fmt.Errorf("await welcome: %w", err)
	}
	if welcome.Metadata.MessageType != "session_welcome" {
		return "", fmt.Errorf("expected session_welcome, got %s", welcome.Metadata.MessageType)
	}

	var sp sessionPayload
	if err := json.Unmarshal(welcome.Payload, &sp); err != nil {
		return "", fmt.Errorf("parse welcome: %w", err)
	}
	keepalive := time.Duration(sp.Session.KeepaliveTimeoutSeconds)*time.Second + 5*time.Second
	if keepalive < 15*time.Second {
		keepalive = 15 * time.Second
	}

	c.mu.Lock()
	isReconnectSwap := c.sessionID != "" && connectURL != c.wsURL
	c.sessionID = sp.Session.ID
	if !isReconnectSwap {
		c.activeSubs = make(map[string]string)
	}
	c.mu.Unlock()

	if c.onLog != nil {
		c.onLog("info", "eventsub", "EventSub WebSocket connected", map[string]any{"session_id": sp.Session.ID})
	}

	if !isReconnectSwap {
		c.syncSubscriptions(ctx, sp.Session.ID)
	} else {
		c.notifyState(true, c.activeSubCount(), nil)
	}

	// Listen for dynamic channel updates while reading WS messages.
	loopCtx, cancelLoop := context.WithCancel(ctx)
	defer cancelLoop()
	go func() {
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-c.syncCh:
				c.mu.Lock()
				sid := c.sessionID
				c.mu.Unlock()
				if sid != "" {
					c.syncSubscriptions(loopCtx, sid)
				}
			}
		}
	}()

	for {
		env, err := c.readEnvelope(loopCtx, conn, keepalive)
		if err != nil {
			return "", err
		}

		switch env.Metadata.MessageType {
		case "session_keepalive":
			continue

		case "notification":
			var np notificationPayload
			if err := json.Unmarshal(env.Payload, &np); err != nil {
				continue
			}
			if c.onEvent != nil {
				raw, _ := json.Marshal(env)
				c.onEvent(np.Subscription.Type, raw, np.Event)
			}

		case "session_reconnect":
			var rp sessionPayload
			if err := json.Unmarshal(env.Payload, &rp); err == nil && rp.Session.ReconnectURL != nil && *rp.Session.ReconnectURL != "" {
				if c.onLog != nil {
					c.onLog("info", "eventsub", "EventSub requested seamless reconnect", nil)
				}
				return *rp.Session.ReconnectURL, nil
			}

		case "revocation":
			var np notificationPayload
			_ = json.Unmarshal(env.Payload, &np)
			if c.onLog != nil {
				c.onLog("error", "eventsub", "EventSub subscription revoked: "+np.Subscription.Type, nil)
			}
		}
	}
}

func (c *Client) readEnvelope(ctx context.Context, conn *websocket.Conn, timeout time.Duration) (wsEnvelope, error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, data, err := conn.Read(rctx)
	if err != nil {
		return wsEnvelope{}, err
	}
	var env wsEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return wsEnvelope{}, err
	}
	return env, nil
}

func (c *Client) syncSubscriptions(ctx context.Context, sessionID string) {
	c.mu.Lock()
	userID := c.userID
	scopes := append([]string(nil), c.scopes...)
	channels := append([]config.ChannelTarget(nil), c.channels...)
	existing := make(map[string]string, len(c.activeSubs))
	for k, v := range c.activeSubs {
		existing[k] = v
	}
	c.mu.Unlock()

	if userID == "" {
		return
	}

	desired := buildDesiredSubs(userID, scopes, channels)
	desiredMap := make(map[string]desiredSub, len(desired))
	for _, d := range desired {
		desiredMap[d.Key] = d
	}

	// Remove subscriptions no longer desired.
	for k, subID := range existing {
		if _, keep := desiredMap[k]; !keep {
			if subID != "" {
				_ = c.creator.DeleteEventSubSubscription(ctx, subID)
			}
			delete(existing, k)
		}
	}

	// Create missing subscriptions.
	for _, d := range desired {
		if _, ok := existing[d.Key]; ok {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		subID, err := c.creator.CreateEventSubSubscription(ctx, d.Type, d.Version, d.Condition, sessionID)
		if err != nil {
			if c.onLog != nil && !errors.Is(err, context.Canceled) {
				c.onLog("warn", "eventsub", fmt.Sprintf("Subscribe %s failed: %v", d.Type, err), d.Condition)
			}
			continue
		}
		existing[d.Key] = subID
	}

	c.mu.Lock()
	c.activeSubs = existing
	count := len(existing)
	c.mu.Unlock()

	c.notifyState(true, count, nil)
	if c.onLog != nil {
		c.onLog("info", "eventsub", fmt.Sprintf("Active EventSub subscriptions: %d", count), nil)
	}
}

func (c *Client) activeSubCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.activeSubs)
}

func (c *Client) notifyState(connected bool, subs int, err error) {
	if c.onState != nil {
		c.onState(connected, subs, err)
	}
}

func buildDesiredSubs(userID string, scopes []string, channels []config.ChannelTarget) []desiredSub {
	// Always include own channel if not already in list.
	seenChan := make(map[string]struct{})
	var targets []string
	for _, ch := range channels {
		if ch.ID != "" {
			if _, ok := seenChan[ch.ID]; !ok {
				seenChan[ch.ID] = struct{}{}
				targets = append(targets, ch.ID)
			}
		}
	}
	if _, ok := seenChan[userID]; !ok {
		targets = append(targets, userID)
	}

	var out []desiredSub
	for _, spec := range twitch.EventSpecs {
		if len(twitch.MissingScopes(scopes, spec.RequiredScopes)) > 0 {
			continue
		}
		if spec.ConditionMode == twitch.CondUserOnly {
			out = append(out, desiredSub{
				Key:       spec.Type + ":user:" + userID,
				Type:      spec.Type,
				Version:   spec.Version,
				Condition: map[string]string{"user_id": userID},
			})
			continue
		}

		for _, broadcasterID := range targets {
			isOwn := broadcasterID == userID
			var cond map[string]string
			switch spec.ConditionMode {
			case twitch.CondBroadcaster:
				if !isOwn && !strings.HasPrefix(spec.Type, "stream.") && spec.Type != "channel.update" {
					// Broadcaster-scoped private events only apply to own channel unless public stream/channel update.
					continue
				}
				cond = map[string]string{"broadcaster_user_id": broadcasterID}
			case twitch.CondBroadcasterAndMod:
				cond = map[string]string{
					"broadcaster_user_id": broadcasterID,
					"moderator_user_id":   userID,
				}
			case twitch.CondUserAndBroadcaster:
				cond = map[string]string{
					"broadcaster_user_id": broadcasterID,
					"user_id":             userID,
				}
			case twitch.CondToBroadcaster:
				if !isOwn {
					continue
				}
				cond = map[string]string{"to_broadcaster_user_id": broadcasterID}
			}
			out = append(out, desiredSub{
				Key:       fmt.Sprintf("%s:%s", spec.Type, broadcasterID),
				Type:      spec.Type,
				Version:   spec.Version,
				Condition: cond,
			})
		}
	}
	return out
}
