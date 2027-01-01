package account

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"twidge/internal/auth"
	"twidge/internal/config"
	"twidge/internal/logbus"
	"twidge/internal/mqtt"
	"twidge/internal/normalize"
	"twidge/internal/twitch"
	"twidge/internal/twitch/eventsub"
	"twidge/internal/twitch/helix"
)

// Supervisor manages all configured Twitch accounts and control-plane MQTT topics.
type Supervisor struct {
	cfg      config.Config
	store    *config.StateStore
	oauth    *auth.Manager
	mq       mqtt.Publisher
	sysTopic string
	bots     *normalize.BotRegistry

	mu       sync.RWMutex
	managers map[string]*Manager
	ctx      context.Context

	pingMu sync.Mutex
	pings  map[string]*pendingPing
}

type pongEntry struct {
	name string
	rtt  time.Duration
}

type pendingPing struct {
	sentAt  time.Time
	entries []pongEntry
	seen    map[string]bool
}

// NewSupervisor creates a multi-account Supervisor.
func NewSupervisor(cfg config.Config, store *config.StateStore, oauth *auth.Manager, mq mqtt.Publisher) *Supervisor {
	return &Supervisor{
		cfg:      cfg,
		store:    store,
		oauth:    oauth,
		mq:       mq,
		sysTopic: strings.Trim(cfg.SysTopic, "/"),
		bots:     normalize.NewBotRegistry(normalize.DefaultBotsURL),
		managers: make(map[string]*Manager),
		pings:    make(map[string]*pendingPing),
	}
}

// Start subscribes to control-plane MQTT topics and starts all enabled accounts.
func (s *Supervisor) Start(ctx context.Context) error {
	s.mu.Lock()
	s.ctx = ctx
	s.mu.Unlock()

	if s.bots != nil {
		s.bots.StartAutoRefresh(ctx)
	}

	if err := s.mq.Subscribe(s.sysTopic+"/cmd/#", s.handleSysCommand); err != nil {
		return err
	}
	if err := s.mq.Subscribe(s.sysTopic+"/pong", s.handlePong); err != nil {
		return err
	}

	for _, rec := range s.store.List() {
		if rec.Enabled {
			s.startAccount(rec)
		}
	}
	s.PublishDocsSnapshot()
	s.PublishSettingsSnapshot()
	s.PublishAccountsSnapshot()
	return nil
}

// PublishDocsSnapshot publishes the full event/command catalog on <sysTopic>/docs.
func (s *Supervisor) PublishDocsSnapshot() {
	events := make([]map[string]any, 0, len(twitch.EventSpecs))
	for _, ev := range twitch.EventSpecs {
		var sample any
		_ = json.Unmarshal(twitch.SampleEventPayload(ev.Type, "123456", "streamer"), &sample)
		events = append(events, map[string]any{
			"type":            ev.Type,
			"version":         ev.Version,
			"topic":           "<base_topic>/events/" + ev.Type,
			"required_scopes": ev.RequiredScopes,
			"condition_mode":  ev.ConditionMode,
			"sample":          sample,
		})
	}
	cmds := make([]map[string]any, 0, len(twitch.CommandSpecs))
	for _, cmd := range twitch.CommandSpecs {
		cmds = append(cmds, map[string]any{
			"action":          cmd.Action,
			"topic":           "<base_topic>/cmd/" + cmd.Action,
			"required_scopes": cmd.RequiredScopes,
			"description":     cmd.Description,
		})
	}
	_ = s.mq.PublishJSON(s.sysTopic+"/docs", true, map[string]any{
		"events":   events,
		"commands": cmds,
	})
}

// PublishSettingsSnapshot publishes retained non-secret Twitch app status on <sysTopic>/settings.
func (s *Supervisor) PublishSettingsSnapshot() {
	cid, sec := s.store.GetTwitchApp()
	_ = s.mq.PublishJSON(s.sysTopic+"/settings", true, map[string]any{
		"twitch_configured": cid != "" && sec != "",
		"client_id":         cid,
	})
}

// UpsertFromOAuth saves or updates an account after browser OAuth completion and (re)starts it.
func (s *Supervisor) UpsertFromOAuth(res auth.CallbackResult) error {
	existing, ok := s.store.Get(res.AccountName)
	rec := config.AccountRecord{
		Name:       res.AccountName,
		BaseTopic:  res.BaseTopic,
		Enabled:    true,
		PublishRaw: false,
		Token:      res.Token,
	}
	if ok {
		rec.Channels = existing.Channels
		rec.PublishRaw = existing.PublishRaw
		if res.BaseTopic == "" {
			rec.BaseTopic = existing.BaseTopic
		}
	}
	if len(rec.Channels) == 0 && res.Token.UserID != "" {
		rec.Channels = []config.ChannelTarget{{ID: res.Token.UserID, Login: res.Token.Login}}
	}

	if err := s.store.Upsert(rec); err != nil {
		return err
	}
	s.restartAccount(rec)
	s.PublishAccountsSnapshot()
	return nil
}

// PublishAccountsSnapshot publishes the retained list of all accounts on <sysTopic>/accounts.
func (s *Supervisor) PublishAccountsSnapshot() {
	recs := s.store.List()
	s.mu.RLock()
	out := make([]map[string]any, 0, len(recs))
	for _, r := range recs {
		wsConnected := false
		activeSubs := 0
		if mgr, ok := s.managers[r.Name]; ok {
			wsConnected, activeSubs = mgr.WSStatus()
		}
		out = append(out, map[string]any{
			"name":         r.Name,
			"base_topic":   r.BaseTopic,
			"channels":     r.Channels,
			"publish_raw":  r.PublishRaw,
			"enabled":      r.Enabled,
			"user_id":      r.Token.UserID,
			"login":        r.Token.Login,
			"scopes":       r.Token.Scopes,
			"ws_connected": wsConnected,
			"active_subs":  activeSubs,
		})
	}
	s.mu.RUnlock()

	_ = s.mq.PublishJSON(s.sysTopic+"/accounts", true, map[string]any{"accounts": out})
	s.PublishServiceManifest()
}

func (s *Supervisor) startAccount(rec config.AccountRecord) {
	s.mu.Lock()
	if old, ok := s.managers[rec.Name]; ok {
		old.Stop()
		delete(s.managers, rec.Name)
	}
	mgr := newManager(s.cfg, s.store, s.oauth, s.mq, rec, s.PublishAccountsSnapshot)
	mgr.bots = s.bots
	mgr.onPing = s.triggerPing
	s.managers[rec.Name] = mgr
	ctx := s.ctx
	s.mu.Unlock()

	if ctx != nil {
		mgr.Start(ctx)
	}
}

func (s *Supervisor) stopAccount(name string) {
	s.mu.Lock()
	mgr, ok := s.managers[name]
	if ok {
		delete(s.managers, name)
	}
	s.mu.Unlock()
	if ok {
		mgr.Stop()
	}
}

func (s *Supervisor) restartAccount(rec config.AccountRecord) {
	s.stopAccount(rec.Name)
	if rec.Enabled {
		s.startAccount(rec)
	}
}

func (s *Supervisor) handleSysCommand(topic string, payload []byte) {
	action := strings.TrimPrefix(topic, s.sysTopic+"/cmd/")
	var req map[string]any
	_ = json.Unmarshal(payload, &req)
	reqID, _ := req["request_id"].(string)

	reply := func(ok bool, data any, errMsg string) {
		if reqID == "" {
			return
		}
		_ = s.mq.PublishJSON(s.sysTopic+"/resp/"+reqID, false, map[string]any{
			"ok":         ok,
			"request_id": reqID,
			"action":     action,
			"data":       data,
			"error":      errMsg,
		})
	}

	accName, _ := req["account"].(string)
	switch action {
	case "settings/update":
		cid, _ := req["client_id"].(string)
		sec, _ := req["client_secret"].(string)
		if err := s.store.SetTwitchApp(cid, sec); err != nil {
			reply(false, nil, err.Error())
			return
		}
		s.PublishSettingsSnapshot()
		reply(true, map[string]any{"twitch_configured": true, "client_id": strings.TrimSpace(cid)}, "")

	case "account/update":
		rec, ok := s.store.Get(accName)
		if !ok {
			reply(false, nil, fmt.Sprintf("account %q not found", accName))
			return
		}
		if bt, ok := req["base_topic"].(string); ok && strings.TrimSpace(bt) != "" {
			rec.BaseTopic = bt
		}
		if pr, ok := req["publish_raw"].(bool); ok {
			rec.PublishRaw = pr
		}
		if en, ok := req["enabled"].(bool); ok {
			rec.Enabled = en
		}
		if err := s.store.Upsert(rec); err != nil {
			reply(false, nil, err.Error())
			return
		}
		s.restartAccount(rec)
		s.PublishAccountsSnapshot()
		reply(true, map[string]any{"account": rec.Name}, "")

	case "account/delete":
		s.stopAccount(accName)
		if err := s.store.Delete(accName); err != nil {
			reply(false, nil, err.Error())
			return
		}
		s.PublishAccountsSnapshot()
		reply(true, map[string]any{"deleted": accName}, "")

	case "account/reconnect":
		rec, ok := s.store.Get(accName)
		if !ok {
			reply(false, nil, fmt.Sprintf("account %q not found", accName))
			return
		}
		s.restartAccount(rec)
		s.PublishAccountsSnapshot()
		reply(true, map[string]any{"reconnected": accName}, "")

	case "channel/add":
		channelLogin, _ := req["channel"].(string)
		channelLogin = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(channelLogin), "@"))
		if channelLogin == "" {
			reply(false, nil, "channel is required")
			return
		}
		rec, ok := s.store.Get(accName)
		if !ok {
			reply(false, nil, fmt.Sprintf("account %q not found", accName))
			return
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr == nil {
			reply(false, nil, fmt.Sprintf("account %q is not running", accName))
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		user, err := mgr.helix.ResolveUser(ctx, channelLogin)
		if err != nil {
			reply(false, nil, err.Error())
			return
		}
		for _, ch := range rec.Channels {
			if ch.ID == user.ID {
				reply(true, map[string]any{"channels": rec.Channels}, "")
				return
			}
		}
		rec.Channels = append(rec.Channels, config.ChannelTarget{ID: user.ID, Login: user.Login})
		if err := s.store.Upsert(rec); err != nil {
			reply(false, nil, err.Error())
			return
		}
		mgr.UpdateRecord(rec)
		s.PublishAccountsSnapshot()
		reply(true, map[string]any{"channels": rec.Channels}, "")

	case "channel/update":
		channelLogin, _ := req["channel"].(string)
		channelLogin = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(channelLogin), "@"))
		rec, ok := s.store.Get(accName)
		if !ok {
			reply(false, nil, fmt.Sprintf("account %q not found", accName))
			return
		}
		updated := false
		if rp, hasRP := req["respond_to_ping"].(bool); hasRP {
			for i := range rec.Channels {
				if strings.EqualFold(rec.Channels[i].Login, channelLogin) || rec.Channels[i].ID == channelLogin {
					rec.Channels[i].RespondToPing = rp
					updated = true
				}
			}
		}
		if !updated {
			reply(false, nil, fmt.Sprintf("channel %q not found on account %q", channelLogin, accName))
			return
		}
		if err := s.store.Upsert(rec); err != nil {
			reply(false, nil, err.Error())
			return
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr != nil {
			mgr.UpdateRecord(rec)
		}
		s.PublishAccountsSnapshot()
		reply(true, map[string]any{"channels": rec.Channels}, "")

	case "channel/remove":
		channelLogin, _ := req["channel"].(string)
		channelLogin = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(channelLogin), "@"))
		rec, ok := s.store.Get(accName)
		if !ok {
			reply(false, nil, fmt.Sprintf("account %q not found", accName))
			return
		}
		filtered := make([]config.ChannelTarget, 0, len(rec.Channels))
		for _, ch := range rec.Channels {
			if !strings.EqualFold(ch.Login, channelLogin) && ch.ID != channelLogin {
				filtered = append(filtered, ch)
			}
		}
		rec.Channels = filtered
		if err := s.store.Upsert(rec); err != nil {
			reply(false, nil, err.Error())
			return
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr != nil {
			mgr.UpdateRecord(rec)
		}
		s.PublishAccountsSnapshot()
		reply(true, map[string]any{"channels": rec.Channels}, "")

	case "logs/history":
		limit := 100
		if l, ok := req["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr == nil {
			reply(true, map[string]any{"logs": []any{}}, "")
			return
		}
		reply(true, map[string]any{"logs": mgr.logs.Recent(limit)}, "")

	case "chat/history":
		limit := 100
		if l, ok := req["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr == nil {
			reply(true, map[string]any{"messages": []any{}}, "")
			return
		}
		reply(true, map[string]any{"messages": mgr.chatHistory.Recent(limit)}, "")

	case "events/history":
		limit := 100
		if l, ok := req["limit"].(float64); ok && l > 0 {
			limit = int(l)
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr == nil {
			reply(true, map[string]any{"events": []any{}}, "")
			return
		}
		reply(true, map[string]any{"events": mgr.eventHistory.Recent(limit)}, "")

	case "event/emulate":
		subType, _ := req["type"].(string)
		if subType == "" {
			reply(false, nil, "type is required")
			return
		}
		s.mu.RLock()
		mgr := s.managers[accName]
		s.mu.RUnlock()
		if mgr == nil {
			reply(false, nil, fmt.Sprintf("account %q is not running", accName))
			return
		}
		var evBytes json.RawMessage
		if evObj, ok := req["event"]; ok && evObj != nil {
			evBytes, _ = json.Marshal(evObj)
		} else {
			mgr.mu.RLock()
			uid, login := mgr.rec.Token.UserID, mgr.rec.Token.Login
			mgr.mu.RUnlock()
			evBytes = twitch.SampleEventPayload(subType, uid, login)
		}
		mgr.EmulateEvent(subType, evBytes)
		reply(true, map[string]any{"emulated": subType}, "")

	default:
		reply(false, nil, fmt.Sprintf("unknown system command %q", action))
	}
}

// EventRecord stores a normalized channel event for history queries.
type EventRecord struct {
	Timestamp string `json:"ts"`
	Type      string `json:"type"`
	Subtopic  string `json:"subtopic"`
	Emulated  bool   `json:"emulated,omitempty"`
	Payload   any    `json:"payload"`
}

// Manager coordinates one Twitch account across auth, EventSub, Helix, and MQTT.
type Manager struct {
	cfg        config.Config
	store      *config.StateStore
	oauth      *auth.Manager
	mq         mqtt.Publisher
	bots       *normalize.BotRegistry
	onPing     func(helixClient *helix.Client, broadcasterID, selfID, replyToID string)
	onSnapshot func()

	mu          sync.RWMutex
	rec         config.AccountRecord
	wsConnected bool
	activeSubs  int
	cancel      context.CancelFunc

	helix        *helix.Client
	es           *eventsub.Client
	logs         *logbus.RingBuffer[logbus.LogEntry]
	chatHistory  *logbus.RingBuffer[normalize.ChatMessage]
	eventHistory *logbus.RingBuffer[EventRecord]
}

func newManager(cfg config.Config, store *config.StateStore, oauth *auth.Manager, mq mqtt.Publisher, rec config.AccountRecord, onSnapshot func()) *Manager {
	m := &Manager{
		cfg:          cfg,
		store:        store,
		oauth:        oauth,
		mq:           mq,
		onSnapshot:   onSnapshot,
		rec:          rec,
		logs:         logbus.NewRingBuffer[logbus.LogEntry](300),
		chatHistory:  logbus.NewRingBuffer[normalize.ChatMessage](200),
		eventHistory: logbus.NewRingBuffer[EventRecord](250),
	}
	m.helix = helix.NewClient(func() string {
		cid, _ := store.GetTwitchApp()
		return cid
	}, m)
	m.es = eventsub.NewClient(m.helix, m.onEventSub, m.onWSState, m.Log)
	return m
}

// Start launches token validation, MQTT command subscription, and the EventSub loop.
func (m *Manager) Start(parentCtx context.Context) {
	ctx, cancel := context.WithCancel(parentCtx)
	m.mu.Lock()
	m.cancel = cancel
	baseTopic := m.rec.BaseTopic
	m.mu.Unlock()

	_ = m.mq.Subscribe(baseTopic+"/cmd/#", m.handleCommand)

	// Validate/refresh token on startup to introspect live scopes.
	go func() {
		m.validateAndPublishCapabilities(ctx)
		m.mu.RLock()
		rec := m.rec
		m.mu.RUnlock()
		m.es.UpdateTarget(rec.Token.UserID, rec.Token.Scopes, rec.Channels)
		m.es.Run(ctx)
	}()
}

// Stop halts the account's EventSub loop and unsubscribes its MQTT command topic.
func (m *Manager) Stop() {
	m.mu.Lock()
	cancel := m.cancel
	baseTopic := m.rec.BaseTopic
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	_ = m.mq.Unsubscribe(baseTopic + "/cmd/#")
	_ = m.mq.PublishJSON(baseTopic+"/status", true, map[string]any{
		"online":       false,
		"ws_connected": false,
	})
}

// UpdateRecord hot-updates channels/settings and re-syncs EventSub subscriptions.
func (m *Manager) UpdateRecord(rec config.AccountRecord) {
	m.mu.Lock()
	m.rec = rec
	m.mu.Unlock()
	m.es.UpdateTarget(rec.Token.UserID, rec.Token.Scopes, rec.Channels)
	m.publishStatus()
	m.Log("info", "config", "Updated account channels/config", map[string]any{"channels": rec.Channels})
}

// WSStatus returns the account's current WebSocket status and active subscription count.
func (m *Manager) WSStatus() (bool, int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.wsConnected, m.activeSubs
}

// AccessToken returns a valid access token, refreshing if near expiry.
func (m *Manager) AccessToken(ctx context.Context) (string, error) {
	m.mu.RLock()
	tok := m.rec.Token
	m.mu.RUnlock()

	if tok.AccessToken != "" && time.Until(tok.ExpiresAt) > 2*time.Minute {
		return tok.AccessToken, nil
	}
	return m.Refresh(ctx)
}

// Refresh refreshes the account's OAuth token, saves it, and republishes capabilities.
func (m *Manager) Refresh(ctx context.Context) (string, error) {
	m.mu.RLock()
	refreshTok := m.rec.Token.RefreshToken
	m.mu.RUnlock()

	if m.oauth == nil || refreshTok == "" {
		return "", fmt.Errorf("cannot refresh token for account %q", m.rec.Name)
	}
	newTok, err := m.oauth.RefreshToken(ctx, refreshTok)
	if err != nil {
		m.Log("error", "auth", fmt.Sprintf("Token refresh failed: %v", err), nil)
		return "", err
	}

	m.mu.Lock()
	m.rec.Token = newTok
	rec := m.rec
	m.mu.Unlock()

	_ = m.store.Upsert(rec)
	m.publishCapabilities(rec)
	m.Log("info", "auth", "Refreshed OAuth token", map[string]any{"scopes": len(newTok.Scopes)})
	return newTok.AccessToken, nil
}

// Log records a log entry in the ring buffer and publishes it to <base_topic>/logs.
func (m *Manager) Log(level, category, message string, details any) {
	entry := logbus.NewLogEntry(level, category, message, details)
	m.logs.Add(entry)
	m.mu.RLock()
	base := m.rec.BaseTopic
	m.mu.RUnlock()
	_ = m.mq.PublishJSON(base+"/logs", false, entry)
}

func (m *Manager) validateAndPublishCapabilities(ctx context.Context) {
	m.mu.RLock()
	rec := m.rec
	m.mu.RUnlock()

	if m.oauth != nil && rec.Token.AccessToken != "" {
		val, err := m.oauth.ValidateToken(ctx, rec.Token.AccessToken)
		if err != nil {
			if _, rerr := m.Refresh(ctx); rerr != nil {
				m.Log("error", "auth", fmt.Sprintf("Token validation failed: %v", err), nil)
			}
			return
		}
		m.mu.Lock()
		m.rec.Token.UserID = val.UserID
		m.rec.Token.Login = val.Login
		m.rec.Token.Scopes = val.Scopes
		m.rec.Token.ExpiresAt = time.Now().Add(time.Duration(val.ExpiresIn) * time.Second)
		rec = m.rec
		m.mu.Unlock()
		_ = m.store.Upsert(rec)
	}
	m.publishCapabilities(rec)
}

func (m *Manager) publishCapabilities(rec config.AccountRecord) {
	caps := twitch.EvaluateCapabilities(rec.Token.UserID, rec.Token.Login, rec.Token.Scopes)
	_ = m.mq.PublishJSON(rec.BaseTopic+"/meta/capabilities", true, caps)
}

func (m *Manager) onWSState(connected bool, activeSubs int, err error) {
	m.mu.Lock()
	m.wsConnected = connected
	m.activeSubs = activeSubs
	m.mu.Unlock()
	m.publishStatus()
	if m.onSnapshot != nil {
		m.onSnapshot()
	}
}

func (m *Manager) publishStatus() {
	m.mu.RLock()
	rec := m.rec
	ws := m.wsConnected
	subs := m.activeSubs
	m.mu.RUnlock()

	_ = m.mq.PublishJSON(rec.BaseTopic+"/status", true, map[string]any{
		"online":       true,
		"ws_connected": ws,
		"user_id":      rec.Token.UserID,
		"login":        rec.Token.Login,
		"active_subs":  subs,
		"channels":     rec.Channels,
	})
}

// EmulateEvent injects a synthetic EventSub notification through the full normalizer and MQTT pipeline.
func (m *Manager) EmulateEvent(subType string, event json.RawMessage) {
	rawEnv, _ := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"message_id":        fmt.Sprintf("emu-%d", time.Now().UnixNano()),
			"message_type":      "notification",
			"message_timestamp": time.Now().UTC().Format(time.RFC3339),
			"subscription_type": subType,
			"emulated":          true,
		},
		"payload": map[string]any{
			"subscription": map[string]any{"id": "emulated", "type": subType},
			"event":        json.RawMessage(event),
		},
	})
	m.processEvent(subType, rawEnv, event, true)
}

func (m *Manager) onEventSub(subType string, rawEnvelope json.RawMessage, event json.RawMessage) {
	m.processEvent(subType, rawEnvelope, event, false)
}

func (m *Manager) processEvent(subType string, rawEnvelope json.RawMessage, event json.RawMessage, emulated bool) {
	m.mu.RLock()
	base := m.rec.BaseTopic
	pubRaw := m.rec.PublishRaw
	m.mu.RUnlock()

	if pubRaw && len(rawEnvelope) > 0 {
		_ = m.mq.PublishJSON(base+"/raw/"+subType, false, json.RawMessage(rawEnvelope))
	}

	norm := normalize.EventSub(subType, event)
	if msg, ok := norm.Payload.(normalize.ChatMessage); ok {
		if m.bots != nil {
			if bot := m.bots.Lookup(msg.User.ID, msg.User.Login); bot != nil {
				msg.Bot = bot
				norm.Payload = msg
			}
		}
		m.chatHistory.Add(msg)
		if !emulated && (msg.Bot == nil || !msg.Bot.IsBot) && strings.EqualFold(strings.TrimSpace(msg.Text), "!ping") {
			m.mu.RLock()
			respondPing := false
			for _, ch := range m.rec.Channels {
				if (msg.Channel.ID != "" && ch.ID == msg.Channel.ID) || strings.EqualFold(ch.Login, msg.Channel.Login) {
					respondPing = ch.RespondToPing
					break
				}
			}
			helixClient := m.helix
			selfID := m.rec.Token.UserID
			onPing := m.onPing
			m.mu.RUnlock()
			if respondPing && helixClient != nil && onPing != nil && msg.Channel.ID != "" && selfID != "" {
				go onPing(helixClient, msg.Channel.ID, selfID, msg.ID)
			}
		}
		if msg.Bot != nil && msg.Bot.IsBot {
			_ = m.mq.PublishJSON(base+"/events/channel.chat.bot_message", false, msg)
			_ = m.mq.PublishJSON(base+"/chat/bot", false, msg)
			m.eventHistory.Add(EventRecord{
				Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
				Type:      "channel.chat.bot_message",
				Subtopic:  "events/channel.chat.bot_message",
				Emulated:  emulated,
				Payload:   msg,
			})
			return
		}
	}

	// Publish every channel event uniformly under <base_topic>/events/<subType>.
	eventTopic := base + "/events/" + subType
	_ = m.mq.PublishJSON(eventTopic, false, norm.Payload)

	// Also publish chat-specific convenience topics (chat/message, chat/notification, etc.).
	if norm.Subtopic != "events/"+subType {
		_ = m.mq.PublishJSON(base+"/"+norm.Subtopic, false, norm.Payload)
	}

	m.eventHistory.Add(EventRecord{
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Type:      subType,
		Subtopic:  "events/" + subType,
		Emulated:  emulated,
		Payload:   norm.Payload,
	})
}

func (m *Manager) handleCommand(topic string, payload []byte) {
	m.mu.RLock()
	rec := m.rec
	m.mu.RUnlock()

	action := strings.TrimPrefix(topic, rec.BaseTopic+"/cmd/")
	var body map[string]any
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &body)
	}
	if body == nil {
		body = make(map[string]any)
	}
	reqID, _ := body["request_id"].(string)

	emitErr := func(code, msg string, missing []string) {
		errPayload := map[string]any{
			"ok":             false,
			"request_id":     reqID,
			"code":           code,
			"action":         action,
			"missing_scopes": missing,
			"message":        msg,
		}
		_ = m.mq.PublishJSON(rec.BaseTopic+"/error", false, errPayload)
		if reqID != "" {
			_ = m.mq.PublishJSON(rec.BaseTopic+"/resp/"+reqID, false, errPayload)
		}
		m.Log("error", "cmd", msg, errPayload)
	}

	spec, known := twitch.LookupCommand(action)
	if !known {
		emitErr("unknown_command", fmt.Sprintf("Unknown command %q", action), nil)
		return
	}

	if missing := twitch.MissingScopes(rec.Token.Scopes, spec.RequiredScopes); len(missing) > 0 {
		emitErr(
			"insufficient_permissions",
			fmt.Sprintf("Account %q lacks required scope(s): %s", rec.Name, strings.Join(missing, ", ")),
			missing,
		)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	data, err := m.executeCommand(ctx, rec, action, body)
	if err != nil {
		emitErr("helix_error", err.Error(), nil)
		return
	}

	m.Log("cmd", action, "Executed command "+action, nil)
	if reqID != "" {
		_ = m.mq.PublishJSON(rec.BaseTopic+"/resp/"+reqID, false, map[string]any{
			"ok":         true,
			"request_id": reqID,
			"action":     action,
			"data":       data,
		})
	}
}

func (m *Manager) executeCommand(ctx context.Context, rec config.AccountRecord, action string, body map[string]any) (any, error) {
	broadcasterID, err := m.resolveTargetChannelID(ctx, rec, body)
	if err != nil {
		return nil, err
	}
	selfID := rec.Token.UserID

	switch action {
	case "chat/send":
		msg, _ := body["message"].(string)
		replyTo, _ := body["reply_to"].(string)
		return m.helix.SendChatMessage(ctx, broadcasterID, selfID, msg, replyTo)

	case "chat/announcement":
		q := url.Values{"broadcaster_id": {broadcasterID}, "moderator_id": {selfID}}
		payload := map[string]any{"message": body["message"], "color": strOr(body["color"], "primary")}
		return m.helix.Do(ctx, http.MethodPost, "/chat/announcements", q, payload, nil)

	case "chat/delete":
		q := url.Values{"broadcaster_id": {broadcasterID}, "moderator_id": {selfID}}
		if mid, _ := body["message_id"].(string); mid != "" {
			q.Set("message_id", mid)
		}
		return m.helix.Do(ctx, http.MethodDelete, "/moderation/chat", q, nil, nil)

	case "chat/clear":
		q := url.Values{"broadcaster_id": {broadcasterID}, "moderator_id": {selfID}}
		return m.helix.Do(ctx, http.MethodDelete, "/moderation/chat", q, nil, nil)

	case "channel/update":
		q := url.Values{"broadcaster_id": {broadcasterID}}
		return m.helix.Do(ctx, http.MethodPatch, "/channels", q, body, nil)

	case "moderation/ban":
		uid, err := m.resolveUserField(ctx, body, "user_id", "user_login")
		if err != nil {
			return nil, err
		}
		banData := map[string]any{"user_id": uid}
		if d, ok := body["duration"].(float64); ok && d > 0 {
			banData["duration"] = int(d)
		}
		if r, ok := body["reason"].(string); ok {
			banData["reason"] = r
		}
		q := url.Values{"broadcaster_id": {broadcasterID}, "moderator_id": {selfID}}
		return m.helix.Do(ctx, http.MethodPost, "/moderation/bans", q, map[string]any{"data": banData}, nil)

	case "moderation/unban":
		uid, err := m.resolveUserField(ctx, body, "user_id", "user_login")
		if err != nil {
			return nil, err
		}
		q := url.Values{"broadcaster_id": {broadcasterID}, "moderator_id": {selfID}, "user_id": {uid}}
		return m.helix.Do(ctx, http.MethodDelete, "/moderation/bans", q, nil, nil)

	case "moderation/shield":
		q := url.Values{"broadcaster_id": {broadcasterID}, "moderator_id": {selfID}}
		return m.helix.Do(ctx, http.MethodPut, "/moderation/shield_mode", q, map[string]any{"is_active": body["is_active"]}, nil)

	case "raid/start":
		toID, err := m.resolveUserField(ctx, body, "to_broadcaster_id", "to_login")
		if err != nil {
			return nil, err
		}
		q := url.Values{"from_broadcaster_id": {broadcasterID}, "to_broadcaster_id": {toID}}
		return m.helix.Do(ctx, http.MethodPost, "/raids", q, nil, nil)

	case "raid/cancel":
		q := url.Values{"broadcaster_id": {broadcasterID}}
		return m.helix.Do(ctx, http.MethodDelete, "/raids", q, nil, nil)

	case "shoutout/send":
		toID, err := m.resolveUserField(ctx, body, "to_broadcaster_id", "to_login")
		if err != nil {
			return nil, err
		}
		q := url.Values{"from_broadcaster_id": {broadcasterID}, "to_broadcaster_id": {toID}, "moderator_id": {selfID}}
		return m.helix.Do(ctx, http.MethodPost, "/chat/shoutouts", q, nil, nil)

	case "poll/create":
		body["broadcaster_id"] = broadcasterID
		return m.helix.Do(ctx, http.MethodPost, "/polls", nil, body, nil)

	case "poll/end":
		body["broadcaster_id"] = broadcasterID
		return m.helix.Do(ctx, http.MethodPatch, "/polls", nil, body, nil)

	case "prediction/create":
		body["broadcaster_id"] = broadcasterID
		return m.helix.Do(ctx, http.MethodPost, "/predictions", nil, body, nil)

	case "prediction/resolve", "prediction/cancel":
		body["broadcaster_id"] = broadcasterID
		if action == "prediction/cancel" {
			body["status"] = "CANCELED"
		} else if _, ok := body["status"]; !ok {
			body["status"] = "RESOLVED"
		}
		return m.helix.Do(ctx, http.MethodPatch, "/predictions", nil, body, nil)

	case "reward/redemption/update":
		q := url.Values{
			"broadcaster_id": {broadcasterID},
			"reward_id":      {strOr(body["reward_id"], "")},
			"id":             {strOr(body["id"], "")},
		}
		return m.helix.Do(ctx, http.MethodPatch, "/channel_points/custom_rewards/redemptions", q, map[string]any{"status": body["status"]}, nil)

	case "clip/create":
		q := url.Values{"broadcaster_id": {broadcasterID}}
		return m.helix.Do(ctx, http.MethodPost, "/clips", q, nil, nil)

	case "marker/create":
		return m.helix.Do(ctx, http.MethodPost, "/streams/markers", nil, map[string]any{"user_id": broadcasterID, "description": body["description"]}, nil)

	case "ads/commercial":
		return m.helix.Do(ctx, http.MethodPost, "/channels/commercial", nil, map[string]any{"broadcaster_id": broadcasterID, "length": body["length"]}, nil)

	case "vip/add":
		uid, err := m.resolveUserField(ctx, body, "user_id", "user_login")
		if err != nil {
			return nil, err
		}
		q := url.Values{"broadcaster_id": {broadcasterID}, "user_id": {uid}}
		return m.helix.Do(ctx, http.MethodPost, "/channels/vips", q, nil, nil)

	case "vip/remove":
		uid, err := m.resolveUserField(ctx, body, "user_id", "user_login")
		if err != nil {
			return nil, err
		}
		q := url.Values{"broadcaster_id": {broadcasterID}, "user_id": {uid}}
		return m.helix.Do(ctx, http.MethodDelete, "/channels/vips", q, nil, nil)

	case "whisper/send":
		toID, err := m.resolveUserField(ctx, body, "to_user_id", "to_login")
		if err != nil {
			return nil, err
		}
		q := url.Values{"from_user_id": {selfID}, "to_user_id": {toID}}
		return m.helix.Do(ctx, http.MethodPost, "/whispers", q, map[string]any{"message": body["message"]}, nil)

	case "api/raw":
		method := strOr(body["method"], http.MethodGet)
		path := strOr(body["path"], "")
		q := url.Values{}
		if qm, ok := body["query"].(map[string]any); ok {
			for k, v := range qm {
				q.Set(k, fmt.Sprint(v))
			}
		}
		return m.helix.Do(ctx, method, path, q, body["body"], nil)
	}

	return nil, fmt.Errorf("unhandled command %q", action)
}

func (m *Manager) resolveTargetChannelID(ctx context.Context, rec config.AccountRecord, body map[string]any) (string, error) {
	if bid, _ := body["broadcaster_id"].(string); bid != "" {
		return bid, nil
	}
	if ch, _ := body["channel"].(string); ch != "" {
		for _, target := range rec.Channels {
			if strings.EqualFold(target.Login, ch) || target.ID == ch {
				return target.ID, nil
			}
		}
		u, err := m.helix.ResolveUser(ctx, ch)
		if err != nil {
			return "", err
		}
		return u.ID, nil
	}
	return rec.Token.UserID, nil
}

func (m *Manager) resolveUserField(ctx context.Context, body map[string]any, idKey, loginKey string) (string, error) {
	if id, _ := body[idKey].(string); id != "" {
		return id, nil
	}
	if login, _ := body[loginKey].(string); login != "" {
		u, err := m.helix.ResolveUser(ctx, login)
		if err != nil {
			return "", err
		}
		return u.ID, nil
	}
	return "", fmt.Errorf("missing %s or %s", idKey, loginKey)
}

func (s *Supervisor) triggerPing(helixClient *helix.Client, broadcasterID, selfID, replyToID string) {
	pingID := fmt.Sprintf("%d", time.Now().UnixNano())
	now := time.Now()

	s.pingMu.Lock()
	if s.pings == nil {
		s.pings = make(map[string]*pendingPing)
	}
	s.pings[pingID] = &pendingPing{
		sentAt: now,
		seen:   make(map[string]bool),
	}
	s.pingMu.Unlock()

	_ = s.mq.PublishJSON(s.sysTopic+"/ping", false, map[string]string{
		"ping_id":    pingID,
		"channel_id": broadcasterID,
	})

	time.Sleep(3 * time.Second)

	s.pingMu.Lock()
	pending := s.pings[pingID]
	delete(s.pings, pingID)
	s.pingMu.Unlock()

	parts := []string{"twidge (0ms)"}
	if pending != nil {
		for _, e := range pending.entries {
			parts = append(parts, fmt.Sprintf("%s (%dms)", e.name, e.rtt.Milliseconds()))
		}
	}
	reply := "Pong: " + strings.Join(parts, ", ")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = helixClient.SendChatMessage(ctx, broadcasterID, selfID, reply, replyToID)
}

func (s *Supervisor) handlePong(_ string, payload []byte) {
	var msg struct {
		PingID string `json:"ping_id"`
		Name   string `json:"name"`
	}
	if err := json.Unmarshal(payload, &msg); err != nil {
		return
	}
	msg.PingID = strings.TrimSpace(msg.PingID)
	msg.Name = strings.TrimSpace(msg.Name)
	if msg.PingID == "" || msg.Name == "" {
		return
	}

	s.pingMu.Lock()
	defer s.pingMu.Unlock()
	p, ok := s.pings[msg.PingID]
	if !ok || p.seen[msg.Name] {
		return
	}
	p.seen[msg.Name] = true
	rtt := time.Since(p.sentAt).Round(time.Millisecond)
	p.entries = append(p.entries, pongEntry{name: msg.Name, rtt: rtt})
}

func strOr(v any, fallback string) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return fallback
}
