package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Config holds daemon-level settings loaded from environment variables.
type Config struct {
	ClientID     string
	ClientSecret string
	MQTTURL      string
	MQTTUser     string
	MQTTPass     string
	HTTPAddr     string
	PublicURL    string
	SysTopic     string
	DataDir      string
}

// LoadFromEnv reads daemon configuration from TWIDGE_* environment variables.
func LoadFromEnv() Config {
	return Config{
		ClientID:     strings.TrimSpace(os.Getenv("TWIDGE_CLIENT_ID")),
		ClientSecret: strings.TrimSpace(os.Getenv("TWIDGE_CLIENT_SECRET")),
		MQTTURL:      envOr("TWIDGE_MQTT_URL", "tcp://localhost:1883"),
		MQTTUser:     os.Getenv("TWIDGE_MQTT_USER"),
		MQTTPass:     os.Getenv("TWIDGE_MQTT_PASS"),
		HTTPAddr:     envOr("TWIDGE_HTTP_ADDR", ":7342"),
		PublicURL:    strings.TrimRight(envOr("TWIDGE_PUBLIC_URL", "http://localhost:7342"), "/"),
		SysTopic:     strings.Trim(envOr("TWIDGE_SYS_TOPIC", "twidge/_sys"), "/"),
		DataDir:      envOr("TWIDGE_DATA_DIR", "./data"),
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// TokenData stores OAuth2 credentials and introspected identity for an account.
type TokenData struct {
	AccessToken  string    `json:"access_token"`
	RefreshToken string    `json:"refresh_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	UserID       string    `json:"user_id"`
	Login        string    `json:"login"`
	Scopes       []string  `json:"scopes"`
}

// ChannelTarget represents a Twitch channel monitored by an account.
type ChannelTarget struct {
	ID    string `json:"id"`
	Login string `json:"login"`
}

// AccountRecord represents a persisted Twitch account configuration and token.
type AccountRecord struct {
	Name          string          `json:"name"`
	BaseTopic     string          `json:"base_topic"`
	Channels      []ChannelTarget `json:"channels"`
	PublishRaw    bool            `json:"publish_raw"`
	RespondToPing bool            `json:"respond_to_ping"`
	Enabled       bool            `json:"enabled"`
	Token         TokenData       `json:"token"`
}

// TwitchAppConfig stores Twitch Developer Application credentials.
type TwitchAppConfig struct {
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
}

type persistedState struct {
	TwitchApp TwitchAppConfig `json:"twitch_app,omitempty"`
	Accounts  []AccountRecord `json:"accounts"`
}

// StateStore provides thread-safe persistent storage for app settings, accounts, and tokens.
type StateStore struct {
	mu        sync.RWMutex
	path      string
	sysTopic  string
	twitchApp TwitchAppConfig
	accounts  map[string]AccountRecord
	order     []string
}

// NewStateStore loads or initializes state.json in dataDir.
func NewStateStore(dataDir, sysTopic string) (*StateStore, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	s := &StateStore{
		path:     filepath.Join(dataDir, "state.json"),
		sysTopic: strings.Trim(sysTopic, "/"),
		accounts: make(map[string]AccountRecord),
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *StateStore) load() error {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read state: %w", err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	var st persistedState
	if err := json.Unmarshal(data, &st); err != nil {
		return fmt.Errorf("parse state: %w", err)
	}
	s.twitchApp = st.TwitchApp
	for _, acc := range st.Accounts {
		s.accounts[acc.Name] = acc
		s.order = append(s.order, acc.Name)
	}
	return nil
}

func (s *StateStore) saveLocked() error {
	st := persistedState{
		TwitchApp: s.twitchApp,
		Accounts:  make([]AccountRecord, 0, len(s.order)),
	}
	for _, name := range s.order {
		if acc, ok := s.accounts[name]; ok {
			st.Accounts = append(st.Accounts, acc)
		}
	}
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return fmt.Errorf("rename state: %w", err)
	}
	return nil
}

// List returns a copy of all accounts in insertion order.
func (s *StateStore) List() []AccountRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]AccountRecord, 0, len(s.order))
	for _, name := range s.order {
		if acc, ok := s.accounts[name]; ok {
			cp := acc
			cp.Channels = append([]ChannelTarget(nil), acc.Channels...)
			cp.Token.Scopes = append([]string(nil), acc.Token.Scopes...)
			out = append(out, cp)
		}
	}
	return out
}

// Get returns a single account by name.
func (s *StateStore) Get(name string) (AccountRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	acc, ok := s.accounts[name]
	if !ok {
		return AccountRecord{}, false
	}
	acc.Channels = append([]ChannelTarget(nil), acc.Channels...)
	acc.Token.Scopes = append([]string(nil), acc.Token.Scopes...)
	return acc, true
}

// Upsert inserts or updates an account after validating its base_topic.
func (s *StateStore) Upsert(rec AccountRecord) error {
	rec.Name = strings.TrimSpace(rec.Name)
	rec.BaseTopic = strings.Trim(strings.TrimSpace(rec.BaseTopic), "/")
	if rec.Name == "" {
		return errors.New("account name is required")
	}
	if err := s.validateBaseTopic(rec.Name, rec.BaseTopic); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for existingName, existing := range s.accounts {
		if existingName != rec.Name && existing.BaseTopic == rec.BaseTopic {
			return fmt.Errorf("base_topic %q already used by account %q", rec.BaseTopic, existingName)
		}
	}
	if _, exists := s.accounts[rec.Name]; !exists {
		s.order = append(s.order, rec.Name)
	}
	s.accounts[rec.Name] = rec
	return s.saveLocked()
}

// Delete removes an account from the store.
func (s *StateStore) Delete(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.accounts[name]; !ok {
		return fmt.Errorf("account %q not found", name)
	}
	delete(s.accounts, name)
	nextOrder := make([]string, 0, len(s.order))
	for _, n := range s.order {
		if n != name {
			nextOrder = append(nextOrder, n)
		}
	}
	s.order = nextOrder
	return s.saveLocked()
}

// GetTwitchApp returns the stored Twitch ClientID and ClientSecret.
func (s *StateStore) GetTwitchApp() (string, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.twitchApp.ClientID, s.twitchApp.ClientSecret
}

// SetTwitchApp persists the Twitch ClientID and ClientSecret.
func (s *StateStore) SetTwitchApp(clientID, clientSecret string) error {
	clientID = strings.TrimSpace(clientID)
	clientSecret = strings.TrimSpace(clientSecret)
	if clientID == "" || clientSecret == "" {
		return errors.New("client_id and client_secret are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.twitchApp = TwitchAppConfig{ClientID: clientID, ClientSecret: clientSecret}
	return s.saveLocked()
}

// SeedTwitchAppFromEnv sets Twitch app credentials from env vars only if not already stored.
func (s *StateStore) SeedTwitchAppFromEnv(clientID, clientSecret string) error {
	clientID = strings.TrimSpace(clientID)
	clientSecret = strings.TrimSpace(clientSecret)
	if clientID == "" || clientSecret == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.twitchApp.ClientID != "" && s.twitchApp.ClientSecret != "" {
		return nil
	}
	s.twitchApp = TwitchAppConfig{ClientID: clientID, ClientSecret: clientSecret}
	return s.saveLocked()
}

func (s *StateStore) validateBaseTopic(name, topic string) error {
	if topic == "" {
		return errors.New("base_topic is required")
	}
	if strings.ContainsAny(topic, "+#") {
		return errors.New("base_topic must not contain MQTT wildcards (+ or #)")
	}
	if topic == s.sysTopic || strings.HasPrefix(topic, s.sysTopic+"/") {
		return fmt.Errorf("base_topic %q conflicts with system topic %q", topic, s.sysTopic)
	}
	return nil
}
