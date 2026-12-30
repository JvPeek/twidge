package normalize

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

const DefaultBotsURL = "https://jvpeek.de/bots.json"

// BotInfo identifies a known Twitch bot account and its owner.
type BotInfo struct {
	IsBot   bool   `json:"is_bot"`
	Owner   string `json:"owner,omitempty"`
	OwnerID string `json:"owner_id,omitempty"`
}

// BotEntry matches the schema served at https://jvpeek.de/bots.json.
type BotEntry struct {
	Name    string `json:"name"`
	BotID   string `json:"bot_id"`
	Owner   string `json:"owner"`
	OwnerID string `json:"owner_id"`
}

// BotRegistry caches known bots from a remote bots.json endpoint.
type BotRegistry struct {
	url    string
	client *http.Client

	mu     sync.RWMutex
	byID   map[string]BotInfo
	byName map[string]BotInfo
}

// NewBotRegistry creates a BotRegistry pointing at url (defaults to DefaultBotsURL).
func NewBotRegistry(url string) *BotRegistry {
	if strings.TrimSpace(url) == "" {
		url = DefaultBotsURL
	}
	return &BotRegistry{
		url:    url,
		client: &http.Client{Timeout: 8 * time.Second},
		byID:   make(map[string]BotInfo),
		byName: make(map[string]BotInfo),
	}
}

// StartAutoRefresh loads bots.json immediately and refreshes it every hour until ctx is done.
func (r *BotRegistry) StartAutoRefresh(ctx context.Context) {
	go func() {
		_ = r.Refresh(ctx)
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = r.Refresh(ctx)
			}
		}
	}()
}

// Refresh fetches the remote bots.json list and updates the in-memory lookup maps.
func (r *BotRegistry) Refresh(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.url, nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil
	}
	var entries []BotEntry
	if err := json.NewDecoder(resp.Body).Decode(&entries); err != nil {
		return err
	}
	r.LoadEntries(entries)
	return nil
}

// LoadEntries replaces the cached bot lookup maps with entries.
func (r *BotRegistry) LoadEntries(entries []BotEntry) {
	byID := make(map[string]BotInfo, len(entries))
	byName := make(map[string]BotInfo, len(entries))
	for _, e := range entries {
		info := BotInfo{
			IsBot:   true,
			Owner:   strings.TrimSpace(e.Owner),
			OwnerID: strings.TrimSpace(e.OwnerID),
		}
		if id := strings.TrimSpace(e.BotID); id != "" {
			byID[id] = info
		}
		if name := strings.ToLower(strings.TrimSpace(e.Name)); name != "" {
			byName[name] = info
		}
	}
	r.mu.Lock()
	r.byID = byID
	r.byName = byName
	r.mu.Unlock()
}

// Lookup returns BotInfo if userID or login matches a known bot, or nil otherwise.
func (r *BotRegistry) Lookup(userID, login string) *BotInfo {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if id := strings.TrimSpace(userID); id != "" {
		if info, ok := r.byID[id]; ok {
			copyInfo := info
			return &copyInfo
		}
	}
	if name := strings.ToLower(strings.TrimSpace(login)); name != "" {
		if info, ok := r.byName[name]; ok {
			copyInfo := info
			return &copyInfo
		}
	}
	return nil
}
