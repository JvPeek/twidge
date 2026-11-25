package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"twidge/internal/config"
)

// ScopePresets maps friendly preset names to Twitch OAuth scope lists.
var ScopePresets = map[string][]string{
	"broadcaster": {
		"user:read:chat",
		"user:write:chat",
		"user:read:whispers",
		"user:manage:whispers",
		"channel:read:subscriptions",
		"channel:read:redemptions",
		"channel:manage:redemptions",
		"channel:read:polls",
		"channel:manage:polls",
		"channel:read:predictions",
		"channel:manage:predictions",
		"channel:read:hype_train",
		"channel:read:ads",
		"channel:edit:commercial",
		"channel:manage:broadcast",
		"channel:manage:raids",
		"channel:manage:vips",
		"channel:moderate",
		"bits:read",
		"clips:edit",
		"moderator:read:followers",
		"moderator:manage:chat_messages",
		"moderator:manage:announcements",
		"moderator:manage:banned_users",
		"moderator:manage:shoutouts",
		"moderator:manage:shield_mode",
	},
	"bot": {
		"user:read:chat",
		"user:write:chat",
		"user:bot",
		"channel:bot",
		"user:manage:whispers",
		"moderator:read:followers",
		"moderator:manage:chat_messages",
		"moderator:manage:announcements",
		"moderator:manage:banned_users",
		"moderator:manage:shoutouts",
		"moderator:manage:shield_mode",
	},
	"minimal": {
		"user:read:chat",
		"user:write:chat",
	},
}

type pendingAuth struct {
	AccountName string
	BaseTopic   string
	CreatedAt   time.Time
}

// CallbackResult is returned after completing the OAuth code exchange and validation.
type CallbackResult struct {
	AccountName string
	BaseTopic   string
	Token       config.TokenData
}

// ValidateResponse matches Twitch GET /oauth2/validate.
type ValidateResponse struct {
	ClientID  string   `json:"client_id"`
	Login     string   `json:"login"`
	Scopes    []string `json:"scopes"`
	UserID    string   `json:"user_id"`
	ExpiresIn int      `json:"expires_in"`
}

// CredentialsProvider returns the current Twitch ClientID and ClientSecret.
type CredentialsProvider func() (clientID, clientSecret string)

// Manager handles Twitch OAuth2 flows, token refreshes, and scope validation.
type Manager struct {
	creds       CredentialsProvider
	redirectURI string
	authBaseURL string
	httpClient  *http.Client

	mu      sync.Mutex
	pending map[string]pendingAuth
}

// NewManager creates an OAuth Manager.
func NewManager(creds CredentialsProvider, publicURL string) *Manager {
	return &Manager{
		creds:       creds,
		redirectURI: strings.TrimRight(publicURL, "/") + "/auth/callback",
		authBaseURL: "https://id.twitch.tv/oauth2",
		httpClient:  &http.Client{Timeout: 15 * time.Second},
		pending:     make(map[string]pendingAuth),
	}
}

// RedirectURI returns the configured OAuth callback URL.
func (m *Manager) RedirectURI() string {
	return m.redirectURI
}

// StartAuthURL builds a Twitch authorization URL and registers CSRF state.
func (m *Manager) StartAuthURL(accountName, baseTopic, preset, customScopes string) (string, error) {
	clientID, clientSecret := m.creds()
	if clientID == "" || clientSecret == "" {
		return "", errors.New("Twitch Client ID and Client Secret must be configured first")
	}
	accountName = strings.TrimSpace(accountName)
	baseTopic = strings.Trim(strings.TrimSpace(baseTopic), "/")
	if accountName == "" {
		return "", errors.New("account name is required")
	}
	if baseTopic == "" {
		baseTopic = "twidge/" + accountName
	}

	scopes := resolveScopes(preset, customScopes)
	state, err := randomState()
	if err != nil {
		return "", err
	}

	m.mu.Lock()
	// Prune expired pending states (>10m).
	now := time.Now()
	for k, v := range m.pending {
		if now.Sub(v.CreatedAt) > 10*time.Minute {
			delete(m.pending, k)
		}
	}
	m.pending[state] = pendingAuth{
		AccountName: accountName,
		BaseTopic:   baseTopic,
		CreatedAt:   now,
	}
	m.mu.Unlock()

	q := url.Values{}
	q.Set("client_id", clientID)
	q.Set("redirect_uri", m.redirectURI)
	q.Set("response_type", "code")
	q.Set("scope", strings.Join(scopes, " "))
	q.Set("state", state)
	q.Set("force_verify", "true")

	return m.authBaseURL + "/authorize?" + q.Encode(), nil
}

// HandleCallback exchanges the authorization code and validates the resulting token.
func (m *Manager) HandleCallback(ctx context.Context, code, state string) (CallbackResult, error) {
	m.mu.Lock()
	p, ok := m.pending[state]
	if ok {
		delete(m.pending, state)
	}
	m.mu.Unlock()

	if !ok || time.Since(p.CreatedAt) > 10*time.Minute {
		return CallbackResult{}, errors.New("invalid or expired OAuth state")
	}

	clientID, clientSecret := m.creds()
	form := url.Values{}
	form.Set("client_id", clientID)
	form.Set("client_secret", clientSecret)
	form.Set("code", code)
	form.Set("grant_type", "authorization_code")
	form.Set("redirect_uri", m.redirectURI)

	tok, err := m.postToken(ctx, form)
	if err != nil {
		return CallbackResult{}, err
	}
	val, err := m.ValidateToken(ctx, tok.AccessToken)
	if err != nil {
		return CallbackResult{}, fmt.Errorf("validate new token: %w", err)
	}
	tok.UserID = val.UserID
	tok.Login = val.Login
	tok.Scopes = val.Scopes

	return CallbackResult{
		AccountName: p.AccountName,
		BaseTopic:   p.BaseTopic,
		Token:       tok,
	}, nil
}

// RefreshToken exchanges a refresh token for a fresh access token and validates it.
func (m *Manager) RefreshToken(ctx context.Context, refreshToken string) (config.TokenData, error) {
	if refreshToken == "" {
		return config.TokenData{}, errors.New("no refresh token available")
	}
	clientID, clientSecret := m.creds()
	form := url.Values{}
	form.Set("client_id", clientID)
	form.Set("client_secret", clientSecret)
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshToken)

	tok, err := m.postToken(ctx, form)
	if err != nil {
		return config.TokenData{}, err
	}
	val, err := m.ValidateToken(ctx, tok.AccessToken)
	if err != nil {
		return config.TokenData{}, err
	}
	tok.UserID = val.UserID
	tok.Login = val.Login
	tok.Scopes = val.Scopes
	return tok, nil
}

// ValidateToken calls Twitch /oauth2/validate to retrieve live scopes and user identity.
func (m *Manager) ValidateToken(ctx context.Context, accessToken string) (ValidateResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.authBaseURL+"/validate", nil)
	if err != nil {
		return ValidateResponse{}, err
	}
	req.Header.Set("Authorization", "OAuth "+accessToken)

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return ValidateResponse{}, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return ValidateResponse{}, fmt.Errorf("validate failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var out ValidateResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return ValidateResponse{}, err
	}
	return out, nil
}

type tokenResponse struct {
	AccessToken  string   `json:"access_token"`
	RefreshToken string   `json:"refresh_token"`
	ExpiresIn    int      `json:"expires_in"`
	Scope        []string `json:"scope"`
}

func (m *Manager) postToken(ctx context.Context, form url.Values) (config.TokenData, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.authBaseURL+"/token", strings.NewReader(form.Encode()))
	if err != nil {
		return config.TokenData{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return config.TokenData{}, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return config.TokenData{}, fmt.Errorf("token exchange failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tr tokenResponse
	if err := json.Unmarshal(body, &tr); err != nil {
		return config.TokenData{}, err
	}
	return config.TokenData{
		AccessToken:  tr.AccessToken,
		RefreshToken: tr.RefreshToken,
		ExpiresAt:    time.Now().Add(time.Duration(tr.ExpiresIn) * time.Second),
		Scopes:       tr.Scope,
	}, nil
}

func resolveScopes(preset, custom string) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}

	if list, ok := ScopePresets[strings.ToLower(strings.TrimSpace(preset))]; ok {
		for _, s := range list {
			add(s)
		}
	} else if strings.TrimSpace(custom) == "" {
		for _, s := range ScopePresets["broadcaster"] {
			add(s)
		}
	}
	for _, s := range strings.FieldsFunc(custom, func(r rune) bool { return r == ' ' || r == ',' }) {
		add(s)
	}
	return out
}

func randomState() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
