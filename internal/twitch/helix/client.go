package helix

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// TokenProvider supplies and refreshes OAuth access tokens for an account.
type TokenProvider interface {
	AccessToken(ctx context.Context) (string, error)
	Refresh(ctx context.Context) (string, error)
}

// APIError represents an HTTP error returned by Twitch Helix.
type APIError struct {
	StatusCode int    `json:"status"`
	ErrorText  string `json:"error"`
	Message    string `json:"message"`
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("helix %d (%s): %s", e.StatusCode, e.ErrorText, e.Message)
	}
	return fmt.Sprintf("helix %d", e.StatusCode)
}

// User represents a Twitch user returned by GET /helix/users.
type User struct {
	ID          string `json:"id"`
	Login       string `json:"login"`
	DisplayName string `json:"display_name"`
}

// Client calls Twitch Helix REST endpoints with automatic token refresh and user caching.
type Client struct {
	baseURL          string
	clientIDProvider func() string
	tokens           TokenProvider
	httpClient       *http.Client

	cacheMu   sync.RWMutex
	userCache map[string]User // keyed by lowercase login
}

// NewClient constructs a Helix API client.
func NewClient(clientIDProvider func() string, tokens TokenProvider) *Client {
	return &Client{
		baseURL:          "https://api.twitch.tv/helix",
		clientIDProvider: clientIDProvider,
		tokens:           tokens,
		httpClient:       &http.Client{Timeout: 15 * time.Second},
		userCache:        make(map[string]User),
	}
}

// SetBaseURL overrides the Helix base URL (for testing).
func (c *Client) SetBaseURL(u string) {
	c.baseURL = strings.TrimRight(u, "/")
}

// Do executes an authenticated Helix request with 401 refresh-and-retry and 429 backoff.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, body any, out any) (json.RawMessage, error) {
	var bodyBytes []byte
	if body != nil {
		var err error
		bodyBytes, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}

	fullURL := c.baseURL + "/" + strings.TrimPrefix(path, "/")
	if len(query) > 0 {
		fullURL += "?" + query.Encode()
	}

	tok, err := c.tokens.AccessToken(ctx)
	if err != nil {
		return nil, err
	}

	for attempt := 0; attempt < 3; attempt++ {
		var r io.Reader
		if bodyBytes != nil {
			r = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(ctx, strings.ToUpper(method), fullURL, r)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Client-Id", c.clientIDProvider())
		if bodyBytes != nil {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		respBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			newTok, rerr := c.tokens.Refresh(ctx)
			if rerr == nil {
				tok = newTok
				continue
			}
		}

		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			wait := time.Second
			if resetStr := resp.Header.Get("Ratelimit-Reset"); resetStr != "" {
				if resetUnix, perr := strconv.ParseInt(resetStr, 10, 64); perr == nil {
					if d := time.Until(time.Unix(resetUnix, 0)); d > 0 && d <= 10*time.Second {
						wait = d
					}
				}
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
				continue
			}
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			apiErr := &APIError{StatusCode: resp.StatusCode}
			_ = json.Unmarshal(respBytes, apiErr)
			if apiErr.Message == "" {
				apiErr.Message = strings.TrimSpace(string(respBytes))
			}
			return nil, apiErr
		}

		if out != nil && len(respBytes) > 0 {
			if err := json.Unmarshal(respBytes, out); err != nil {
				return respBytes, err
			}
		}
		return json.RawMessage(respBytes), nil
	}

	return nil, fmt.Errorf("helix request failed after retries")
}

// ResolveUser resolves a Twitch login name to a User (with in-memory caching).
func (c *Client) ResolveUser(ctx context.Context, login string) (User, error) {
	key := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(login), "@"))
	if key == "" {
		return User{}, fmt.Errorf("empty login")
	}

	c.cacheMu.RLock()
	if u, ok := c.userCache[key]; ok {
		c.cacheMu.RUnlock()
		return u, nil
	}
	c.cacheMu.RUnlock()

	q := url.Values{}
	q.Set("login", key)
	var resp struct {
		Data []User `json:"data"`
	}
	if _, err := c.Do(ctx, http.MethodGet, "/users", q, nil, &resp); err != nil {
		return User{}, err
	}
	if len(resp.Data) == 0 {
		return User{}, fmt.Errorf("twitch user %q not found", key)
	}
	u := resp.Data[0]
	c.cacheMu.Lock()
	c.userCache[key] = u
	c.cacheMu.Unlock()
	return u, nil
}

// CreateEventSubSubscription creates a WebSocket EventSub subscription.
func (c *Client) CreateEventSubSubscription(ctx context.Context, subType, version string, condition map[string]string, sessionID string) (string, error) {
	payload := map[string]any{
		"type":      subType,
		"version":   version,
		"condition": condition,
		"transport": map[string]string{
			"method":     "websocket",
			"session_id": sessionID,
		},
	}
	var resp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if _, err := c.Do(ctx, http.MethodPost, "/eventsub/subscriptions", nil, payload, &resp); err != nil {
		return "", err
	}
	if len(resp.Data) > 0 {
		return resp.Data[0].ID, nil
	}
	return "", nil
}

// DeleteEventSubSubscription removes an EventSub subscription by ID.
func (c *Client) DeleteEventSubSubscription(ctx context.Context, id string) error {
	q := url.Values{}
	q.Set("id", id)
	_, err := c.Do(ctx, http.MethodDelete, "/eventsub/subscriptions", q, nil, nil)
	return err
}

// SendChatMessage sends a chat message via POST /helix/chat/messages.
func (c *Client) SendChatMessage(ctx context.Context, broadcasterID, senderID, message, replyParentID string) (json.RawMessage, error) {
	body := map[string]any{
		"broadcaster_id": broadcasterID,
		"sender_id":      senderID,
		"message":        message,
	}
	if replyParentID != "" {
		body["reply_parent_message_id"] = replyParentID
	}
	return c.Do(ctx, http.MethodPost, "/chat/messages", nil, body, nil)
}
