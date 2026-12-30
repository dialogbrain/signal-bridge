// Package control asks the control server, the program whose accounts the bridge
// serves, what it knows about them.
package control

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	timeout   = 10 * time.Second
	maxAnswer = 4 << 10
)

// Client asks the control server at one address.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// New returns a client that sends token as a bearer token.
func New(baseURL, token string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http: &http.Client{
			Timeout:       timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Exists says whether the control server still has the account. An account's
// events are given up on its word, so only a plain answer counts: known is false
// for anything but 200 with a boolean "exists".
func (c *Client) Exists(ctx context.Context, accountID string) (exists, known bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.baseURL+"/accounts/"+url.PathEscape(accountID), nil)
	if err != nil {
		return false, false
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return false, false
	}
	// A map, because a struct would also take "Exists" and a null.
	var answer map[string]any
	if err := json.Unmarshal(body, &answer); err != nil {
		return false, false
	}
	exists, known = answer["exists"].(bool)
	return exists, known
}
