package vault

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type Client struct {
	Addr, Token string
	HTTP        *http.Client
}

type Lease struct {
	ID        string            `json:"lease_id"`
	Data      map[string]string `json:"data"`
	ExpiresAt time.Time         `json:"expires_at"`
}

func (c *Client) do(ctx context.Context, method, path string, hdr map[string]string, in, out any) (int, error) {
	var body bytes.Buffer
	if in != nil {
		json.NewEncoder(&body).Encode(in)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Addr+path, &body)
	if err != nil {
		return 0, err
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	h := c.HTTP
	if h == nil {
		h = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := h.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return resp.StatusCode, fmt.Errorf("vault %s %s: HTTP %d", method, path, resp.StatusCode)
	}
	if out != nil {
		return 200, json.NewDecoder(resp.Body).Decode(out)
	}
	return 200, nil
}

func (c *Client) Lease(ctx context.Context, path string, ttl time.Duration) (*Lease, error) {
	var l Lease
	_, err := c.do(ctx, "POST", "/v1/lease", map[string]string{"X-Vault-Token": c.Token},
		map[string]string{"path": path, "ttl": ttl.String()}, &l)
	return &l, err
}

func (c *Client) Revoke(ctx context.Context, id string) error {
	_, err := c.do(ctx, "POST", "/v1/revoke", map[string]string{"X-Vault-Token": c.Token},
		map[string]string{"lease_id": id}, nil)
	return err
}

// Valid reports whether the lease is still live (false on 410).
func (c *Client) Valid(ctx context.Context, id string) (bool, error) {
	code, err := c.do(ctx, "GET", "/v1/lease/"+id, map[string]string{"X-Vault-Token": c.Token}, nil, nil)
	if code == 410 {
		return false, nil
	}
	return err == nil, err
}

func MintToken(ctx context.Context, addr, admin string, policies []string, ttl time.Duration) (string, error) {
	c := &Client{Addr: addr}
	var out struct {
		Token string `json:"token"`
	}
	_, err := c.do(ctx, "POST", "/v1/auth/run-token", map[string]string{"X-Vault-Admin": admin},
		map[string]any{"policies": policies, "ttl": ttl.String()}, &out)
	return out.Token, err
}

func Audit(ctx context.Context, addr, admin string) ([]AuditEntry, error) {
	var out []AuditEntry
	_, err := (&Client{Addr: addr}).do(ctx, "GET", "/v1/audit", map[string]string{"X-Vault-Admin": admin}, nil, &out)
	return out, err
}
