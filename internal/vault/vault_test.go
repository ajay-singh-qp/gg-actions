package vault

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const secretVal = "AKIA-SUPER-SECRET"

func setup(t *testing.T) (*Server, *Client, string, func(time.Duration)) {
	s := NewServer("adm", map[string]map[string]string{
		"aws/deploy": {"KEY": secretVal}, "other/x": {"K": "v"}})
	now := time.Now()
	s.Now = func() time.Time { return now }
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	tok, err := MintToken(context.Background(), ts.URL, "adm", []string{"aws/deploy"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return s, &Client{Addr: ts.URL, Token: tok}, ts.URL, func(d time.Duration) { now = now.Add(d) }
}

func TestLeaseLifecycle(t *testing.T) {
	ctx := context.Background()
	_, c, addr, _ := setup(t)
	if _, err := MintToken(ctx, addr, "wrong", nil, time.Minute); err == nil {
		t.Fatal("mint without admin")
	}
	l, err := c.Lease(ctx, "aws/deploy", 30*time.Second)
	if err != nil || l.Data["KEY"] != secretVal {
		t.Fatal(err, l)
	}
	if ok, _ := c.Valid(ctx, l.ID); !ok {
		t.Fatal("lease should be live")
	}
	if err := c.Revoke(ctx, l.ID); err != nil {
		t.Fatal(err)
	}
	if ok, _ := c.Valid(ctx, l.ID); ok {
		t.Fatal("lease live after revoke")
	}
}

func TestPolicyDenied(t *testing.T) {
	_, c, _, _ := setup(t)
	if _, err := c.Lease(context.Background(), "other/x", time.Second); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("want 403, got %v", err)
	}
	bad := &Client{Addr: c.Addr, Token: "nope"}
	if _, err := bad.Lease(context.Background(), "aws/deploy", time.Second); err == nil {
		t.Fatal("bogus token accepted")
	}
}

func TestExpiry(t *testing.T) {
	ctx := context.Background()
	_, c, _, adv := setup(t)
	l, _ := c.Lease(ctx, "aws/deploy", 10*time.Second)
	adv(11 * time.Second)
	if ok, _ := c.Valid(ctx, l.ID); ok {
		t.Fatal("lease live after ttl")
	}
	adv(time.Minute) // token expired
	if _, err := c.Lease(ctx, "aws/deploy", time.Second); err == nil {
		t.Fatal("expired token accepted")
	}
}

func TestLeaseCappedByToken(t *testing.T) {
	_, c, _, _ := setup(t)
	l, _ := c.Lease(context.Background(), "aws/deploy", time.Hour)
	if time.Until(l.ExpiresAt) > 2*time.Minute {
		t.Fatalf("lease outlives token: %v", l.ExpiresAt)
	}
}

func TestAuditHasNoSecrets(t *testing.T) {
	ctx := context.Background()
	s, c, addr, _ := setup(t)
	l, _ := c.Lease(ctx, "aws/deploy", time.Second)
	c.Revoke(ctx, l.ID)
	c.Lease(ctx, "other/x", time.Second)
	a, err := Audit(ctx, addr, "adm")
	if err != nil || len(a) != 4 { // mint, lease, revoke, denied
		t.Fatal(err, len(a))
	}
	b, _ := json.Marshal(s.audit)
	if strings.Contains(string(b), secretVal) {
		t.Fatal("secret in audit")
	}
	if _, err := Audit(ctx, addr, "bad"); err == nil {
		t.Fatal("audit without admin")
	}
}

func TestEmptyAdminFailsClosed(t *testing.T) {
	ts := httptest.NewServer(NewServer("", nil).Handler())
	defer ts.Close()
	if _, err := MintToken(context.Background(), ts.URL, "", []string{"x"}, time.Minute); err == nil {
		t.Fatal("empty admin secret authenticated")
	}
	if _, err := Audit(context.Background(), ts.URL, ""); err == nil {
		t.Fatal("empty admin secret read audit")
	}
}
