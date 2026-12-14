// Package vault simulates the parts of HashiCorp Vault this project needs:
// run tokens with path policies, short-lived leases, revocation, audit.
package vault

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

type AuditEntry struct {
	Time    time.Time `json:"time"`
	Op      string    `json:"op"`
	Path    string    `json:"path,omitempty"`
	LeaseID string    `json:"lease_id,omitempty"`
	Token   string    `json:"token,omitempty"` // first 6 chars only
	Result  string    `json:"result"`
}

type token struct {
	policy map[string]bool
	exp    time.Time
}

type lease struct {
	path    string
	token   string
	data    map[string]string
	exp     time.Time
	revoked bool
}

type Server struct {
	Now func() time.Time // injectable for tests

	admin   string
	mu      sync.Mutex
	secrets map[string]map[string]string
	tokens  map[string]*token
	leases  map[string]*lease
	audit   []AuditEntry
}

func NewServer(admin string, secrets map[string]map[string]string) *Server {
	return &Server{Now: time.Now, admin: admin, secrets: secrets,
		tokens: map[string]*token{}, leases: map[string]*lease{}}
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func (s *Server) log(op, path, lease, tok, result string) {
	if len(tok) > 6 {
		tok = tok[:6]
	}
	s.audit = append(s.audit, AuditEntry{s.Now(), op, path, lease, tok, result})
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /v1/auth/run-token", s.mint)
	m.HandleFunc("POST /v1/lease", s.lease)
	m.HandleFunc("GET /v1/lease/{id}", s.check)
	m.HandleFunc("POST /v1/revoke", s.revoke)
	m.HandleFunc("GET /v1/audit", s.auditLog)
	return m
}

func (s *Server) isAdmin(r *http.Request) bool {
	h := r.Header.Get("X-Vault-Admin")
	if s.admin == "" || h == "" { // fail closed: empty == empty must not authenticate
		return false
	}
	return subtle.ConstantTimeCompare([]byte(h), []byte(s.admin)) == 1
}

// tok returns the caller's live token. Caller holds s.mu.
func (s *Server) tok(r *http.Request) (string, *token) {
	k := r.Header.Get("X-Vault-Token")
	t := s.tokens[k]
	if t == nil || !s.Now().Before(t.exp) {
		return k, nil
	}
	return k, t
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (s *Server) mint(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Policies []string `json:"policies"`
		TTL      string   `json:"ttl"`
	}
	ttl, err := time.ParseDuration("0s")
	if !s.isAdmin(r) {
		reply(w, 403, map[string]string{"error": "admin required"})
		return
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		reply(w, 400, map[string]string{"error": "bad body"})
		return
	}
	if ttl, err = time.ParseDuration(req.TTL); err != nil || ttl <= 0 {
		reply(w, 400, map[string]string{"error": "bad ttl"})
		return
	}
	t := &token{policy: map[string]bool{}, exp: s.Now().Add(ttl)}
	for _, p := range req.Policies {
		t.policy[p] = true
	}
	k := randHex(16)
	s.mu.Lock()
	s.tokens[k] = t
	s.log("mint", "", "", k, "ok")
	s.mu.Unlock()
	reply(w, 200, map[string]string{"token": k})
}

func (s *Server) lease(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Path string `json:"path"`
		TTL  string `json:"ttl"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		reply(w, 400, map[string]string{"error": "bad body"})
		return
	}
	ttl, err := time.ParseDuration(req.TTL)
	if err != nil || ttl <= 0 {
		reply(w, 400, map[string]string{"error": "bad ttl"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k, t := s.tok(r)
	if t == nil || !t.policy[req.Path] {
		s.log("lease", req.Path, "", k, "denied")
		reply(w, 403, map[string]string{"error": "denied"})
		return
	}
	data, ok := s.secrets[req.Path]
	if !ok {
		s.log("lease", req.Path, "", k, "not_found")
		reply(w, 404, map[string]string{"error": "no such secret"})
		return
	}
	exp := s.Now().Add(ttl)
	if exp.After(t.exp) {
		exp = t.exp // lease never outlives its token
	}
	id := randHex(8)
	s.leases[id] = &lease{path: req.Path, token: k, data: data, exp: exp}
	s.log("lease", req.Path, id, k, "ok")
	reply(w, 200, map[string]any{"lease_id": id, "data": data, "expires_at": exp})
}

// check: 200 while the lease is live, 410 once revoked or expired.
func (s *Server) check(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, t := s.tok(r)
	l := s.leases[r.PathValue("id")]
	if t == nil || l == nil || l.token != k {
		reply(w, 403, map[string]string{"error": "denied"})
		return
	}
	if l.revoked || !s.Now().Before(l.exp) {
		reply(w, 410, map[string]string{"error": "lease gone"})
		return
	}
	reply(w, 200, map[string]any{"path": l.path, "expires_at": l.exp})
}

func (s *Server) revoke(w http.ResponseWriter, r *http.Request) {
	var req struct {
		LeaseID string `json:"lease_id"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		reply(w, 400, map[string]string{"error": "bad body"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k, _ := s.tok(r) // expired token may still revoke its own lease
	l := s.leases[req.LeaseID]
	if l == nil || l.token != k {
		s.log("revoke", "", req.LeaseID, k, "denied")
		reply(w, 403, map[string]string{"error": "denied"})
		return
	}
	l.revoked = true
	l.data = nil
	s.log("revoke", l.path, req.LeaseID, k, "ok")
	reply(w, 200, map[string]string{"status": "revoked"})
}

func (s *Server) auditLog(w http.ResponseWriter, r *http.Request) {
	if !s.isAdmin(r) {
		reply(w, 403, map[string]string{"error": "admin required"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply(w, 200, s.audit)
}
