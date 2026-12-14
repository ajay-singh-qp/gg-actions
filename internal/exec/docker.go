// Package exec runs one job in a hardened Docker container.
package exec

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gg-actions/internal/pipeline"
	"gg-actions/internal/vault"
)

// Spec is everything needed to run one job attempt.
type Spec struct {
	RunID string
	Name  string
	Job   *pipeline.Job
	Work  string   // host dir mounted at /workspace
	Out   string   // host dir mounted at /out (reports)
	Env   []string // KEY=VALUE, non-secret only

	Runtime   string        // docker --runtime (e.g. runsc); empty = default
	Vault     *vault.Client // nil: jobs with secrets fail
	SecretDir string        // set per attempt by runOnce; mounted ro at /run/secrets
}

func ContainerName(runID, job string) string { return "gg-" + runID + "-" + job }

// BuildArgs returns the `docker run` argument list. This is the whole isolation policy.
func BuildArgs(s Spec) []string {
	j := s.Job
	user := j.User
	if user == "" {
		user = "65534:65534"
	}
	ws := "ro"
	if j.Workspace == "rw" {
		ws = "rw"
	}
	a := []string{"run", "--rm", "--name", ContainerName(s.RunID, s.Name)}
	if s.Runtime != "" {
		a = append(a, "--runtime", s.Runtime)
	}
	if !j.Network {
		a = append(a, "--network", "none")
	}
	a = append(a,
		"--read-only", "--tmpfs", "/tmp",
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--pids-limit", "256", "--memory", "512m", "--cpus", "1",
		"--user", user,
		"-v", s.Work+":/workspace:"+ws,
		"-v", s.Out+":/out",
		"-w", "/workspace",
	)
	if s.SecretDir != "" {
		a = append(a, "-v", s.SecretDir+":/run/secrets:ro")
	}
	for _, e := range s.Env {
		a = append(a, "-e", e)
	}
	// Entrypoint override so `run` is always a shell command regardless of image.
	return append(a, "--entrypoint", "sh", j.Image, "-c", j.Run)
}

// Run executes the job (with retries), returns combined output. Timeout kills the container.
func Run(ctx context.Context, s Spec) ([]byte, error) {
	var out []byte
	var err error
	for attempt := 0; attempt <= s.Job.Retries; attempt++ {
		out, err = runOnce(ctx, s)
		if err == nil || ctx.Err() != nil {
			break
		}
		if attempt < s.Job.Retries {
			select {
			case <-time.After(Backoff(attempt)):
			case <-ctx.Done():
				return out, err
			}
		}
	}
	return out, err
}

func attempt(ctx context.Context, s Spec) ([]byte, error) {
	tctx, cancel := context.WithTimeout(ctx, s.Job.Timeout)
	defer cancel()
	cmd := exec.Command("docker", BuildArgs(s)...)
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return buf.Bytes(), err
	case <-tctx.Done():
		exec.Command("docker", "kill", ContainerName(s.RunID, s.Name)).Run()
		<-done
		return buf.Bytes(), fmt.Errorf("killed: %w", tctx.Err())
	}
}

// Backoff is the wait before retry n+1: 1s, 2s, 4s, ... capped at 10s.
func Backoff(n int) time.Duration {
	d := time.Second << min(n, 4)
	return min(d, 10*time.Second)
}

// runOnce wraps one attempt with the secret lifecycle: lease -> files -> run -> revoke + wipe.
// Every attempt gets fresh leases; output is redacted before it leaves this function.
func runOnce(ctx context.Context, s Spec) ([]byte, error) {
	cleanup, vals, err := prepareSecrets(ctx, &s)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	out, err := attempt(ctx, s)
	return Redact(out, vals), err
}

func prepareSecrets(ctx context.Context, s *Spec) (cleanup func(), vals []string, err error) {
	cleanup = func() {}
	if len(s.Job.Secrets) == 0 {
		return
	}
	if s.Vault == nil {
		return nil, nil, fmt.Errorf("job %q has secrets but no vault token (set GG_VAULT_TOKEN)", s.Name)
	}
	// Parent 0700 keeps other host users out; leaf dirs/files are world-readable so the
	// container's non-root user can read them (bind mounts keep host perms on Linux).
	// ponytail: not tmpfs (macOS has none); files are zeroed before unlink. Use a tmpfs mount on Linux.
	root, err := os.MkdirTemp("", "gg-sec-")
	if err != nil {
		return nil, nil, err
	}
	dir := filepath.Join(root, "s")
	var leases []string
	cleanup = func() {
		bg, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, id := range leases {
			s.Vault.Revoke(bg, id)
		}
		filepath.WalkDir(root, func(p string, d fs.DirEntry, _ error) error {
			if d != nil && d.Type().IsRegular() {
				// files are 0444: chmod first or the zeroing write silently fails
				if st, e := os.Stat(p); e == nil {
					if e = os.Chmod(p, 0o600); e == nil {
						e = os.WriteFile(p, make([]byte, st.Size()), 0o600)
					}
					if e != nil {
						fmt.Fprintln(os.Stderr, "secret wipe failed:", e)
					}
				}
			}
			return nil
		})
		os.RemoveAll(root)
	}
	fail := func(e error) (func(), []string, error) { cleanup(); return nil, nil, e }
	if err := os.Mkdir(dir, 0o755); err != nil {
		return fail(err)
	}
	ttl := s.Job.Timeout + 10*time.Second
	for _, path := range s.Job.Secrets {
		l, err := s.Vault.Lease(ctx, path, ttl)
		if err != nil {
			return fail(err)
		}
		leases = append(leases, l.ID)
		sub := filepath.Join(dir, strings.ReplaceAll(path, "/", "_"))
		if err := os.Mkdir(sub, 0o755); err != nil {
			return fail(err)
		}
		for k, v := range l.Data {
			if filepath.Base(k) != k || k == ".." {
				return fail(fmt.Errorf("bad secret key %q", k))
			}
			if err := os.WriteFile(filepath.Join(sub, k), []byte(v), 0o444); err != nil {
				return fail(err)
			}
			if v != "" {
				vals = append(vals, v)
			}
		}
	}
	s.SecretDir = dir
	return
}

// Redact masks every secret value in out: exact, trimmed, base64 and URL-escaped forms,
// longest first so a value containing another is masked whole.
func Redact(out []byte, vals []string) []byte {
	seen := map[string]bool{}
	var forms []string
	add := func(f string) {
		if f != "" && !seen[f] {
			seen[f] = true
			forms = append(forms, f)
		}
	}
	for _, v := range vals {
		for _, f := range []string{v, strings.TrimSpace(v)} {
			add(f)
			add(base64.StdEncoding.EncodeToString([]byte(f)))
			add(base64.RawStdEncoding.EncodeToString([]byte(f)))
			add(url.QueryEscape(f))
		}
	}
	sort.Slice(forms, func(i, j int) bool { return len(forms[i]) > len(forms[j]) })
	for _, f := range forms {
		out = bytes.ReplaceAll(out, []byte(f), []byte("***"))
	}
	return out
}

// Dirs makes world-writable work/out dirs (container user is nobody) under a fresh temp root.
func Dirs() (root, work, out string, err error) {
	root, err = os.MkdirTemp("", "gg-run-")
	if err != nil {
		return
	}
	work, out = filepath.Join(root, "work"), filepath.Join(root, "out")
	for _, d := range []string{work, out} {
		if err = os.Mkdir(d, 0o777); err != nil {
			return
		}
		if err = os.Chmod(d, 0o777); err != nil { // bypass umask
			return
		}
	}
	return
}
