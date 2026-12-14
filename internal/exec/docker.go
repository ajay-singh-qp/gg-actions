// Package exec runs one job in a hardened Docker container.
package exec

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"gg-actions/internal/pipeline"
)

// Spec is everything needed to run one job attempt.
type Spec struct {
	RunID string
	Name  string
	Job   *pipeline.Job
	Work  string   // host dir mounted at /workspace
	Out   string   // host dir mounted at /out (reports)
	Env   []string // KEY=VALUE, non-secret only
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
	}
	return out, err
}

func runOnce(ctx context.Context, s Spec) ([]byte, error) {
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
