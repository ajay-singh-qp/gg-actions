//go:build integration

package exec

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"gg-actions/internal/pipeline"
)

func TestDockerHardened(t *testing.T) {
	root, w, o, err := Dirs()
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	run := func(cmd string, j pipeline.Job) (string, error) {
		j.Image, j.Run, j.Timeout = "alpine:3.19", cmd, 20*time.Second
		out, err := Run(context.Background(), Spec{RunID: "it", Name: "t", Job: &j, Work: w, Out: o})
		return string(out), err
	}
	if _, err := run("touch /workspace/x", pipeline.Job{}); err == nil {
		t.Fatal("ro workspace was writable")
	}
	if _, err := run("touch /workspace/x", pipeline.Job{Workspace: "rw"}); err != nil {
		t.Fatal(err)
	}
	if _, err := run("wget -T2 -qO- http://1.1.1.1", pipeline.Job{}); err == nil {
		t.Fatal("network reachable")
	}
	if out, _ := run("id -u", pipeline.Job{}); strings.TrimSpace(out) != "65534" {
		t.Fatalf("user %q", out)
	}
	if _, err := run("sleep 30", pipeline.Job{Timeout: 0}); err == nil {
		t.Fatal("want timeout")
	}
}
