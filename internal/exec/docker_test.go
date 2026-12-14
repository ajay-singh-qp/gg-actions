package exec

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"

	"gg-actions/internal/pipeline"
)

func TestBuildArgsGolden(t *testing.T) {
	s := Spec{RunID: "r1", Name: "scan", Work: "/w", Out: "/o", Env: []string{"A=b"},
		Job: &pipeline.Job{Image: "img", Run: "echo hi"}}
	want := []string{"run", "--rm", "--name", "gg-r1-scan", "--network", "none",
		"--read-only", "--tmpfs", "/tmp", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--pids-limit", "256", "--memory", "512m", "--cpus", "1", "--user", "65534:65534",
		"-v", "/w:/workspace:ro", "-v", "/o:/out", "-w", "/workspace", "-e", "A=b",
		"--entrypoint", "sh", "img", "-c", "echo hi"}
	if got := BuildArgs(s); !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	s.Job.Network, s.Job.Workspace = true, "rw"
	got := BuildArgs(s)
	for _, a := range got {
		if a == "none" {
			t.Fatal("network none with network:true")
		}
	}
}

func TestRedact(t *testing.T) {
	got := string(Redact([]byte("a SECRET b SECRET c tok123"), []string{"SECRET", "tok123"}))
	if got != "a *** b *** c ***" {
		t.Fatal(got)
	}
	enc := base64.StdEncoding.EncodeToString([]byte("tok123"))
	got = string(Redact([]byte("x "+enc+" y tok123\n z abc"), []string{"tok123\n", "abc"}))
	if strings.Contains(got, "tok123") || strings.Contains(got, enc) || strings.Contains(got, "abc") {
		t.Fatal(got)
	}
}

func TestSecretMountArg(t *testing.T) {
	s := Spec{RunID: "r", Name: "n", Work: "/w", Out: "/o", SecretDir: "/s", Job: &pipeline.Job{Image: "i", Run: "x"}}
	for i, a := range BuildArgs(s) {
		if a == "/s:/run/secrets:ro" && BuildArgs(s)[i-1] == "-v" {
			return
		}
	}
	t.Fatal("no secret mount")
}

func TestBackoffAndRuntime(t *testing.T) {
	for n, want := range []int{1, 2, 4, 8, 10, 10, 10} {
		if got := int(Backoff(n).Seconds()); got != want {
			t.Fatalf("backoff(%d)=%d want %d", n, got, want)
		}
	}
	s := Spec{RunID: "r", Name: "n", Work: "/w", Out: "/o", Runtime: "runsc", Job: &pipeline.Job{Image: "i", Run: "x"}}
	a := BuildArgs(s)
	for i := range a {
		if a[i] == "--runtime" && a[i+1] == "runsc" {
			return
		}
	}
	t.Fatal("no --runtime")
}
