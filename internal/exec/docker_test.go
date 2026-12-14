package exec

import (
	"reflect"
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
