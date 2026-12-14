//go:build integration

package exec

import (
	"context"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"strings"
	"testing"
	"time"

	"gg-actions/internal/pipeline"
	"gg-actions/internal/vault"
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

func TestSecretLifecycleDocker(t *testing.T) {
	const secret = "s3cr3t-value-xyz"
	srv := vault.NewServer("adm", map[string]map[string]string{"aws/deploy": {"KEY": secret}})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	tok, err := vault.MintToken(context.Background(), ts.URL, "adm", []string{"aws/deploy"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	vc := &vault.Client{Addr: ts.URL, Token: tok}
	root, w, o, _ := Dirs()
	defer os.RemoveAll(root)
	mk := func(cmd string) Spec {
		return Spec{RunID: "sec", Name: "t", Work: w, Out: o, Vault: vc, Job: &pipeline.Job{
			Image: "alpine:3.19", Run: cmd, Timeout: 20 * time.Second, Secrets: []string{"aws/deploy"}}}
	}
	// secret readable inside container, redacted in captured output
	out, err := Run(context.Background(), mk("cat /run/secrets/aws_deploy/KEY"))
	if err != nil || strings.Contains(string(out), secret) || !strings.Contains(string(out), "***") {
		t.Fatalf("out=%q err=%v", out, err)
	}
	// not visible via docker inspect while running
	done := make(chan struct{})
	go func() { Run(context.Background(), mk("sleep 5")); close(done) }()
	time.Sleep(2 * time.Second)
	insp, _ := osexec.Command("docker", "inspect", "gg-sec-t").CombinedOutput()
	if strings.Contains(string(insp), secret) {
		t.Fatal("secret in docker inspect")
	}
	<-done
	// every lease revoked, none left valid
	a, _ := vault.Audit(context.Background(), ts.URL, "adm")
	leased, revoked := 0, 0
	for _, e := range a {
		switch e.Op {
		case "lease":
			leased++
		case "revoke":
			revoked++
		}
	}
	if leased == 0 || leased != revoked {
		t.Fatalf("leased=%d revoked=%d", leased, revoked)
	}
	// job without vault token fails closed
	s := mk("true")
	s.Vault = nil
	if _, err := Run(context.Background(), s); err == nil {
		t.Fatal("secrets without vault must fail")
	}
}
