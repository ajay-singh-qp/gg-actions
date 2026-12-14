package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	gexec "gg-actions/internal/exec"
	"gg-actions/internal/pipeline"
	"gg-actions/internal/sched"
	"gg-actions/internal/vault"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gg validate <pipeline.yml> | gg bench [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "validate":
		if len(os.Args) != 3 {
			os.Exit(2)
		}
		b, err := os.ReadFile(os.Args[2])
		if err == nil {
			_, err = pipeline.Parse(b)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println("ok")
	case "run":
		os.Exit(runCmd(os.Args[2:]))
	case "vault":
		os.Exit(vaultCmd(os.Args[2:]))
	case "bench":
		bench(os.Args[2:])
	default:
		os.Exit(2)
	}
}

// bench: synthetic random DAGs, fake executor (sleep). Reports scheduler overhead
// (makespan - critical path), queue delay (ready -> running), and throughput.
func bench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	jobs := fs.Int("jobs", 1000, "jobs per DAG")
	workers := fs.Int("workers", runtime.NumCPU()*4, "worker pool size")
	task := fs.Duration("task", 5*time.Millisecond, "fake task duration")
	density := fs.Float64("density", 0.01, "edge probability between earlier/later jobs")
	seed := fs.Int64("seed", 1, "rng seed")
	fs.Parse(args)

	rng := rand.New(rand.NewSource(*seed))
	needs := make(map[string][]string, *jobs)
	depth := make([]int, *jobs)
	crit := 0
	for i := 0; i < *jobs; i++ {
		var deps []string
		depth[i] = 1
		for j := 0; j < i; j++ {
			if rng.Float64() < *density {
				deps = append(deps, fmt.Sprint(j))
				if depth[j]+1 > depth[i] {
					depth[i] = depth[j] + 1
				}
			}
		}
		if depth[i] > crit {
			crit = depth[i]
		}
		needs[fmt.Sprint(i)] = deps
	}

	var mu sync.Mutex
	start, end := map[string]time.Time{}, map[string]time.Time{}
	exec := func(ctx context.Context, id string) error {
		mu.Lock()
		start[id] = time.Now()
		mu.Unlock()
		time.Sleep(*task)
		mu.Lock()
		end[id] = time.Now()
		mu.Unlock()
		return nil
	}
	t0 := time.Now()
	st := sched.Run(context.Background(), needs, nil, *workers, exec)
	makespan := time.Since(t0)

	var delays []time.Duration
	for id, deps := range needs {
		if st[id] != sched.Succeeded {
			fmt.Println("job not succeeded:", id, st[id])
			os.Exit(1)
		}
		ready := t0
		for _, d := range deps {
			if end[d].After(ready) {
				ready = end[d]
			}
		}
		delays = append(delays, start[id].Sub(ready))
	}
	sort.Slice(delays, func(a, b int) bool { return delays[a] < delays[b] })
	pct := func(p float64) time.Duration { return delays[int(float64(len(delays)-1)*p)] }

	critPath := time.Duration(crit) * *task
	lower := time.Duration(float64(*jobs) / float64(*workers) * float64(*task)) // work bound
	if critPath > lower {
		lower = critPath
	}
	fmt.Printf("jobs=%d workers=%d task=%v critical_path_len=%d\n", *jobs, *workers, *task, crit)
	fmt.Printf("makespan=%v lower_bound=%v overhead=%v (%.1f%%)\n", makespan.Round(time.Microsecond), lower.Round(time.Microsecond),
		(makespan - lower).Round(time.Microsecond), float64(makespan-lower)/float64(lower)*100)
	fmt.Printf("throughput=%.0f jobs/s sequential_would_be=%v speedup=%.1fx\n",
		float64(*jobs)/makespan.Seconds(), time.Duration(*jobs)**task, float64(time.Duration(*jobs)**task)/float64(makespan))
	fmt.Printf("queue_delay p50=%v p95=%v max=%v\n", pct(.5), pct(.95), delays[len(delays)-1])
}

// runCmd: gg run [-repo URL] [-workers N] pipeline.yml. Exit: 0 pass, 1 policy fail, 2 config, 3 infra.
func runCmd(args []string) int {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	repo := fs.String("repo", "", "repo URL exposed to jobs as $REPO_URL")
	workers := fs.Int("workers", runtime.NumCPU(), "max concurrent jobs")
	fs.Parse(args)
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: gg run [-repo URL] [-workers N] pipeline.yml")
		return 2
	}
	b, err := os.ReadFile(fs.Arg(0))
	var p *pipeline.Pipeline
	if err == nil {
		p, err = pipeline.Parse(b)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if err := exec.Command("docker", "info").Run(); err != nil {
		fmt.Fprintln(os.Stderr, "docker unavailable:", err)
		return 3
	}
	root, work, out, err := gexec.Dirs()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 3
	}
	defer os.RemoveAll(root)
	var vc *vault.Client
	if tok := os.Getenv("GG_VAULT_TOKEN"); tok != "" {
		// Address comes only from operator env, never from the pipeline file:
		// a pipeline author must not be able to choose where the token is sent.
		addr := os.Getenv("GG_VAULT_ADDR")
		if addr == "" {
			fmt.Fprintln(os.Stderr, "GG_VAULT_TOKEN set but GG_VAULT_ADDR is not")
			return 2
		}
		vc = &vault.Client{Addr: addr, Token: tok}
	}
	runID := fmt.Sprintf("%x", time.Now().UnixNano()%0xffffff)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var mu sync.Mutex
	logs, durs := map[string][]byte{}, map[string]time.Duration{}
	executor := func(ctx context.Context, id string) error {
		t := time.Now()
		o, err := gexec.Run(ctx, gexec.Spec{RunID: runID, Name: id, Job: p.Jobs[id], Work: work, Out: out,
			Env: []string{"REPO_URL=" + *repo}, Vault: vc})
		mu.Lock()
		logs[id], durs[id] = o, time.Since(t)
		mu.Unlock()
		return err
	}
	st := sched.Run(ctx, p.Needs(), p.AllowFailure(), *workers, executor)

	ids := make([]string, 0, len(st))
	for id := range st {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	code := 0
	for _, id := range ids {
		fmt.Printf("%-20s %-10s %v\n", id, st[id], durs[id].Round(time.Millisecond))
		if st[id] == sched.Failed && !p.Jobs[id].AllowFailure {
			code = 1
			l := strings.Split(strings.TrimSpace(string(logs[id])), "\n")
			if len(l) > 15 {
				l = l[len(l)-15:]
			}
			fmt.Printf("--- %s log tail ---\n%s\n", id, strings.Join(l, "\n"))
		}
	}
	if ctx.Err() != nil {
		return 3
	}
	return code
}
