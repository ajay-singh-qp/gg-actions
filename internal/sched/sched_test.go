package sched

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

type rec struct {
	mu       sync.Mutex
	started  map[string]time.Time
	ended    map[string]time.Time
	cur, max int
}

func newRec() *rec { return &rec{started: map[string]time.Time{}, ended: map[string]time.Time{}} }

func (r *rec) exec(fail map[string]bool) Executor {
	return func(ctx context.Context, id string) error {
		r.mu.Lock()
		r.started[id] = time.Now()
		if r.cur++; r.cur > r.max {
			r.max = r.cur
		}
		r.mu.Unlock()
		time.Sleep(time.Millisecond)
		r.mu.Lock()
		r.cur--
		r.ended[id] = time.Now()
		r.mu.Unlock()
		if fail[id] {
			return errors.New("boom")
		}
		return nil
	}
}

func TestGateSkipsDownstream(t *testing.T) {
	needs := map[string][]string{
		"clone": nil, "scan": {"clone"}, "lint": {"clone"}, "deploy": {"scan", "lint"}, "notify": {"deploy"},
	}
	st := Run(context.Background(), needs, nil, 4, newRec().exec(map[string]bool{"scan": true}))
	want := map[string]Status{"clone": Succeeded, "scan": Failed, "lint": Succeeded, "deploy": Skipped, "notify": Skipped}
	for k, v := range want {
		if st[k] != v {
			t.Fatalf("%s: got %s want %s", k, st[k], v)
		}
	}
}

func TestAllowFailure(t *testing.T) {
	needs := map[string][]string{"a": nil, "b": {"a"}}
	st := Run(context.Background(), needs, map[string]bool{"a": true}, 2, newRec().exec(map[string]bool{"a": true}))
	if st["a"] != Failed || st["b"] != Succeeded {
		t.Fatal(st)
	}
}

func TestCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	st := Run(ctx, map[string][]string{"a": nil, "b": {"a"}}, nil, 2, newRec().exec(nil))
	if st["a"] != Failed || st["b"] != Skipped {
		t.Fatal(st)
	}
}

// Property: random DAGs + random failures; invariants always hold.
func TestRandomDAGInvariants(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		n := 1 + rng.Intn(40)
		needs := map[string][]string{}
		for i := 0; i < n; i++ {
			var deps []string
			for j := 0; j < i; j++ {
				if rng.Intn(5) == 0 {
					deps = append(deps, fmt.Sprint(j))
				}
			}
			needs[fmt.Sprint(i)] = deps
		}
		fail := map[string]bool{}
		for i := 0; i < n; i++ {
			if rng.Intn(8) == 0 {
				fail[fmt.Sprint(i)] = true
			}
		}
		workers := 1 + rng.Intn(6)
		r := newRec()
		st := Run(context.Background(), needs, nil, workers, r.exec(fail))
		if r.max > workers {
			t.Fatalf("seed %d: concurrency %d > %d", seed, r.max, workers)
		}
		for id, deps := range needs {
			switch st[id] {
			case Succeeded, Failed:
				if len(r.started) == 0 || r.started[id].IsZero() {
					t.Fatalf("seed %d: %s ran status without start", seed, id)
				}
				for _, d := range deps {
					if st[d] != Succeeded || r.ended[d].After(r.started[id]) {
						t.Fatalf("seed %d: %s started before dep %s succeeded", seed, id, d)
					}
				}
				if (st[id] == Failed) != fail[id] {
					t.Fatalf("seed %d: %s wrong outcome", seed, id)
				}
			case Skipped:
				if !r.started[id].IsZero() {
					t.Fatalf("seed %d: skipped %s ran", seed, id)
				}
				bad := false
				for _, d := range deps {
					if st[d] != Succeeded {
						bad = true
					}
				}
				if !bad {
					t.Fatalf("seed %d: %s skipped but deps ok", seed, id)
				}
			default:
				t.Fatalf("seed %d: %s left %s", seed, id, st[id])
			}
		}
	}
}
