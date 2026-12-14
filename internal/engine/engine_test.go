package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gg-actions/internal/pipeline"
	"gg-actions/internal/store"
)

// 50 concurrent runs share 8 slots: every job runs exactly once (or is skipped), cap never exceeded.
func TestManyRunsExactlyOnce(t *testing.T) {
	const runs, workers = 50, 8
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	e := New(st, workers)
	p, err := pipeline.Parse([]byte(`
jobs:
  clone: {image: i, run: r}
  scan:  {image: i, run: r, needs: [clone]}
  lint:  {image: i, run: r, needs: [clone]}
  deploy: {image: i, run: r, needs: [scan, lint]}
`))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	count := map[string]int{}
	var cur, max int32
	prep := func(runID string, _ *pipeline.Pipeline) (JobFunc, func(), error) {
		return func(ctx context.Context, job string) ([]byte, error) {
			n := atomic.AddInt32(&cur, 1)
			for {
				m := atomic.LoadInt32(&max)
				if n <= m || atomic.CompareAndSwapInt32(&max, m, n) {
					break
				}
			}
			mu.Lock()
			count[runID+"/"+job]++
			mu.Unlock()
			time.Sleep(2 * time.Millisecond)
			atomic.AddInt32(&cur, -1)
			if job == "scan" && runID[len(runID)-1]%2 == 0 { // half the runs fail the gate
				return []byte("found secret"), fmt.Errorf("scan failed")
			}
			return []byte("ok"), nil
		}, func() {}, nil
	}
	var wg sync.WaitGroup
	reports := make([]*store.Report, runs)
	for i := 0; i < runs; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := e.Execute(context.Background(), fmt.Sprintf("run%02d", i), p, prep)
			if err != nil {
				t.Error(err)
			}
			reports[i] = r
		}()
	}
	wg.Wait()
	if max > workers {
		t.Fatalf("concurrency %d > %d", max, workers)
	}
	for i, r := range reports {
		if r == nil {
			t.Fatal("missing report")
		}
		failing := fmt.Sprintf("run%02d", i)[4]%2 == 0
		want := map[string]string{"clone": "succeeded", "scan": "succeeded", "lint": "succeeded", "deploy": "succeeded"}
		wantRun := "passed"
		if failing {
			want["scan"], want["deploy"], wantRun = "failed", "skipped", "failed"
		}
		if r.Status != wantRun {
			t.Fatalf("%s status %s", r.RunID, r.Status)
		}
		for _, j := range r.Jobs {
			if j.Status != want[j.Name] {
				t.Fatalf("%s/%s: %s want %s", r.RunID, j.Name, j.Status, want[j.Name])
			}
			c := count[r.RunID+"/"+j.Name]
			if (j.Status == "skipped" && c != 0) || (j.Status != "skipped" && c != 1) {
				t.Fatalf("%s/%s executed %d times (status %s)", r.RunID, j.Name, c, j.Status)
			}
		}
	}
}
