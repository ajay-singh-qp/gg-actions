// Package sched runs a job DAG on a bounded worker pool.
// One goroutine (the caller of Run) owns all state; workers only execute and report.
package sched

import (
	"context"
	"sort"
)

type Status string

const (
	Pending   Status = "pending"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Skipped   Status = "skipped"
)

// Executor runs one job. A non-nil error means the job failed.
type Executor func(ctx context.Context, job string) error

type result struct {
	job string
	err error
}

// Run executes every job in needs (job -> deps), at most workers at a time.
// A job runs only after all deps succeeded (or failed with allowFail). If a dep
// fails, all transitive dependents are skipped. needs must be a valid DAG (see dag.Check).
func Run(ctx context.Context, needs map[string][]string, allowFail map[string]bool, workers int, exec Executor) map[string]Status {
	if workers < 1 {
		workers = 1
	}
	n := len(needs)
	ready := make(chan string, n)   // buffered: scheduler never blocks on push
	results := make(chan result, n) // buffered: workers never block on report
	for i := 0; i < workers; i++ {
		go func() {
			for id := range ready {
				var err error
				if err = ctx.Err(); err == nil {
					err = exec(ctx, id)
				}
				results <- result{id, err}
			}
		}()
	}

	status := make(map[string]Status, n)
	indeg := make(map[string]int, n)
	dependents := make(map[string][]string, n)
	ids := make([]string, 0, n)
	for id, deps := range needs {
		ids = append(ids, id)
		status[id] = Pending
		indeg[id] = len(deps)
		for _, d := range deps {
			dependents[d] = append(dependents[d], id)
		}
	}
	sort.Strings(ids)

	unresolved := n
	push := func(id string) { status[id] = Running; ready <- id }
	for _, id := range ids {
		if indeg[id] == 0 {
			push(id)
		}
	}

	var skip func(id string)
	skip = func(id string) {
		for _, d := range dependents[id] {
			if status[d] == Pending {
				status[d] = Skipped
				unresolved--
				skip(d)
			}
		}
	}

	for unresolved > 0 {
		r := <-results
		unresolved--
		if r.err == nil {
			status[r.job] = Succeeded
		} else {
			status[r.job] = Failed
		}
		if r.err != nil && !allowFail[r.job] {
			skip(r.job)
			continue
		}
		for _, d := range dependents[r.job] {
			if status[d] != Pending {
				continue
			}
			if indeg[d]--; indeg[d] == 0 {
				push(d)
			}
		}
	}
	close(ready)
	return status
}
