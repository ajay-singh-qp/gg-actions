// Package engine runs many pipelines against one shared concurrency limit and records them.
package engine

import (
	"context"
	"time"

	"gg-actions/internal/pipeline"
	"gg-actions/internal/sched"
	"gg-actions/internal/store"
)

// JobFunc runs one job and returns its (already redacted) output.
type JobFunc func(ctx context.Context, job string) ([]byte, error)

// Prepare sets up per-run resources (workspace etc.) and returns the cleanup.
type Prepare func(runID string, p *pipeline.Pipeline) (JobFunc, func(), error)

type Engine struct {
	Store *store.Store
	sem   chan struct{} // global slot pool shared by every run; blocked senders queue FIFO
}

func New(s *store.Store, workers int) *Engine {
	if workers < 1 {
		workers = 1
	}
	return &Engine{Store: s, sem: make(chan struct{}, workers)}
}

// Execute runs one pipeline to completion. It is safe to call concurrently.
func (e *Engine) Execute(ctx context.Context, runID string, p *pipeline.Pipeline, prep Prepare) (*store.Report, error) {
	names := make([]string, 0, len(p.Jobs))
	for n := range p.Jobs {
		names = append(names, n)
	}
	if err := e.Store.CreateRun(runID, p.Name, names); err != nil {
		return nil, err
	}
	job, cleanup, err := prep(runID, p)
	if err != nil {
		e.Store.FinishRun(runID, "error")
		return nil, err
	}
	defer cleanup()

	exec := func(ctx context.Context, id string) error {
		select {
		case e.sem <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-e.sem }()
		t := time.Now()
		out, err := job(ctx, id)
		status := "succeeded"
		if err != nil {
			status = "failed"
		}
		if serr := e.Store.JobDone(runID, id, status, time.Since(t), out); serr != nil && err == nil {
			err = serr
		}
		return err
	}
	// Per-run workers = job count: the shared semaphore, not the scheduler, bounds concurrency.
	st := sched.Run(ctx, p.Needs(), p.AllowFailure(), len(names), exec)

	final := "passed"
	for id, s := range st {
		if s == sched.Failed && !p.Jobs[id].AllowFailure {
			final = "failed"
		}
	}
	if err := e.Store.FinishRun(runID, final); err != nil {
		return nil, err
	}
	return e.Store.Report(runID, true)
}
