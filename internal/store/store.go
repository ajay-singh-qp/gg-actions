// Package store persists runs, jobs and logs in SQLite.
package store

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

const MaxLog = 1 << 20 // keep the last 1 MiB of each job log

type Store struct{ db *sql.DB }

type JobReport struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	DurationMS int64  `json:"duration_ms"`
	Log        string `json:"log,omitempty"`
}

type Report struct {
	RunID  string      `json:"run_id"`
	Name   string      `json:"name"`
	Status string      `json:"status"` // running | passed | failed | error
	Jobs   []JobReport `json:"jobs"`
}

// Open opens path (use ":memory:" for tests / one-shot runs).
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// ponytail: one connection serialises all writes; plenty for this workload, use WAL + a pool if it ever isn't.
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, name TEXT, status TEXT, started INTEGER);
CREATE TABLE IF NOT EXISTS jobs (
  run_id TEXT, name TEXT, status TEXT, duration_ms INTEGER DEFAULT 0, log BLOB,
  PRIMARY KEY (run_id, name));`)
	if err != nil {
		return nil, err
	}
	return &Store{db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) CreateRun(id, name string, jobs []string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO runs VALUES (?,?,?,?)`, id, name, "running", time.Now().Unix()); err != nil {
		return err
	}
	for _, j := range jobs {
		if _, err := tx.Exec(`INSERT INTO jobs (run_id, name, status) VALUES (?,?,'pending')`, id, j); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// JobDone records a job's final status exactly once; a second call for the same job is an error.
func (s *Store) JobDone(runID, job, status string, d time.Duration, log []byte) error {
	if len(log) > MaxLog {
		log = log[len(log)-MaxLog:]
	}
	r, err := s.db.Exec(`UPDATE jobs SET status=?, duration_ms=?, log=? WHERE run_id=? AND name=? AND status='pending'`,
		status, d.Milliseconds(), log, runID, job)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n != 1 {
		return fmt.Errorf("job %s/%s recorded twice or unknown", runID, job)
	}
	return nil
}

// FinishRun marks jobs that never ran as skipped and sets the run status.
func (s *Store) FinishRun(runID, status string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE jobs SET status='skipped' WHERE run_id=? AND status='pending'`, runID); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE runs SET status=? WHERE id=?`, status, runID); err != nil {
		return err
	}
	return tx.Commit()
}

// Report returns sql.ErrNoRows for an unknown run. withLogs includes each job's log.
func (s *Store) Report(runID string, withLogs bool) (*Report, error) {
	r := &Report{RunID: runID}
	if err := s.db.QueryRow(`SELECT name, status FROM runs WHERE id=?`, runID).Scan(&r.Name, &r.Status); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT name, status, duration_ms, COALESCE(log, '') FROM jobs WHERE run_id=? ORDER BY name`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	r.Jobs = []JobReport{}
	for rows.Next() {
		var j JobReport
		var log []byte
		if err := rows.Scan(&j.Name, &j.Status, &j.DurationMS, &log); err != nil {
			return nil, err
		}
		if withLogs {
			j.Log = string(log)
		}
		r.Jobs = append(r.Jobs, j)
	}
	return r, rows.Err()
}
