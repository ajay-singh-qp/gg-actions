// Package pipeline parses and validates pipeline YAML.
package pipeline

import (
	"fmt"
	"time"

	"gg-actions/internal/dag"

	"gopkg.in/yaml.v3"
)

type Job struct {
	Image        string        `yaml:"image"`
	Run          string        `yaml:"run"`
	Needs        []string      `yaml:"needs"`
	Secrets      []string      `yaml:"secrets"`
	Network      bool          `yaml:"network"`
	Timeout      time.Duration `yaml:"timeout"`
	AllowFailure bool          `yaml:"allow_failure"`
	Retries      int           `yaml:"retries"`
	Workspace    string        `yaml:"workspace"` // "ro" (default) or "rw"
	User         string        `yaml:"user"`      // default 65534:65534
}

type Pipeline struct {
	Name string          `yaml:"name"`
	Jobs map[string]*Job `yaml:"jobs"`
}

const DefaultTimeout = 5 * time.Minute

func Parse(b []byte) (*Pipeline, error) {
	var p Pipeline
	if err := yaml.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	if len(p.Jobs) == 0 {
		return nil, fmt.Errorf("no jobs")
	}
	for id, j := range p.Jobs {
		if j == nil || j.Image == "" || j.Run == "" {
			return nil, fmt.Errorf("job %q: image and run are required", id)
		}
		if j.Workspace != "" && j.Workspace != "ro" && j.Workspace != "rw" {
			return nil, fmt.Errorf("job %q: workspace must be ro or rw", id)
		}
		if j.Timeout == 0 {
			j.Timeout = DefaultTimeout
		}
	}
	if err := dag.Check(p.Needs()); err != nil {
		return nil, err
	}
	return &p, nil
}

// Needs returns job -> dependencies.
func (p *Pipeline) Needs() map[string][]string {
	m := make(map[string][]string, len(p.Jobs))
	for id, j := range p.Jobs {
		m[id] = j.Needs
	}
	return m
}

// AllowFailure returns the set of jobs whose failure does not block dependents.
func (p *Pipeline) AllowFailure() map[string]bool {
	m := map[string]bool{}
	for id, j := range p.Jobs {
		m[id] = j.AllowFailure
	}
	return m
}
