// Package dag validates job dependency graphs.
package dag

import (
	"fmt"
	"sort"
	"strings"
)

// Check returns an error on unknown dependency or cycle (with the cycle path).
func Check(needs map[string][]string) error {
	ids := make([]string, 0, len(needs))
	for id, deps := range needs {
		ids = append(ids, id)
		for _, d := range deps {
			if _, ok := needs[d]; !ok {
				return fmt.Errorf("job %q needs unknown job %q", id, d)
			}
		}
	}
	sort.Strings(ids)
	const (
		white = iota
		grey
		black
	)
	color := map[string]int{}
	var stack []string
	var visit func(string) error
	visit = func(id string) error {
		color[id] = grey
		stack = append(stack, id)
		deps := append([]string(nil), needs[id]...)
		sort.Strings(deps)
		for _, d := range deps {
			switch color[d] {
			case grey:
				i := len(stack) - 1
				for stack[i] != d {
					i--
				}
				return fmt.Errorf("cycle: %s -> %s", strings.Join(stack[i:], " -> "), d)
			case white:
				if err := visit(d); err != nil {
					return err
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[id] = black
		return nil
	}
	for _, id := range ids {
		if color[id] == white {
			if err := visit(id); err != nil {
				return err
			}
		}
	}
	return nil
}
