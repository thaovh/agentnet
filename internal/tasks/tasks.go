// Package tasks holds the pure dependency-graph rules of the task board.
package tasks

import (
	"fmt"
	"sort"

	"agentnet/internal/protocol"
)

// FindCycle reports a cycle in deps (task -> tasks it depends on), if any.
func FindCycle(deps map[string][]string) []string {
	const (
		white = iota
		grey
		black
	)
	color := map[string]int{}
	var stack []string
	var cycle []string
	var visit func(n string) bool
	visit = func(n string) bool {
		color[n] = grey
		stack = append(stack, n)
		for _, d := range deps[n] {
			switch color[d] {
			case grey:
				i := len(stack) - 1
				for stack[i] != d {
					i--
				}
				cycle = append(append([]string{}, stack[i:]...), d)
				return true
			case white:
				if visit(d) {
					return true
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[n] = black
		return false
	}
	keys := make([]string, 0, len(deps))
	for k := range deps {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if color[k] == white && visit(k) {
			return cycle
		}
	}
	return nil
}

// InitialStatus is the status a freshly created task gets.
func InitialStatus(depStatuses []string) string {
	for _, s := range depStatuses {
		if s != protocol.StatusDone {
			return protocol.StatusBlocked
		}
	}
	return protocol.StatusReady
}

// Unlocked returns the blocked tasks whose dependencies are all done, highest
// priority first (ties by id). tasks is the full board, deps task -> depends_on.
func Unlocked(all []protocol.Task) []protocol.Task {
	status := map[string]string{}
	for _, t := range all {
		status[t.ID] = t.Status
	}
	var out []protocol.Task
	for _, t := range all {
		if t.Status != protocol.StatusBlocked {
			continue
		}
		ok := true
		for _, d := range t.DependsOn {
			if status[d] != protocol.StatusDone {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Priority != out[j].Priority {
			return out[i].Priority > out[j].Priority
		}
		return out[i].ID < out[j].ID
	})
	return out
}

var machineTransitions = map[string][]string{
	protocol.StatusReady:      {protocol.StatusInProgress, protocol.StatusDone, protocol.StatusFailed},
	protocol.StatusInProgress: {protocol.StatusDone, protocol.StatusFailed},
	protocol.StatusFailed:     {protocol.StatusInProgress},
}

// CheckMachineTransition validates a status change requested by the owning machine.
func CheckMachineTransition(from, to string) error {
	for _, ok := range machineTransitions[from] {
		if ok == to {
			return nil
		}
	}
	return fmt.Errorf("cannot go from %s to %s", from, to)
}

// Downstream returns every task that transitively depends on id.
func Downstream(all []protocol.Task, id string) []string {
	rev := map[string][]string{}
	for _, t := range all {
		for _, d := range t.DependsOn {
			rev[d] = append(rev[d], t.ID)
		}
	}
	seen := map[string]bool{}
	var walk func(string)
	walk = func(n string) {
		for _, c := range rev[n] {
			if !seen[c] {
				seen[c] = true
				walk(c)
			}
		}
	}
	walk(id)
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
