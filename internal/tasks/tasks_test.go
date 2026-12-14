package tasks

import (
	"reflect"
	"testing"

	"agentnet/internal/protocol"
)

func TestFindCycle(t *testing.T) {
	if c := FindCycle(map[string][]string{"A": {"B"}, "B": {"C"}, "C": nil}); c != nil {
		t.Fatalf("unexpected cycle %v", c)
	}
	if c := FindCycle(map[string][]string{"A": {"B"}, "B": {"C"}, "C": {"A"}}); c == nil {
		t.Fatal("cycle not found")
	}
	if c := FindCycle(map[string][]string{"A": {"A"}}); c == nil {
		t.Fatal("self cycle not found")
	}
}

func TestUnlockedOrdersByPriority(t *testing.T) {
	all := []protocol.Task{
		{ID: "T1", Status: protocol.StatusDone},
		{ID: "T2", Status: protocol.StatusBlocked, Priority: 1, DependsOn: []string{"T1"}},
		{ID: "T3", Status: protocol.StatusBlocked, Priority: 5, DependsOn: []string{"T1"}},
		{ID: "T4", Status: protocol.StatusBlocked, DependsOn: []string{"T1", "T2"}},
		{ID: "T5", Status: protocol.StatusBlocked, DependsOn: []string{"TX"}},
	}
	var ids []string
	for _, x := range Unlocked(all) {
		ids = append(ids, x.ID)
	}
	if !reflect.DeepEqual(ids, []string{"T3", "T2"}) {
		t.Fatalf("got %v", ids)
	}
}

func TestFailedKeepsDownstreamBlocked(t *testing.T) {
	all := []protocol.Task{
		{ID: "T1", Status: protocol.StatusFailed},
		{ID: "T2", Status: protocol.StatusBlocked, DependsOn: []string{"T1"}},
	}
	if u := Unlocked(all); len(u) != 0 {
		t.Fatalf("should stay blocked: %v", u)
	}
	if d := Downstream(all, "T1"); !reflect.DeepEqual(d, []string{"T2"}) {
		t.Fatal(d)
	}
}

func TestTransitions(t *testing.T) {
	if CheckMachineTransition("blocked", "done") == nil {
		t.Fatal("blocked->done must be rejected")
	}
	if CheckMachineTransition("done", "in_progress") == nil {
		t.Fatal("done is final for machines")
	}
	if err := CheckMachineTransition("ready", "in_progress"); err != nil {
		t.Fatal(err)
	}
	if InitialStatus([]string{"done", "ready"}) != "blocked" || InitialStatus(nil) != "ready" {
		t.Fatal("initial status")
	}
}
