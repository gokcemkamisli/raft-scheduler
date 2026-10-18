package sched

import (
	"fmt"
	"maps"
	"slices"
)

// Snapshot returns the settings and all workflows. What follows from them is left out.
func (s *Scheduler) Snapshot() []byte {
	var e encoder
	s.settings.encode(&e)
	workflows := s.sortedWorkflows()
	e.int(len(workflows))
	for _, w := range workflows {
		w.encode(&e)
	}
	return e
}

// Restore replaces everything with the state in a snapshot. The store has checked its
// checksum, so only a bug can make it unreadable.
func (s *Scheduler) Restore(state []byte) {
	d := decoder{rest: state}
	restored := New(decodeSettings(&d))
	for range d.length() {
		w := decodeWorkflow(&d)
		restored.workflows[w.ID] = w
	}
	if err := d.end(); err != nil {
		panic(fmt.Sprintf("sched: restoring a snapshot: %v", err))
	}
	restored.index()
	*s = *restored
}

// index fills in what follows from the workflows.
func (s *Scheduler) index() {
	for _, w := range s.sortedWorkflows() {
		s.used += w.cost()
		for i := range w.Tasks {
			ref := taskRef{w.ID, i}
			switch t := &w.Tasks[i]; t.State {
			case TaskReady:
				s.ready[t.Type] = append(s.ready[t.Type], ref)
			case TaskLeased:
				s.leases[t.Token] = ref
			case TaskBlocked, TaskBackoff, TaskSucceeded, TaskFailed, TaskCancelled:
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(s.ready)) {
		slices.SortFunc(s.ready[name], s.compareReady)
	}
}

func (s *Settings) encode(e *encoder) {
	for _, limit := range []int{s.TotalBytes, s.PayloadBytes, s.ResultBytes, s.Tasks, s.Dependencies} {
		e.int(limit)
	}
	e.duration(s.LeaseDuration)
	e.duration(s.AttemptDuration)
	e.duration(s.Backoff)
	e.duration(s.MaxBackoff)
	e.duration(s.Retention)
}

func decodeSettings(d *decoder) Settings {
	return Settings{
		TotalBytes: d.int(), PayloadBytes: d.int(), ResultBytes: d.int(), Tasks: d.int(), Dependencies: d.int(),
		LeaseDuration: d.duration(), AttemptDuration: d.duration(),
		Backoff: d.duration(), MaxBackoff: d.duration(), Retention: d.duration(),
	}
}

func (w *Workflow) encode(e *encoder) {
	e.uint(w.ID)
	e.byte(byte(w.State))
	e.int(len(w.Tasks))
	for i := range w.Tasks {
		t := &w.Tasks[i]
		t.encodeSpec(e)
		e.byte(byte(t.State))
		e.int(t.Attempts)
		e.uint(t.ReadySince)
		e.uint(t.Token)
		e.uint(t.Renewals)
		e.bytes(t.Result)
	}
}

func decodeWorkflow(d *decoder) *Workflow {
	w := &Workflow{ID: d.uint(), State: WorkflowState(d.byte())}
	for range d.length() {
		w.Tasks = append(w.Tasks, Task{
			TaskSpec: decodeTaskSpec(d),
			State:    TaskState(d.byte()), Attempts: d.int(), ReadySince: d.uint(),
			Token: d.uint(), Renewals: d.uint(), Result: d.bytes(),
		})
	}
	return w
}
