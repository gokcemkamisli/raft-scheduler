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
		restored.workflows[w.id] = w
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
		for i := range w.tasks {
			ref := taskRef{w.id, i}
			switch t := &w.tasks[i]; t.state {
			case TaskReady:
				s.ready[t.Type] = append(s.ready[t.Type], ref)
			case TaskLeased:
				s.leases[t.token] = ref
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
		TotalBytes: d.int(maxInt), PayloadBytes: d.int(maxInt), ResultBytes: d.int(maxInt), Tasks: d.int(maxInt), Dependencies: d.int(maxInt),
		LeaseDuration: d.duration(), AttemptDuration: d.duration(),
		Backoff: d.duration(), MaxBackoff: d.duration(), Retention: d.duration(),
	}
}

func (w *workflow) encode(e *encoder) {
	e.uint(w.id)
	e.byte(byte(w.state))
	e.int(len(w.tasks))
	for i := range w.tasks {
		t := &w.tasks[i]
		t.encodeSpec(e)
		e.byte(byte(t.state))
		e.int(t.attempts)
		e.uint(t.readySince)
		e.uint(t.token)
		e.uint(t.renewals)
		e.bytes(t.result)
	}
}

func decodeWorkflow(d *decoder) *workflow {
	w := &workflow{id: d.uint(), state: WorkflowState(d.byte())}
	for range d.length() {
		w.tasks = append(w.tasks, task{
			TaskSpec: decodeTaskSpec(d),
			state:    TaskState(d.byte()), attempts: d.int(maxInt), readySince: d.uint(),
			token: d.uint(), renewals: d.uint(), result: d.bytes(),
		})
	}
	return w
}
