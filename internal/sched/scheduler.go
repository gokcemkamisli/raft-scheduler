// Package sched is the replicated state machine of the scheduler: workflows, tasks and the
// leases of workers.
//
// It is pure. The state after a command depends only on the commands before it, never on
// a clock, so all members agree. What has to wait for time is an armed Timer. The leader
// measures it and proposes TimerFired.
package sched

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Settings are the same on every member and never change, because Apply decides with them.
type Settings struct {
	// TotalBytes bounds what all workflows together may take, with the space reserved for
	// results that do not exist yet.
	TotalBytes      int
	PayloadBytes    int // of one task
	ResultBytes     int // of one task
	Tasks           int // of one workflow
	Dependencies    int // of one task
	LeaseDuration   time.Duration
	AttemptDuration time.Duration // however often the lease is renewed
	// Backoff is the wait after the first failed attempt. It doubles with each further one.
	Backoff, MaxBackoff time.Duration
	Retention           time.Duration // of a finished workflow
}

// DefaultSettings returns the limits and durations of docs/design.md, section 7.1.
func DefaultSettings() Settings {
	return Settings{
		TotalBytes: 64 << 20, PayloadBytes: 16 << 10, ResultBytes: 16 << 10, Tasks: 256, Dependencies: 32,
		LeaseDuration: 30 * time.Second, AttemptDuration: time.Hour,
		Backoff: time.Second, MaxBackoff: 5 * time.Minute, Retention: 24 * time.Hour,
	}
}

const (
	maxTypeBytes = 100
	maxTypes     = 32 // in one claim
	maxAttempts  = 1000
	// taskOverhead and workflowOverhead stand for the memory besides the encoded fields.
	taskOverhead     = 200
	workflowOverhead = 200
)

// Validate reports why a workflow could never be accepted.
func (s Settings) Validate(tasks []TaskSpec) error {
	if len(tasks) == 0 || len(tasks) > s.Tasks {
		return fmt.Errorf("%d tasks, want 1 to %d", len(tasks), s.Tasks)
	}
	for i, t := range tasks {
		if err := s.validateTask(i, t); err != nil {
			return fmt.Errorf("task %d: %w", i, err)
		}
	}
	return nil
}

func (s Settings) validateTask(position int, t TaskSpec) error {
	switch {
	case t.Type == "" || len(t.Type) > maxTypeBytes:
		return fmt.Errorf("type has %d bytes, want 1 to %d", len(t.Type), maxTypeBytes)
	case len(t.Payload) > s.PayloadBytes:
		return fmt.Errorf("payload has %d bytes, want at most %d", len(t.Payload), s.PayloadBytes)
	case t.MaxResultBytes < 0 || t.MaxResultBytes > s.ResultBytes:
		return fmt.Errorf("results of %d bytes, want 0 to %d", t.MaxResultBytes, s.ResultBytes)
	case t.MaxAttempts < 1 || t.MaxAttempts > maxAttempts:
		return fmt.Errorf("%d attempts, want 1 to %d", t.MaxAttempts, maxAttempts)
	case len(t.Dependencies) > s.Dependencies:
		return fmt.Errorf("%d dependencies, want at most %d", len(t.Dependencies), s.Dependencies)
	}
	for i, dependency := range t.Dependencies {
		if dependency < 0 || dependency >= position {
			return fmt.Errorf("dependency on task %d, want an earlier one", dependency)
		}
		if slices.Contains(t.Dependencies[:i], dependency) {
			return errors.New("the same dependency twice")
		}
	}
	return nil
}

// WorkflowState is where a workflow stands.
type WorkflowState byte

// The states of a workflow. All but the first are final.
const (
	WorkflowRunning WorkflowState = iota + 1
	WorkflowSucceeded
	WorkflowFailed
	WorkflowCancelled
)

// TaskState is where a task stands.
type TaskState byte

// The states of a task. The last three are final.
const (
	TaskBlocked TaskState = iota + 1 // A dependency has not succeeded yet.
	TaskReady
	TaskLeased
	TaskBackoff
	TaskSucceeded
	TaskFailed
	TaskCancelled
)

type workflow struct {
	id    uint64 // index of the entry that submitted it
	state WorkflowState
	tasks []task
}

type task struct {
	TaskSpec
	state      TaskState
	attempts   int    // begun so far
	readySince uint64 // index of the entry that made it ready
	token      uint64 // of the current or last lease
	renewals   uint64 // of that lease
	result     []byte // or the error message of the last failed attempt
}

func (t *task) finished() bool { return t.state >= TaskSucceeded }

// taskRef names a task for as long as its workflow exists.
type taskRef struct {
	workflow uint64
	position int
}

// Scheduler holds all workflows. Its methods must not be called concurrently.
type Scheduler struct {
	settings  Settings
	workflows map[uint64]*workflow

	// All below follows from the workflows. It exists to find things quickly.
	used   int                  // bytes, see cost
	ready  map[string][]taskRef // by type, the one that has been ready for longest first
	leases map[uint64]taskRef   // by token

	newTimers []Timer
}

// New returns a scheduler without workflows.
func New(s Settings) *Scheduler {
	return &Scheduler{settings: s, workflows: map[uint64]*workflow{}, ready: map[string][]taskRef{}, leases: map[uint64]taskRef{}}
}

func (s *Scheduler) task(ref taskRef) *task { return &s.workflows[ref.workflow].tasks[ref.position] }

// Apply runs the command of the log entry at index and returns the encoded Result. It
// returns nil if a claim has found nothing. It accepts any bytes.
func (s *Scheduler) Apply(index uint64, b []byte) []byte {
	c, err := decodeCommand(b)
	if err != nil {
		return Result{Status: Invalid}.encode()
	}
	switch c.kind {
	case submitWorkflow:
		return s.submit(index, c.tasks).encode()
	case cancelWorkflow:
		return s.cancel(c.workflow).encode()
	case claimTask:
		return s.claim(index, c.types)
	case renewLease:
		return s.renew(c.token).encode()
	case completeTask:
		return s.complete(index, c).encode()
	case timerFired:
		return s.fire(index, c.timer).encode()
	default:
		panic(fmt.Sprintf("sched: unknown command %d", c.kind))
	}
}

func (s *Scheduler) submit(index uint64, specs []TaskSpec) Result {
	if s.settings.Validate(specs) != nil {
		return Result{Status: Invalid}
	}
	w := &workflow{id: index, state: WorkflowRunning}
	for _, spec := range specs {
		w.tasks = append(w.tasks, task{TaskSpec: spec, state: TaskBlocked})
	}
	if s.used+w.cost() > s.settings.TotalBytes {
		return Result{Status: OverCapacity}
	}
	s.used += w.cost()
	s.workflows[w.id] = w
	s.unblock(index, w)
	return Result{Status: OK, Workflow: w.id}
}

// unblock makes the tasks ready whose dependencies have all succeeded.
func (s *Scheduler) unblock(index uint64, w *workflow) {
	for i := range w.tasks {
		unfinished := func(d int) bool { return w.tasks[d].state != TaskSucceeded }
		if w.tasks[i].state == TaskBlocked && !slices.ContainsFunc(w.tasks[i].Dependencies, unfinished) {
			s.makeReady(index, taskRef{w.id, i})
		}
	}
}

func (s *Scheduler) makeReady(index uint64, ref taskRef) {
	t := s.task(ref)
	t.state, t.readySince = TaskReady, index
	s.ready[t.Type] = append(s.ready[t.Type], ref)
}

func (s *Scheduler) cancel(id uint64) Result {
	w := s.workflows[id]
	switch {
	case w == nil:
		return Result{Status: NotFound}
	case w.state != WorkflowRunning:
		return Result{Status: NotRunning}
	}
	s.end(w, WorkflowCancelled)
	return Result{Status: OK, Workflow: id}
}

// end finishes a workflow and gives up the tasks that have not finished.
func (s *Scheduler) end(w *workflow, state WorkflowState) {
	before := w.cost()
	w.state = state
	for i := range w.tasks {
		t := &w.tasks[i]
		if t.finished() {
			continue
		}
		switch t.state {
		case TaskReady:
			s.removeReady(taskRef{w.id, i})
		case TaskLeased:
			delete(s.leases, t.token)
		case TaskBlocked, TaskBackoff, TaskSucceeded, TaskFailed, TaskCancelled:
		}
		t.state = TaskCancelled
	}
	s.used += w.cost() - before
	s.arm(Timer{Kind: RetentionOver, ID: w.id})
}

func (s *Scheduler) removeReady(ref taskRef) {
	name := s.task(ref).Type
	s.ready[name] = slices.DeleteFunc(s.ready[name], func(r taskRef) bool { return r == ref })
	if len(s.ready[name]) == 0 {
		delete(s.ready, name)
	}
}

// oldestReady returns the task of one of the types that has been ready for longest.
func (s *Scheduler) oldestReady(types []string) (oldest taskRef, ok bool) {
	for _, name := range types {
		if len(s.ready[name]) == 0 {
			continue
		}
		if first := s.ready[name][0]; !ok || s.compareReady(first, oldest) < 0 {
			oldest, ok = first, true
		}
	}
	return oldest, ok
}

func (s *Scheduler) compareReady(a, b taskRef) int {
	return cmp.Or(
		cmp.Compare(s.task(a).readySince, s.task(b).readySince),
		cmp.Compare(a.workflow, b.workflow), cmp.Compare(a.position, b.position))
}

// HasReady reports whether a claim for one of the types would find a task.
func (s *Scheduler) HasReady(types []string) bool {
	_, ok := s.oldestReady(types)
	return ok
}

func (s *Scheduler) claim(index uint64, types []string) []byte {
	if len(types) == 0 || len(types) > maxTypes {
		return Result{Status: Invalid}.encode()
	}
	ref, ok := s.oldestReady(types)
	if !ok {
		return nil
	}
	s.removeReady(ref)
	t := s.task(ref)
	t.state, t.token, t.renewals = TaskLeased, index, 0
	t.attempts++
	s.leases[t.token] = ref
	s.arm(Timer{Kind: LeaseExpired, ID: t.token}, Timer{Kind: AttemptExpired, ID: t.token})
	return Result{Status: OK, Workflow: ref.workflow, Task: ref.position, Token: t.token}.encode()
}

func (s *Scheduler) renew(token uint64) Result {
	ref, ok := s.leases[token]
	if !ok {
		return Result{Status: StaleLease}
	}
	t := s.task(ref)
	t.renewals++
	s.arm(Timer{Kind: LeaseExpired, ID: token, Version: t.renewals})
	return Result{Status: OK}
}

// complete is where fencing happens: only the lease that is active now can end the attempt.
func (s *Scheduler) complete(index uint64, c command) Result {
	ref, ok := s.leases[c.token]
	if !ok {
		return Result{Status: StaleLease}
	}
	t := s.task(ref)
	switch {
	case !c.success:
		s.endAttempt(ref, c.result)
	case len(c.result) > t.MaxResultBytes:
		// Another attempt would most likely return as much. A refusal would leave the task
		// running for good.
		t.attempts = t.MaxAttempts
		s.endAttempt(ref, []byte("the result is larger than the task allows"))
	default:
		s.succeed(index, ref, c.result)
	}
	return Result{Status: OK}
}

func (s *Scheduler) succeed(index uint64, ref taskRef, result []byte) {
	w, t := s.workflows[ref.workflow], s.task(ref)
	before := t.cost()
	delete(s.leases, t.token)
	t.state, t.result = TaskSucceeded, slices.Clone(result)
	s.used += t.cost() - before
	if slices.ContainsFunc(w.tasks, func(t task) bool { return t.state != TaskSucceeded }) {
		s.unblock(index, w)
	} else {
		s.end(w, WorkflowSucceeded)
	}
}

// endAttempt ends an attempt that has failed or taken too long. The task waits for the
// next one, or its workflow fails.
func (s *Scheduler) endAttempt(ref taskRef, message []byte) {
	w, t := s.workflows[ref.workflow], s.task(ref)
	delete(s.leases, t.token)
	t.result = slices.Clone(message[:min(len(message), t.MaxResultBytes)])
	if t.attempts < t.MaxAttempts {
		t.state = TaskBackoff
		s.arm(Timer{Kind: BackoffOver, ID: ref.workflow, Task: ref.position, Version: uint64(t.attempts)})
		return
	}
	before := t.cost()
	t.state = TaskFailed
	s.used += t.cost() - before
	s.end(w, WorkflowFailed)
}

func (s *Scheduler) remove(id uint64) {
	s.used -= s.workflows[id].cost()
	delete(s.workflows, id)
}

// cost returns the bytes that are charged for a workflow. While a task can still get a
// result, the space for the largest one is reserved. So a completion always fits, and
// finished work never waits for room.
func (w *workflow) cost() int {
	sum := workflowOverhead
	for i := range w.tasks {
		sum += w.tasks[i].cost()
	}
	return sum
}

func (t *task) cost() int {
	result := t.MaxResultBytes
	if t.finished() {
		result = len(t.result)
	}
	return taskOverhead + len(t.Type) + len(t.Payload) + 8*len(t.Dependencies) + result
}

func (s *Scheduler) sortedWorkflows() (sorted []*workflow) {
	for _, id := range slices.Sorted(maps.Keys(s.workflows)) {
		sorted = append(sorted, s.workflows[id])
	}
	return sorted
}
