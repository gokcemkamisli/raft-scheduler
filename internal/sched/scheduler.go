// Package sched is the replicated state machine for workflows, tasks and leases. It has no
// clock: the leader measures each armed Timer and proposes TimerFired.
package sched

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Latest is the newest version of this state machine that the build knows. A change of what a command
// does, or of the snapshot, needs a new one, and the older ones stay as they are (docs/design.md,
// section 9.2).
const Latest = 2

const versionWithKeys = 2

// Settings must be the same on every member, because Apply decides with them. Only Upgrade changes one.
type Settings struct {
	Version int
	// TotalBytes includes the space reserved for results that do not exist yet.
	TotalBytes      int
	PayloadBytes    int // of one task
	ResultBytes     int // of one task
	Tasks           int // of one workflow
	Dependencies    int // of one task
	LeaseDuration   time.Duration
	AttemptDuration time.Duration // however often the lease is renewed
	// Backoff doubles with each failed attempt.
	Backoff, MaxBackoff time.Duration
	Retention           time.Duration // of a finished workflow
}

func DefaultSettings() Settings {
	return Settings{
		Version:    Latest,
		TotalBytes: 64 << 20, PayloadBytes: 16 << 10, ResultBytes: 16 << 10, Tasks: 256, Dependencies: 32,
		LeaseDuration: 30 * time.Second, AttemptDuration: time.Hour,
		Backoff: time.Second, MaxBackoff: 5 * time.Minute, Retention: 24 * time.Hour,
	}
}

const (
	maxTypeBytes     = 100
	maxKeyBytes      = 100
	maxTypes         = 32 // in one claim
	maxAttempts      = 1000
	messageBytes     = 256 // An error message of this size is kept, whatever the task allows.
	taskOverhead     = 200
	workflowOverhead = 200
)

func (s Settings) Validate(key string, tasks []TaskSpec) error {
	if key != "" && s.Version < versionWithKeys {
		return fmt.Errorf("a key needs version %d, but the cluster runs version %d until it is upgraded", versionWithKeys, s.Version)
	}
	if len(key) > maxKeyBytes {
		return fmt.Errorf("key has %d bytes, want at most %d", len(key), maxKeyBytes)
	}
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
		// This rules out cycles as well.
		if dependency < 0 || dependency >= position {
			return fmt.Errorf("dependency on task %d, want an earlier one", dependency)
		}
		if slices.Contains(t.Dependencies[:i], dependency) {
			return errors.New("the same dependency twice")
		}
	}
	return nil
}

type WorkflowState byte

const (
	WorkflowRunning WorkflowState = iota + 1
	WorkflowSucceeded
	WorkflowFailed
	WorkflowCancelled
)

type TaskState byte

// The last three are final.
const (
	TaskBlocked TaskState = iota + 1 // A dependency has not succeeded yet.
	TaskReady
	TaskLeased
	TaskBackoff
	TaskSucceeded
	TaskFailed
	TaskCancelled
)

type Workflow struct {
	ID    uint64 // index of the entry that submitted it
	Key   string // chosen by the client, or empty
	State WorkflowState
	Tasks []Task
}

// Task has a payload and a result that are never modified, only replaced.
type Task struct {
	TaskSpec
	State      TaskState
	Attempts   int    // begun so far
	ReadySince uint64 // index of the entry that made it ready
	Token      uint64 // of the current or last lease
	Renewals   uint64 // of that lease
	Result     []byte // or the error message of the last failed attempt
}

func (t *Task) finished() bool { return t.State >= TaskSucceeded }

type taskRef struct {
	workflow uint64
	position int
}

type Scheduler struct {
	settings  Settings
	workflows map[uint64]*Workflow

	// All below follows from the workflows.
	used   int                  // bytes, see cost
	keys   map[string]uint64    // workflow of each
	ready  map[string][]taskRef // by type, the one that has been ready for longest first
	leases map[uint64]taskRef   // by token

	newTimers []Timer
}

// Stats are numbers for operators.
type Stats struct {
	Workflows, Ready, Leased, Bytes int
}

func (s *Scheduler) Stats() Stats {
	stats := Stats{Workflows: len(s.workflows), Leased: len(s.leases), Bytes: s.used}
	for _, taskType := range slices.Sorted(maps.Keys(s.ready)) {
		stats.Ready += len(s.ready[taskType])
	}
	return stats
}

// Validate says why SubmitWorkflow would be Invalid.
func (s *Scheduler) Validate(key string, tasks []TaskSpec) error {
	return s.settings.Validate(key, tasks)
}

func (s *Scheduler) Version() int { return s.settings.Version }

func (s *Scheduler) LeaseDuration() time.Duration { return s.settings.LeaseDuration }

func New(s Settings) *Scheduler {
	return &Scheduler{
		settings: s, workflows: map[uint64]*Workflow{},
		keys: map[string]uint64{}, ready: map[string][]taskRef{}, leases: map[uint64]taskRef{},
	}
}

func (s *Scheduler) task(ref taskRef) *Task { return &s.workflows[ref.workflow].Tasks[ref.position] }

// Apply accepts any bytes. It returns nil if a claim has found nothing, so that the session
// lets it run again.
func (s *Scheduler) Apply(index uint64, b []byte) []byte {
	c, err := DecodeCommand(b)
	if err != nil {
		return Result{Status: Invalid}.encode()
	}
	switch c.Kind {
	case Submit, SubmitWithKey:
		return s.submit(index, c.Key, c.Tasks).encode()
	case Cancel:
		return s.cancel(c.Workflow).encode()
	case Claim:
		return s.claim(index, c.Types)
	case Renew:
		return s.renew(c.Token).encode()
	case Complete:
		return s.complete(index, c).encode()
	case Fire:
		return s.fire(index, c.Timer).encode()
	case Upgrade:
		return s.upgrade(c.Version).encode()
	default:
		panic(fmt.Sprintf("sched: unknown command %d", c.Kind))
	}
}

func (s *Scheduler) upgrade(version int) Result {
	mustKnow(version)
	s.settings.Version = max(s.settings.Version, version)
	return Result{Status: OK}
}

// mustKnow stops the member, which could only guess what the other ones do from here on.
func mustKnow(version int) {
	if version > Latest {
		panic(fmt.Sprintf("the cluster runs version %d and this build knows only %d: start a newer build", version, Latest))
	}
}

func (s *Scheduler) submit(index uint64, key string, specs []TaskSpec) Result {
	if s.settings.Validate(key, specs) != nil {
		return Result{Status: Invalid}
	}
	if id, ok := s.keys[key]; ok {
		if !slices.EqualFunc(s.workflows[id].Tasks, specs, func(t Task, spec TaskSpec) bool { return t.equal(spec) }) {
			return Result{Status: KeyTaken}
		}
		return Result{Status: OK, Workflow: id}
	}
	w := &Workflow{ID: index, Key: key, State: WorkflowRunning}
	for _, spec := range specs {
		w.Tasks = append(w.Tasks, Task{TaskSpec: spec, State: TaskBlocked})
	}
	if s.used+w.cost() > s.settings.TotalBytes {
		return Result{Status: OverCapacity}
	}
	s.used += w.cost()
	s.add(w)
	s.unblock(index, w)
	return Result{Status: OK, Workflow: w.ID}
}

func (s *Scheduler) add(w *Workflow) {
	s.workflows[w.ID] = w
	if w.Key != "" {
		s.keys[w.Key] = w.ID
	}
}

func (s *Scheduler) unblock(index uint64, w *Workflow) {
	for i := range w.Tasks {
		unfinished := func(d int) bool { return w.Tasks[d].State != TaskSucceeded }
		if w.Tasks[i].State == TaskBlocked && !slices.ContainsFunc(w.Tasks[i].Dependencies, unfinished) {
			s.makeReady(index, taskRef{w.ID, i})
		}
	}
}

func (s *Scheduler) makeReady(index uint64, ref taskRef) {
	t := s.task(ref)
	t.State, t.ReadySince = TaskReady, index
	s.ready[t.Type] = append(s.ready[t.Type], ref)
}

func (s *Scheduler) cancel(id uint64) Result {
	w := s.workflows[id]
	switch {
	case w == nil:
		return Result{Status: NotFound}
	case w.State != WorkflowRunning:
		return Result{Status: NotRunning}
	}
	s.end(w, WorkflowCancelled)
	return Result{Status: OK}
}

func (s *Scheduler) end(w *Workflow, state WorkflowState) {
	before := w.cost()
	w.State = state
	for i := range w.Tasks {
		t := &w.Tasks[i]
		if t.finished() {
			continue
		}
		switch t.State {
		case TaskReady:
			s.removeReady(taskRef{w.ID, i})
		case TaskLeased:
			delete(s.leases, t.Token)
		case TaskBlocked, TaskBackoff, TaskSucceeded, TaskFailed, TaskCancelled:
		}
		t.State = TaskCancelled
	}
	s.used += w.cost() - before
	s.arm(Timer{Kind: RetentionOver, ID: w.ID})
}

func (s *Scheduler) removeReady(ref taskRef) {
	name := s.task(ref).Type
	queue := s.ready[name]
	switch i, _ := slices.BinarySearchFunc(queue, ref, s.compareReady); {
	case len(queue) == 1:
		delete(s.ready, name)
	case i == 0:
		s.ready[name] = queue[1:]
	default:
		s.ready[name] = slices.Delete(queue, i, i+1)
	}
}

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

// compareReady needs no workflow IDs: one entry makes tasks of only one workflow ready.
func (s *Scheduler) compareReady(a, b taskRef) int {
	return cmp.Or(cmp.Compare(s.task(a).ReadySince, s.task(b).ReadySince), cmp.Compare(a.position, b.position))
}

func (s *Scheduler) Ready(name string) int { return len(s.ready[name]) }

func (s *Scheduler) Workflow(id uint64) (Workflow, bool) {
	w := s.workflows[id]
	if w == nil {
		return Workflow{}, false
	}
	return Workflow{ID: w.ID, Key: w.Key, State: w.State, Tasks: slices.Clone(w.Tasks)}, true
}

type Summary struct {
	ID    uint64
	Key   string
	State WorkflowState
}

const pageSize = 1000

// List returns the newest workflows with an ID below a limit, but at most pageSize. State 0 means any.
func (s *Scheduler) List(state WorkflowState, below uint64) (page []Summary) {
	for _, id := range slices.Backward(slices.Sorted(maps.Keys(s.workflows))) {
		w := s.workflows[id]
		if id < below && (state == 0 || w.State == state) {
			page = append(page, Summary{ID: id, Key: w.Key, State: w.State})
		}
		if len(page) == pageSize {
			break
		}
	}
	return page
}

func ValidateTypes(types []string) error {
	if len(types) == 0 || len(types) > maxTypes {
		return fmt.Errorf("%d task types, want 1 to %d", len(types), maxTypes)
	}
	for _, t := range types {
		if t == "" || len(t) > maxTypeBytes {
			return fmt.Errorf("type has %d bytes, want 1 to %d", len(t), maxTypeBytes)
		}
	}
	return nil
}

func (s *Scheduler) claim(index uint64, types []string) []byte {
	if ValidateTypes(types) != nil {
		return Result{Status: Invalid}.encode()
	}
	ref, ok := s.oldestReady(types)
	if !ok {
		return nil
	}
	s.removeReady(ref)
	t := s.task(ref)
	t.State, t.Token, t.Renewals = TaskLeased, index, 0
	t.Attempts++
	s.leases[t.Token] = ref
	s.arm(Timer{Kind: LeaseExpired, ID: t.Token}, Timer{Kind: AttemptExpired, ID: t.Token})
	return Result{Status: OK, Workflow: ref.workflow, Task: ref.position, Token: t.Token}.encode()
}

func (s *Scheduler) renew(token uint64) Result {
	ref, ok := s.leases[token]
	if !ok {
		return Result{Status: StaleLease}
	}
	t := s.task(ref)
	t.Renewals++
	s.arm(Timer{Kind: LeaseExpired, ID: token, Version: t.Renewals})
	return Result{Status: OK}
}

// complete is where fencing happens. OK means that the lease was active, not that the task
// succeeded.
func (s *Scheduler) complete(index uint64, c Command) Result {
	ref, ok := s.leases[c.Token]
	if !ok {
		return Result{Status: StaleLease}
	}
	t := s.task(ref)
	switch {
	case !c.Success:
		s.endAttempt(ref, c.Result, true)
	case len(c.Result) > t.MaxResultBytes:
		// Another attempt would most likely return as much, and a refusal would leave the task
		// running.
		s.endAttempt(ref, []byte("the result is larger than the task allows"), false)
	default:
		s.succeed(index, ref, c.Result)
	}
	return Result{Status: OK}
}

func (s *Scheduler) succeed(index uint64, ref taskRef, result []byte) {
	w, t := s.workflows[ref.workflow], s.task(ref)
	before := t.cost()
	delete(s.leases, t.Token)
	t.State, t.Result = TaskSucceeded, result
	s.used += t.cost() - before
	if slices.ContainsFunc(w.Tasks, func(t Task) bool { return t.State != TaskSucceeded }) {
		s.unblock(index, w)
	} else {
		s.end(w, WorkflowSucceeded)
	}
}

func (s *Scheduler) endAttempt(ref taskRef, message []byte, retry bool) {
	w, t := s.workflows[ref.workflow], s.task(ref)
	delete(s.leases, t.Token)
	t.Result = slices.Clone(message[:min(len(message), t.reserved())])
	if retry && t.Attempts < t.MaxAttempts {
		t.State = TaskBackoff
		s.arm(Timer{Kind: BackoffOver, ID: ref.workflow, Task: ref.position, Version: uint64(t.Attempts)})
		return
	}
	before := t.cost()
	t.State = TaskFailed
	s.used += t.cost() - before
	s.end(w, WorkflowFailed)
}

func (s *Scheduler) remove(id uint64) {
	w := s.workflows[id]
	s.used -= w.cost()
	delete(s.workflows, id)
	delete(s.keys, w.Key)
}

// cost reserves the space for the largest result or message, so a completion always fits.
func (w *Workflow) cost() int {
	sum := workflowOverhead + len(w.Key)
	for i := range w.Tasks {
		sum += w.Tasks[i].cost()
	}
	return sum
}

func (t *Task) reserved() int { return max(t.MaxResultBytes, messageBytes) }

func (t *Task) cost() int {
	result := t.reserved()
	if t.finished() {
		result = len(t.Result)
	}
	return taskOverhead + len(t.Type) + len(t.Payload) + 8*len(t.Dependencies) + result
}

func (s *Scheduler) sortedWorkflows() (sorted []*Workflow) {
	for _, id := range slices.Sorted(maps.Keys(s.workflows)) {
		sorted = append(sorted, s.workflows[id])
	}
	return sorted
}
