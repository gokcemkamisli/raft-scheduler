package sim

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

// view is what the clients can know. They see no timers: a lease may end and a finished
// workflow may be gone at any time.
type view struct {
	newest    uint64            // workflow or token
	keyed     bool              // the cluster is known to accept keys
	sessions  map[uint64]uint64 // the newest command of each
	workflows map[uint64]known
}

type known struct {
	key   string
	ended sched.WorkflowState // 0 while it may be running
	tasks []knownTask
}

type knownTask struct {
	sched.TaskSpec
	token    uint64 // the newest that anybody has seen
	leaseEnd bool   // that lease is known to have ended
	attempts int    // that anybody has seen
	done     bool
	result   string
}

// step reports whether an operation can have had its result (docs/design.md, section 8.4).
func (v view) step(op Operation) (bool, view) {
	if op.Seq == 0 {
		return v.read(op)
	}
	if op.Seq <= v.sessions[op.Session] {
		return false, v // The session has moved on.
	}
	v.sessions = maps.Clone(v.sessions)
	v.sessions[op.Session] = op.Seq
	switch op.Command.Kind {
	case sched.Submit, sched.SubmitWithKey:
		return v.submit(op.Command, op.Result)
	case sched.Cancel:
		w := v.workflows[op.Command.Workflow]
		switch op.Result.Status {
		case sched.OK:
			possible := w.ended == 0
			w.ended = sched.WorkflowCancelled
			return possible, v.with(op.Command.Workflow, w)
		case sched.NotRunning, sched.NotFound:
			return w.mayHaveEnded(), v.with(op.Command.Workflow, w.failed())
		case sched.Invalid, sched.StaleLease, sched.OverCapacity, sched.KeyTaken:
		}
		return false, v
	case sched.Claim:
		return v.claim(op.Command.Types, op.Result)
	case sched.Renew, sched.Complete:
		return v.finish(op.Command, op.Result)
	case sched.Fire, sched.Upgrade:
	}
	return false, v
}

func (v view) submit(c sched.Command, r sched.Result) (bool, view) {
	if r.Status == sched.Invalid {
		return c.Key != "" && !v.keyed, v
	}
	v.keyed = v.keyed || c.Key != ""
	if id := v.newestWithKey(c.Key); id != 0 {
		w := v.workflows[id]
		same := slices.EqualFunc(w.tasks, c.Tasks, func(t knownTask, s sched.TaskSpec) bool { return reflect.DeepEqual(t.TaskSpec, s) })
		switch {
		case r.Status == sched.KeyTaken:
			return !same, v
		case r.Status == sched.OK && r.Workflow == id:
			return same, v
		case !w.mayHaveEnded():
			return false, v
		}
		v = v.with(id, w.failed()) // It is gone.
	}
	if r.Status != sched.OK {
		return r.Status == sched.OverCapacity, v
	}
	w := known{key: c.Key}
	for _, spec := range c.Tasks {
		w.tasks = append(w.tasks, knownTask{TaskSpec: spec})
	}
	return v.issue(r.Workflow), v.with(r.Workflow, w)
}

func (v view) newestWithKey(key string) (newest uint64) {
	for id, w := range v.workflows {
		if key != "" && w.key == key {
			newest = max(newest, id)
		}
	}
	return newest
}

func (v *view) issue(id uint64) bool {
	newer := id > v.newest
	v.newest = id
	return newer
}

func (v view) with(id uint64, w known) view {
	v.workflows = maps.Clone(v.workflows)
	v.workflows[id] = w
	return v
}

func (w known) with(i int, t knownTask) known {
	w.tasks = slices.Clone(w.tasks)
	w.tasks[i] = t
	return w
}

// mayHaveEnded allows for failed attempts that nobody has heard of.
func (w known) mayHaveEnded() bool {
	return w.ended != 0 || slices.ContainsFunc(w.tasks, func(t knownTask) bool { return !t.done })
}

func (w known) failed() known {
	if w.ended == 0 {
		w.ended = sched.WorkflowFailed
	}
	return w
}

func (v view) claim(types []string, r sched.Result) (bool, view) {
	w, ok := v.workflows[r.Workflow]
	if !ok || w.ended != 0 || r.Task >= len(w.tasks) {
		return false, v
	}
	t := w.tasks[r.Task]
	blocked := slices.ContainsFunc(t.Dependencies, func(d int) bool { return !w.tasks[d].done })
	possible := v.issue(r.Token) && !t.done && !blocked && t.attempts < t.MaxAttempts && slices.Contains(types, t.Type)
	t.token, t.leaseEnd = r.Token, false
	t.attempts++
	return possible, v.with(r.Workflow, w.with(r.Task, t))
}

func (v view) finish(c sched.Command, r sched.Result) (bool, view) {
	for id, w := range v.workflows {
		for i, t := range w.tasks {
			if t.token != c.Token {
				continue
			}
			switch {
			case r.Status == sched.StaleLease:
				t.leaseEnd = true // Whatever has ended it.
				return true, v.with(id, w.with(i, t))
			case w.ended != 0 || t.leaseEnd || r.Status != sched.OK:
				return false, v
			case c.Kind == sched.Renew:
				return true, v
			case c.Success && len(c.Result) > t.MaxResultBytes:
				return true, v.with(id, w.failed())
			}
			t.leaseEnd = true
			if c.Success {
				t.done, t.result = true, string(c.Result)
			}
			w = w.with(i, t)
			if !w.mayHaveEnded() {
				w.ended = sched.WorkflowSucceeded
			}
			return true, v.with(id, w)
		}
	}
	return r.Status == sched.StaleLease, v // A later claim has replaced the token.
}

func (v view) read(op Operation) (bool, view) {
	w, ok := v.workflows[op.Workflow]
	if !ok {
		return false, v // The client knows the workflow, so it exists.
	}
	if op.Found == nil {
		return w.mayHaveEnded(), v.with(op.Workflow, w.failed())
	}
	have := *op.Found
	switch {
	case have.State == sched.WorkflowRunning && w.ended != 0,
		have.State != sched.WorkflowRunning && w.ended != 0 && have.State != w.ended,
		w.ended == 0 && have.State != sched.WorkflowRunning && (have.State != sched.WorkflowFailed || !w.mayHaveEnded()):
		return false, v
	}
	if have.State != sched.WorkflowRunning {
		w = w.failed()
	}
	for i, t := range w.tasks {
		h := have.Tasks[i]
		if (h.State == sched.TaskSucceeded) != t.done || t.done && string(h.Result) != t.result ||
			h.Token < t.token || h.Attempts < t.attempts || h.State == sched.TaskLeased && h.Token == t.token && t.leaseEnd {
			return false, v
		}
		t.leaseEnd = h.State != sched.TaskLeased
		t.token, t.attempts = h.Token, h.Attempts
		v.newest = max(v.newest, h.Token)
		w = w.with(i, t)
	}
	return true, v.with(op.Workflow, w)
}

func isLinearizable(history []Operation) porcupine.CheckResult {
	model := porcupine.Model{
		Init: func() any { return view{sessions: map[uint64]uint64{}, workflows: map[uint64]known{}} },
		Step: func(state, input, _ any) (bool, any) {
			return state.(view).step(input.(Operation)) //nolint:errcheck // the model holds nothing else
		},
		Equal: reflect.DeepEqual,
	}
	var ops []porcupine.Operation
	for _, op := range history {
		ops = append(ops, porcupine.Operation{Input: op, Call: int64(op.Call), Return: int64(op.Return)})
	}
	return porcupine.CheckOperationsTimeout(model, ops, 20*time.Second)
}

func TestHistoriesAreLinearizable(t *testing.T) {
	for _, profile := range Profiles() {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%s/%d", profile, seed), func(t *testing.T) {
				t.Parallel()
				history := Run(mustPlan(t, profile, seed), nil).History
				if len(history) < 100 {
					t.Errorf("only %d operations", len(history))
				}
				if got := isLinearizable(history); got != porcupine.Ok {
					t.Errorf("%d operations: %v", len(history), got)
				}
			})
		}
	}
}

// A checker that accepts everything would pass the test above.
func TestImpossibleHistoriesAreNotLinearizable(t *testing.T) {
	ok := func(r sched.Result) sched.Result { r.Status = sched.OK; return r }
	specs := []sched.TaskSpec{{Type: "a", MaxAttempts: 3, MaxResultBytes: 9}, {Type: "a", MaxAttempts: 3, Dependencies: []int{0}}}
	at := func(call, back time.Duration, op Operation) Operation { op.Call, op.Return = call, back; return op }
	submit := Operation{Session: 2, Seq: 1, Command: sched.Command{Kind: sched.Submit, Tasks: specs}, Result: ok(sched.Result{Workflow: 5})}
	earlier := submit // It has the lower ID, but the higher number.
	earlier.Seq, earlier.Result.Workflow = 2, 3
	keyed := func(seq, workflow uint64, tasks []sched.TaskSpec) Operation {
		return Operation{Session: 2, Seq: seq, Command: sched.Command{Kind: sched.SubmitWithKey, Key: "k", Tasks: tasks}, Result: ok(sched.Result{Workflow: workflow})}
	}
	claim := func(seq uint64, task int, token uint64) Operation {
		return Operation{Session: 3, Seq: seq, Command: sched.Command{Kind: sched.Claim, Types: []string{"a"}}, Result: ok(sched.Result{Workflow: 5, Task: task, Token: token})}
	}
	complete := func(session, seq, token uint64, status sched.Status) Operation {
		return Operation{Session: session, Seq: seq, Command: sched.Command{Kind: sched.Complete, Token: token, Success: true}, Result: sched.Result{Status: status}}
	}
	cancel := Operation{Session: 2, Seq: 2, Command: sched.Command{Kind: sched.Cancel, Workflow: 5}, Result: ok(sched.Result{})}
	read := func(state sched.WorkflowState, first sched.Task) Operation {
		return Operation{Workflow: 5, Found: &sched.Workflow{ID: 5, State: state, Tasks: []sched.Task{first, {State: sched.TaskBlocked}}}}
	}
	running := read(sched.WorkflowRunning, sched.Task{State: sched.TaskReady})
	for _, tt := range []struct {
		name string
		want porcupine.CheckResult
		// Operations without times follow one another.
		history []Operation
	}{
		{"a key finds its workflow", porcupine.Ok, []Operation{keyed(1, 5, specs), keyed(2, 5, specs)}},
		{"a key gets a second workflow", porcupine.Illegal, []Operation{keyed(1, 5, specs), claim(1, 0, 7), complete(4, 1, 7, sched.OK), claim(2, 1, 9), keyed(2, 11, specs), complete(4, 2, 9, sched.OK)}},
		{"a key finds a workflow with other tasks", porcupine.Illegal, []Operation{keyed(1, 5, specs), keyed(2, 5, specs[:1])}},
		{"a lease that expired in between", porcupine.Ok, []Operation{submit, claim(1, 0, 7), claim(2, 0, 9), complete(4, 1, 7, sched.StaleLease), complete(4, 2, 9, sched.OK), claim(3, 1, 11)}},
		{"a stale completion is accepted", porcupine.Illegal, []Operation{submit, claim(1, 0, 7), claim(2, 0, 9), complete(4, 1, 7, sched.OK)}},
		{"a completion is accepted twice", porcupine.Illegal, []Operation{submit, claim(1, 0, 7), complete(4, 1, 7, sched.OK), complete(4, 2, 7, sched.OK)}},
		{"a token gets smaller", porcupine.Illegal, []Operation{submit, claim(1, 0, 9), claim(2, 0, 7)}},
		{"a task is claimed before its dependency is done", porcupine.Illegal, []Operation{submit, claim(1, 1, 7)}},
		{"a finished task is claimed", porcupine.Illegal, []Operation{submit, claim(1, 0, 7), complete(4, 1, 7, sched.OK), claim(2, 0, 9)}},
		{"a task has too many attempts", porcupine.Illegal, []Operation{submit, claim(1, 0, 7), claim(2, 0, 8), claim(3, 0, 9), claim(4, 0, 10)}},
		{"a cancelled workflow goes on", porcupine.Illegal, []Operation{submit, cancel, claim(1, 0, 7)}},
		{"a read misses a cancellation", porcupine.Illegal, []Operation{submit, cancel, running}},
		{"a read misses a claim", porcupine.Illegal, []Operation{submit, claim(1, 0, 7), running}},
		{"a read misses a claim that is not answered yet", porcupine.Ok, []Operation{submit, at(20, 60, claim(1, 0, 7)), at(30, 40, running)}},
		{"a command runs after the next one of its session", porcupine.Illegal, []Operation{at(0, never, submit), at(20, 30, earlier)}},
		{"a workflow has failed although every task is done", porcupine.Illegal, []Operation{
			submit, claim(1, 0, 7), complete(4, 1, 7, sched.OK), claim(2, 1, 9), complete(4, 2, 9, sched.OK),
			read(sched.WorkflowFailed, sched.Task{State: sched.TaskSucceeded, Token: 7, Attempts: 1}),
		}},
	} {
		for i := range tt.history {
			if op := &tt.history[i]; op.Return == 0 {
				op.Call, op.Return = time.Duration(10*i), time.Duration(10*i+5)
			}
		}
		if got := isLinearizable(tt.history); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}
