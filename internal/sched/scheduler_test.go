package sched

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// log checks the scheduler after each command.
type log struct {
	*testing.T
	*Scheduler
	index  uint64
	begun  []Timer // by the last command
	timers []Timer // that were ever begun and are still armed
}

func newLog(t *testing.T, s Settings) *log { return &log{T: t, Scheduler: New(s), index: 1} }

func small() Settings {
	return Settings{
		Version: Latest, TotalBytes: 10_000, PayloadBytes: 100, ResultBytes: 100, Tasks: 10, Dependencies: 3,
		LeaseDuration: 10 * time.Second, AttemptDuration: time.Minute,
		Backoff: time.Second, MaxBackoff: 5 * time.Second, Retention: time.Hour,
	}
}

// An empty claim gives a Result without a status.
func (l *log) do(command []byte) Result {
	l.Helper()
	l.index++
	b := l.Apply(l.index, command)
	l.check()
	if b == nil {
		return Result{}
	}
	r, err := DecodeResult(b)
	if err != nil {
		l.Fatal(err)
	}
	return r
}

func (l *log) want(command []byte, status Status) Result {
	l.Helper()
	r := l.do(command)
	if r.Status != status {
		l.Fatalf("status = %d at index %d, want %d", r.Status, l.index, status)
	}
	return r
}

func (l *log) check() {
	l.Helper()
	restored := New(Settings{})
	restored.Restore(l.Snapshot())
	options := cmp.Options{cmp.AllowUnexported(Scheduler{}, taskRef{}), cmpopts.EquateEmpty(), cmpopts.IgnoreFields(Scheduler{}, "newTimers")}
	if diff := cmp.Diff(restored, l.Scheduler, options); diff != "" {
		l.Fatalf("index %d: the scheduler differs from its restored snapshot (-restored +got):\n%s", l.index, diff)
	}
	if l.used > l.settings.TotalBytes {
		l.Fatalf("index %d: %d bytes used of %d", l.index, l.used, l.settings.TotalBytes)
	}
	// A new leader asks for all timers at once and must get the same ones.
	l.begun = l.TakeNew()
	l.timers = slices.DeleteFunc(append(l.timers, l.begun...), func(timer Timer) bool {
		_, armed := l.Duration(timer)
		return !armed
	})
	byName := cmpopts.SortSlices(func(a, b Timer) bool { return fmt.Sprint(a) < fmt.Sprint(b) })
	if diff := cmp.Diff(l.timers, l.Armed(), byName, cmpopts.EquateEmpty()); diff != "" {
		l.Fatalf("index %d: armed timers (-begun +listed):\n%s", l.index, diff)
	}
}

func (l *log) states(id uint64) (states []TaskState) {
	for _, t := range l.workflows[id].Tasks {
		states = append(states, t.State)
	}
	return states
}

func (l *log) wantStates(id uint64, workflow WorkflowState, tasks ...TaskState) {
	l.Helper()
	if diff := cmp.Diff(tasks, l.states(id)); diff != "" || l.workflows[id].State != workflow {
		l.Fatalf("workflow is in state %d, want %d; tasks (-want +got):\n%s", l.workflows[id].State, workflow, diff)
	}
}

func spec(name string, dependencies ...int) TaskSpec {
	return TaskSpec{Type: name, Payload: []byte("payload"), Dependencies: dependencies, MaxAttempts: 2, MaxResultBytes: 50}
}

func claim() []byte { return ClaimTask([]string{"a", "b"}) }

func TestTasksRunInTheOrderOfTheirDependencies(t *testing.T) {
	l := newLog(t, small())
	id := l.want(SubmitWorkflow("", []TaskSpec{spec("a"), spec("a", 0), spec("b", 0), spec("a", 1, 2)}), OK).Workflow
	l.wantStates(id, WorkflowRunning, TaskReady, TaskBlocked, TaskBlocked, TaskBlocked)
	for _, round := range [][]int{{0}, {1, 2}, {3}} {
		var tokens []uint64
		for _, want := range round {
			r := l.want(claim(), OK)
			if r.Workflow != id || r.Task != want || r.Token != l.index {
				t.Fatalf("claimed %+v at index %d, want task %d of %d", r, l.index, want, id)
			}
			tokens = append(tokens, r.Token)
		}
		if r := l.do(claim()); r.Status != 0 {
			t.Fatalf("claimed %+v although everything else is blocked", r)
		}
		for _, token := range tokens {
			l.want(CompleteTask(token, true, []byte("result")), OK)
		}
	}
	l.wantStates(id, WorkflowSucceeded, TaskSucceeded, TaskSucceeded, TaskSucceeded, TaskSucceeded)
}

func TestClaimTakesTheTaskThatHasBeenReadyForLongest(t *testing.T) {
	l := newLog(t, small())
	first := l.want(SubmitWorkflow("", []TaskSpec{spec("b"), spec("a", 0)}), OK).Workflow
	second := l.want(SubmitWorkflow("", []TaskSpec{spec("a"), spec("other")}), OK).Workflow
	token := l.want(ClaimTask([]string{"b"}), OK).Token
	l.want(CompleteTask(token, true, nil), OK) // Now the older workflow has the newer ready task.
	for _, want := range []uint64{second, first} {
		if r := l.want(ClaimTask([]string{"b", "a"}), OK); r.Workflow != want {
			t.Errorf("claimed a task of workflow %d, want %d", r.Workflow, want)
		}
	}
	if l.Ready("a") != 0 || l.Ready("other") != 1 {
		t.Errorf("%d and %d tasks are ready, want 0 and 1", l.Ready("a"), l.Ready("other"))
	}
}

func TestOnlyTheActiveLeaseCounts(t *testing.T) {
	for name, end := range map[string]func(l *log, r Result){
		"expired":       func(l *log, r Result) { l.want(TimerFired(Timer{Kind: LeaseExpired, ID: r.Token}), OK) },
		"took too long": func(l *log, r Result) { l.want(TimerFired(Timer{Kind: AttemptExpired, ID: r.Token}), OK) },
		"failed":        func(l *log, r Result) { l.want(CompleteTask(r.Token, false, nil), OK) },
		"completed":     func(l *log, r Result) { l.want(CompleteTask(r.Token, true, nil), OK) },
		"cancelled":     func(l *log, r Result) { l.want(CancelWorkflow(r.Workflow), OK) },
	} {
		t.Run(name, func(t *testing.T) {
			l := newLog(t, small())
			l.want(SubmitWorkflow("", []TaskSpec{spec("a")}), OK)
			old := l.want(claim(), OK)
			end(l, old)
			l.want(TimerFired(Timer{Kind: BackoffOver, ID: old.Workflow, Version: 1}), map[bool]Status{true: OK, false: NotFound}[l.states(old.Workflow)[0] == TaskBackoff])
			current := l.do(claim())
			before := l.Snapshot()
			for _, late := range [][]byte{
				CompleteTask(old.Token, true, []byte("late")), CompleteTask(old.Token, false, nil), RenewLease(old.Token),
			} {
				l.want(late, StaleLease)
			}
			if !bytes.Equal(before, l.Snapshot()) {
				t.Error("a stale lease has changed the state")
			}
			if current.Status == OK {
				if current.Token <= old.Token {
					t.Errorf("token %d follows %d, want a larger one", current.Token, old.Token)
				}
				l.want(CompleteTask(current.Token, true, nil), OK)
			}
		})
	}
}

func TestTimerThatWasOvertakenDoesNothing(t *testing.T) {
	l := newLog(t, small())
	id := l.want(SubmitWorkflow("", []TaskSpec{spec("a")}), OK).Workflow
	token := l.want(claim(), OK).Token
	l.want(RenewLease(token), OK)
	for _, timer := range []Timer{
		{Kind: LeaseExpired, ID: token}, // before the renewal
		{Kind: LeaseExpired, ID: token, Version: 2},
		{Kind: AttemptExpired, ID: token + 1},
		{Kind: AttemptExpired, ID: token, Version: 1},
		{Kind: BackoffOver, ID: id},
		{Kind: BackoffOver, ID: id, Task: 1},
		{Kind: BackoffOver, ID: id + 1},
		{Kind: RetentionOver, ID: id},
		{Kind: RetentionOver, ID: id + 1},
		{Kind: 99, ID: id},
	} {
		l.want(TimerFired(timer), NotFound)
	}
	l.wantStates(id, WorkflowRunning, TaskLeased)
	l.want(TimerFired(Timer{Kind: LeaseExpired, ID: token, Version: 1}), OK)
	l.want(TimerFired(Timer{Kind: AttemptExpired, ID: token}), NotFound) // One attempt ends once.
	l.wantStates(id, WorkflowRunning, TaskBackoff)
}

func TestTaskFailsAfterItsLastAttempt(t *testing.T) {
	l := newLog(t, small())
	id := l.want(SubmitWorkflow("", []TaskSpec{spec("a"), spec("b"), spec("b", 0), spec("b")}), OK).Workflow
	l.want(CompleteTask(l.want(ClaimTask([]string{"b"}), OK).Token, true, nil), OK)
	other := l.want(ClaimTask([]string{"b"}), OK).Token
	for attempt := range uint64(2) {
		token := l.want(ClaimTask([]string{"a"}), OK).Token
		l.want(CompleteTask(token, false, []byte("broken")), OK)
		if attempt == 0 {
			l.wantStates(id, WorkflowRunning, TaskBackoff, TaskSucceeded, TaskBlocked, TaskLeased)
			l.want(TimerFired(Timer{Kind: BackoffOver, ID: id, Version: 1}), OK)
		}
	}
	l.wantStates(id, WorkflowFailed, TaskFailed, TaskSucceeded, TaskCancelled, TaskCancelled)
	l.want(CompleteTask(other, true, nil), StaleLease)
	if got := string(l.workflows[id].Tasks[0].Result); got != "broken" {
		t.Errorf("error of the failed task = %q, want that of its last attempt", got)
	}
	l.want(CancelWorkflow(id), NotRunning)
	l.want(TimerFired(Timer{Kind: RetentionOver, ID: id}), OK)
	l.want(CancelWorkflow(id), NotFound)
	if l.used != 0 {
		t.Errorf("%d bytes are still charged without a workflow", l.used)
	}
}

func TestResultThatIsTooLargeFailsTheTask(t *testing.T) {
	l := newLog(t, small())
	id := l.want(SubmitWorkflow("", []TaskSpec{spec("a")}), OK).Workflow
	l.want(CompleteTask(l.want(claim(), OK).Token, true, make([]byte, 51)), OK)
	l.wantStates(id, WorkflowFailed, TaskFailed)
	if got := l.workflows[id].Tasks[0].Attempts; got != 1 {
		t.Errorf("the task shows %d attempts, want 1", got)
	}

	id = l.want(SubmitWorkflow("", []TaskSpec{spec("a")}), OK).Workflow
	l.want(CompleteTask(l.want(claim(), OK).Token, false, make([]byte, messageBytes+1)), OK)
	if got := len(l.workflows[id].Tasks[0].Result); got != messageBytes {
		t.Errorf("error message of %d bytes is kept, want %d", got, messageBytes)
	}
}

func TestTaskWithoutAResultSaysWhyItFailed(t *testing.T) {
	l := newLog(t, small())
	id := l.want(SubmitWorkflow("", []TaskSpec{{Type: "a", MaxAttempts: 1}}), OK).Workflow
	l.want(CompleteTask(l.want(claim(), OK).Token, false, []byte("disk full")), OK)
	if got := string(l.workflows[id].Tasks[0].Result); got != "disk full" {
		t.Errorf("error message = %q, want %q", got, "disk full")
	}
}

func TestFullSchedulerStillAcceptsResults(t *testing.T) {
	s := small()
	s.TotalBytes = 2 * (workflowOverhead + taskOverhead + len("a") + len("payload") + messageBytes)
	l := newLog(t, s)
	submit := SubmitWorkflow("", []TaskSpec{spec("a")})
	l.want(submit, OK)
	l.want(submit, OK)
	l.want(submit, OverCapacity)
	r := l.want(claim(), OK)
	l.want(CompleteTask(r.Token, true, make([]byte, 50)), OK)
	l.want(submit, OverCapacity)
	l.want(TimerFired(Timer{Kind: RetentionOver, ID: r.Workflow}), OK)
	l.want(submit, OK)
}

func TestKeyBelongsToOneWorkflow(t *testing.T) {
	s := small()
	s.TotalBytes = 700 // for one workflow
	l := newLog(t, s)
	submit := SubmitWorkflow("order 42", []TaskSpec{spec("a")})
	id := l.want(submit, OK).Workflow
	again := func() {
		t.Helper()
		if got := l.want(submit, OK).Workflow; got != id {
			t.Errorf("the key finds workflow %d, want %d", got, id)
		}
	}
	again()
	l.want(SubmitWorkflow("order 42", []TaskSpec{spec("b")}), KeyTaken)
	l.want(SubmitWorkflow("order 42", []TaskSpec{spec("a"), spec("a")}), KeyTaken)
	l.want(SubmitWorkflow("order 43", []TaskSpec{spec("a")}), OverCapacity)
	l.want(CompleteTask(l.want(claim(), OK).Token, true, nil), OK)
	again()
	l.want(TimerFired(Timer{Kind: RetentionOver, ID: id}), OK)
	if next := l.want(submit, OK).Workflow; next == id {
		t.Errorf("the key still finds workflow %d, which is gone", id)
	}
}

func TestListShowsTheNewestFirst(t *testing.T) {
	s := New(DefaultSettings())
	var want []Summary
	for id := uint64(pageSize + 2); id > 0; id-- {
		want = append(want, Summary{ID: id, Key: fmt.Sprint(id), State: WorkflowRunning})
	}
	for _, w := range slices.Backward(want) {
		s.Apply(w.ID, SubmitWorkflow(w.Key, []TaskSpec{spec("a")}))
	}
	want[1].State = WorkflowCancelled
	s.Apply(pageSize+3, CancelWorkflow(want[1].ID))
	for _, tt := range []struct {
		name  string
		state WorkflowState
		below uint64
		want  []Summary
	}{
		{"first page", 0, math.MaxUint64, want[:pageSize]},
		{"last page", 0, want[pageSize-1].ID, want[pageSize:]},
		{"cancelled", WorkflowCancelled, math.MaxUint64, want[1:2]},
		{"failed", WorkflowFailed, math.MaxUint64, nil},
	} {
		if diff := cmp.Diff(tt.want, s.List(tt.state, tt.below)); diff != "" {
			t.Errorf("%s (-want +got):\n%s", tt.name, diff)
		}
	}
}

func TestInvalidWorkflowsAreRefused(t *testing.T) {
	change := func(f func(*TaskSpec)) []TaskSpec {
		tasks := []TaskSpec{spec("a"), spec("a"), spec("a"), spec("a"), spec("a", 0)}
		f(&tasks[4])
		return tasks
	}
	for name, tasks := range map[string][]TaskSpec{
		"no tasks":                   nil,
		"too many tasks":             make([]TaskSpec, 11),
		"no type":                    change(func(t *TaskSpec) { t.Type = "" }),
		"long type":                  change(func(t *TaskSpec) { t.Type = strings.Repeat("a", maxTypeBytes+1) }),
		"large payload":              change(func(t *TaskSpec) { t.Payload = make([]byte, 101) }),
		"large results":              change(func(t *TaskSpec) { t.MaxResultBytes = 101 }),
		"no attempts":                change(func(t *TaskSpec) { t.MaxAttempts = 0 }),
		"too many attempts":          change(func(t *TaskSpec) { t.MaxAttempts = maxAttempts + 1 }),
		"too many dependencies":      change(func(t *TaskSpec) { t.Dependencies = []int{0, 1, 2, 3} }),
		"dependency on itself":       change(func(t *TaskSpec) { t.Dependencies = []int{4} }),
		"the same dependency, twice": change(func(t *TaskSpec) { t.Dependencies = []int{1, 1} }),
	} {
		l := newLog(t, small())
		if l.do(SubmitWorkflow("", tasks)).Status != Invalid || len(l.workflows) > 0 {
			t.Errorf("%s: the workflow was accepted", name)
		}
	}
	l := newLog(t, small())
	l.want(SubmitWorkflow(strings.Repeat("k", maxKeyBytes+1), []TaskSpec{spec("a")}), Invalid)
	l.want(SubmitWorkflow(strings.Repeat("k", maxKeyBytes), change(func(t *TaskSpec) {
		*t = TaskSpec{Type: strings.Repeat("a", maxTypeBytes), Payload: make([]byte, 100), Dependencies: []int{0, 1, 2}, MaxAttempts: maxAttempts, MaxResultBytes: 100}
	})), OK)
	l.want(SubmitWorkflow("", slices.Repeat([]TaskSpec{spec("a")}, 10)), OK)
	l.want(ClaimTask(slices.Repeat([]string{"a"}, maxTypes)), OK)
	l.want(ClaimTask(nil), Invalid)
	l.want(ClaimTask(make([]string, maxTypes+1)), Invalid)
}

func TestBackoffDoublesUpToALimit(t *testing.T) {
	s := small()
	for i, want := range []time.Duration{1, 2, 4, 5, 5} {
		if got := s.backoff(i + 1); got != want*time.Second {
			t.Errorf("backoff after attempt %d = %v, want %v", i+1, got, want*time.Second)
		}
	}
	if got := s.backoff(maxAttempts); got != s.MaxBackoff {
		t.Errorf("backoff after the last attempt = %v, want %v", got, s.MaxBackoff)
	}
}

func TestRandomCommandsKeepTheSchedulerConsistent(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 0))
			l := newLog(t, small())
			var tokens, workflows []uint64
			pick := func(ids []uint64) uint64 {
				if len(ids) == 0 {
					return 0
				}
				return ids[max(0, len(ids)-1-r.IntN(5))]
			}
			for range 300 {
				switch r.IntN(8) {
				case 0, 1:
					tasks := []TaskSpec{spec("a")}
					for i := range r.IntN(4) {
						tasks = append(tasks, spec([]string{"a", "b"}[r.IntN(2)], r.IntN(i+1)))
					}
					workflows = append(workflows, l.do(SubmitWorkflow([]string{"", "", "k", "l"}[r.IntN(4)], tasks)).Workflow)
				case 2, 3:
					if r := l.do(claim()); r.Status == OK {
						tokens = append(tokens, r.Token)
					}
				case 4:
					l.do(CompleteTask(pick(tokens), r.IntN(3) > 0, make([]byte, r.IntN(60))))
				case 5:
					l.do(RenewLease(pick(tokens)))
				case 6:
					if timers := l.Armed(); len(timers) > 0 {
						l.want(TimerFired(timers[r.IntN(len(timers))]), OK)
					}
				case 7:
					if r.IntN(4) == 0 {
						l.do(CancelWorkflow(pick(workflows)))
					}
				}
			}
		})
	}
}

func TestEveryWaitArmsATimer(t *testing.T) {
	l := newLog(t, small())
	want := func(timers ...Timer) {
		t.Helper()
		if diff := cmp.Diff(timers, l.begun); diff != "" {
			t.Fatalf("new timers (-want +got):\n%s", diff)
		}
	}
	id := l.want(SubmitWorkflow("", []TaskSpec{spec("a")}), OK).Workflow
	want()
	token := l.want(claim(), OK).Token
	want(Timer{Kind: LeaseExpired, ID: token}, Timer{Kind: AttemptExpired, ID: token})
	l.want(RenewLease(token), OK)
	want(Timer{Kind: LeaseExpired, ID: token, Version: 1})
	l.want(CompleteTask(token, false, nil), OK)
	want(Timer{Kind: BackoffOver, ID: id, Version: 1})
	l.want(CancelWorkflow(id), OK)
	want(Timer{Kind: RetentionOver, ID: id})
}

// everyKind fits a workflow that is submitted at index 2 and claimed at index 3.
func everyKind() [][]byte {
	return [][]byte{
		SubmitWorkflow("k", []TaskSpec{spec("a"), spec("b", 0)}), claim(), CompleteTask(3, true, []byte("x")), CompleteTask(3, false, nil),
		SubmitWorkflow("", []TaskSpec{spec("a")}), UpgradeTo(Latest),
		RenewLease(3), CancelWorkflow(2), TimerFired(Timer{Kind: LeaseExpired, ID: 3}), TimerFired(Timer{Kind: BackoffOver, ID: 2, Version: 1}),
	}
}

func TestIncompleteCommandsAreRefused(t *testing.T) {
	for _, command := range everyKind() {
		l := newLog(t, small())
		for n := range command {
			l.want(command[:n], Invalid)
		}
		l.want(append(slices.Clone(command), 0), Invalid)
	}
}

func TestDecodingStopsAtTheFirstError(t *testing.T) {
	command := append([]byte{byte(Submit), 0, 100}, bytes.Repeat([]byte{0xff}, 100)...)
	if c, err := DecodeCommand(command); err == nil || len(c.Tasks) > 1 {
		t.Errorf("decoded %d tasks, error %v; want one at most and an error", len(c.Tasks), err)
	}
}

func TestSchedulerKeepsNothingOfItsInput(t *testing.T) {
	l := newLog(t, small())
	command := SubmitWorkflow("", []TaskSpec{{Type: "a", Payload: []byte("payload"), MaxAttempts: 1, MaxResultBytes: 10}})
	l.want(command, OK)
	completion := CompleteTask(l.want(claim(), OK).Token, true, []byte("result"))
	l.want(completion, OK)
	want := l.Snapshot()
	clear(command)
	clear(completion)
	state := l.Snapshot()
	restored := New(small())
	restored.Restore(state)
	clear(state)
	for _, s := range []*Scheduler{l.Scheduler, restored} {
		if !bytes.Equal(s.Snapshot(), want) {
			t.Error("the state changes with a buffer that it was read from")
		}
	}
}

func FuzzApply(f *testing.F) {
	for _, command := range everyKind() {
		f.Add(command)
	}
	f.Fuzz(func(t *testing.T, command []byte) {
		if c, err := DecodeCommand(command); err == nil && c.Version > Latest {
			t.Skip("it has to stop the member")
		}
		l := newLog(t, small())
		l.want(SubmitWorkflow("", []TaskSpec{spec("a"), spec("b", 0)}), OK)
		l.want(claim(), OK)
		l.do(command)
		l.do(command)
	})
}
