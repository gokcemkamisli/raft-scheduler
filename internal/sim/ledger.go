package sim

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

// ledger is a second implementation of sessions and scheduler, written from docs/design.md,
// section 7, to be obviously right. It keeps no queues, totals or tables, but looks at every
// workflow each time.
type ledger struct {
	w         *world
	settings  sched.Settings
	limits    session.Settings
	sessions  map[uint64]*account
	workflows map[uint64]*plannedWorkflow
}

type account struct {
	owner         session.Owner
	seq, activity uint64
	active        time.Duration // when it was opened or ran its last command
	result        sched.Result  // its Status is 0 while the command seq has found nothing
}

type plannedWorkflow struct {
	submitted uint64
	key       string
	at, ended time.Duration
	state     sched.WorkflowState
	tasks     []*plannedTask
}

type plannedTask struct {
	sched.TaskSpec
	workflow *plannedWorkflow
	position int

	attempts  int
	token     uint64 // of the last lease
	renewals  uint64
	leased    bool
	claimed   time.Duration
	renewed   time.Duration // or claimed
	waiting   bool          // for the end of its backoff
	since     time.Duration // when that began
	waited    uint64        // when that ended last
	succeeded uint64        // when it did, or 0
	failed    bool
	result    []byte
}

func newLedger(w *world) *ledger {
	return &ledger{
		w: w, settings: w.plan.schedulerSettings(), limits: sessionSettings(),
		sessions: map[uint64]*account{}, workflows: map[uint64]*plannedWorkflow{},
	}
}

func (l *ledger) apply(index uint64, request []byte) (session.Status, uint64, sched.Result) {
	q, _ := session.DecodeRequest(request)
	a := l.sessions[q.Session]
	switch q.Kind {
	case session.KindOpen:
		owner, limit := session.Owner(q.Rest[0]), l.limits.Clients
		if owner == session.Worker {
			limit = l.limits.Workers
		}
		for _, id := range sortedKeys(l.sessions) {
			if l.sessions[id].owner == owner {
				limit--
			}
		}
		if limit <= 0 {
			l.w.cover(TooManySessions)
			return session.Full, 0, sched.Result{}
		}
		l.sessions[index] = &account{owner: owner, activity: index, active: l.w.now}
		return session.Done, index, sched.Result{}
	case session.KindUnnumbered:
		return session.Done, 0, l.record(index, q.Rest)
	case session.KindClose, session.KindExpire, session.KindCommand:
	}
	if a == nil {
		return session.Expired, q.Session, sched.Result{}
	}
	switch {
	case q.Kind == session.KindClose, q.Kind == session.KindExpire && q.Seq == a.activity:
		if q.Kind == session.KindExpire {
			l.w.cover(SessionTimedOut)
			l.waited(a.active, l.limits.Timeout)
		}
		delete(l.sessions, q.Session)
		return session.Done, q.Session, sched.Result{}
	case q.Kind == session.KindExpire:
		return session.Superseded, q.Session, sched.Result{}
	case q.Seq < a.seq:
		l.w.cover(LateCopyRefused)
		return session.Superseded, q.Session, sched.Result{}
	case q.Seq == a.seq && a.result.Status != 0:
		l.w.cover(RetryAnswered)
		if a.result.Token != 0 {
			l.w.cover(ClaimRepeated)
		}
		if a.result.Status == sched.OverCapacity {
			l.w.cover(RefusalRepeated)
		}
		return session.Done, q.Session, a.result
	}
	a.seq, a.activity, a.active, a.result = q.Seq, index, l.w.now, l.record(index, q.Rest)
	return session.Done, q.Session, a.result
}

func (l *ledger) record(index uint64, command []byte) sched.Result {
	c, err := sched.DecodeCommand(command)
	if err != nil {
		return sched.Result{Status: sched.Invalid}
	}
	return l.run(index, c)
}

func (l *ledger) run(index uint64, c sched.Command) sched.Result {
	stale := sched.Result{Status: sched.StaleLease}
	switch c.Kind {
	case sched.Submit, sched.SubmitWithKey:
		return l.submit(index, c.Key, c.Tasks)
	case sched.Cancel:
		w := l.workflows[c.Workflow]
		switch {
		case w == nil:
			return sched.Result{Status: sched.NotFound}
		case w.state != sched.WorkflowRunning:
			return sched.Result{Status: sched.NotRunning}
		}
		l.end(w, sched.WorkflowCancelled)
		return sched.Result{Status: sched.OK}
	case sched.Claim:
		t := l.oldestReady(c.Types)
		if t == nil {
			l.w.cover(ClaimFoundNothing)
			return sched.Result{}
		}
		if t.attempts > 0 {
			l.w.cover(TaskRetried)
		}
		t.leased, t.token, t.renewals = true, index, 0
		t.claimed, t.renewed = l.w.now, l.w.now
		t.attempts++
		return sched.Result{Status: sched.OK, Workflow: t.workflow.submitted, Task: t.position, Token: index}
	case sched.Renew:
		t := l.leased(c.Token)
		if t == nil {
			l.w.cover(RenewedTooLate)
			return stale
		}
		t.renewals++
		t.renewed = l.w.now
		return sched.Result{Status: sched.OK}
	case sched.Complete:
		t := l.leased(c.Token)
		if t == nil {
			l.coverStaleCompletion(c.Token)
			return stale
		}
		if c.Success && len(c.Result) <= t.MaxResultBytes {
			t.leased, t.succeeded, t.result = false, index, c.Result
			if !slices.ContainsFunc(t.workflow.tasks, func(t *plannedTask) bool { return t.succeeded == 0 }) {
				l.end(t.workflow, sched.WorkflowSucceeded)
			}
			return sched.Result{Status: sched.OK}
		}
		message := c.Result
		if c.Success {
			message = []byte("the result is larger than the task allows")
		}
		l.attemptFailed(t, message, !c.Success)
		return sched.Result{Status: sched.OK}
	case sched.Fire:
		return l.fire(index, c.Timer)
	case sched.Upgrade:
		if l.settings.Version < c.Version {
			l.settings.Version = c.Version
			l.w.cover(Upgraded)
		}
		return sched.Result{Status: sched.OK}
	}
	return sched.Result{Status: sched.Invalid}
}

func (l *ledger) submit(index uint64, key string, specs []sched.TaskSpec) sched.Result {
	if l.settings.Validate(key, specs) != nil {
		return sched.Result{Status: sched.Invalid}
	}
	w := &plannedWorkflow{submitted: index, key: key, at: l.w.now, state: sched.WorkflowRunning}
	for i, spec := range specs {
		w.tasks = append(w.tasks, &plannedTask{TaskSpec: spec, workflow: w, position: i})
	}
	bytes := w.bytes()
	for _, id := range sortedKeys(l.workflows) {
		other := l.workflows[id]
		switch {
		case key == "" || other.key != key:
			bytes += other.bytes()
		case slices.EqualFunc(other.tasks, specs, func(t *plannedTask, s sched.TaskSpec) bool { return reflect.DeepEqual(t.TaskSpec, s) }):
			l.w.cover(KeyFound)
			return sched.Result{Status: sched.OK, Workflow: id}
		default:
			l.w.cover(KeyRefused)
			return sched.Result{Status: sched.KeyTaken}
		}
	}
	if bytes > l.settings.TotalBytes {
		l.w.cover(RefusedForSpace)
		return sched.Result{Status: sched.OverCapacity}
	}
	l.workflows[index] = w
	return sched.Result{Status: sched.OK, Workflow: index}
}

func (w *plannedWorkflow) bytes() int {
	sum := 200 + len(w.key)
	for _, t := range w.tasks {
		sum += 200 + len(t.Type) + len(t.Payload) + 8*len(t.Dependencies)
		if w.state == sched.WorkflowRunning && t.succeeded == 0 {
			sum += max(t.MaxResultBytes, 256)
		} else {
			sum += len(t.result)
		}
	}
	return sum
}

func (l *ledger) end(w *plannedWorkflow, state sched.WorkflowState) {
	w.state, w.ended = state, l.w.now
	for _, t := range w.tasks {
		t.leased, t.waiting = false, false
	}
}

func (t *plannedTask) readySince() uint64 {
	if t.workflow.state != sched.WorkflowRunning || t.leased || t.waiting || t.succeeded != 0 {
		return 0
	}
	since := max(t.workflow.submitted, t.waited)
	for _, d := range t.Dependencies {
		if t.workflow.tasks[d].succeeded == 0 {
			return 0
		}
		since = max(since, t.workflow.tasks[d].succeeded)
	}
	return since
}

func (l *ledger) oldestReady(types []string) *plannedTask {
	var ready []*plannedTask
	for _, id := range sortedKeys(l.workflows) {
		for _, t := range l.workflows[id].tasks {
			if t.readySince() != 0 && slices.Contains(types, t.Type) {
				ready = append(ready, t)
			}
		}
	}
	if len(ready) == 0 {
		return nil
	}
	// The first among equals is the first task of its workflow.
	return slices.MinFunc(ready, func(a, b *plannedTask) int { return cmp.Compare(a.readySince(), b.readySince()) })
}

func (l *ledger) leased(token uint64) *plannedTask {
	if t := l.lastLeasedAs(token); t != nil && t.leased {
		return t
	}
	return nil
}

func (l *ledger) lastLeasedAs(token uint64) *plannedTask {
	for _, id := range sortedKeys(l.workflows) {
		for _, t := range l.workflows[id].tasks {
			if t.token == token && token != 0 {
				return t
			}
		}
	}
	return nil
}

func (l *ledger) attemptFailed(t *plannedTask, message []byte, retry bool) {
	t.leased, t.result = false, message[:min(len(message), max(t.MaxResultBytes, 256))]
	if retry && t.attempts < t.MaxAttempts {
		t.waiting, t.since = true, l.w.now
		return
	}
	t.failed = true
	l.end(t.workflow, sched.WorkflowFailed)
}

func (l *ledger) fire(index uint64, timer sched.Timer) sched.Result {
	done, late := sched.Result{Status: sched.OK}, sched.Result{Status: sched.NotFound}
	w := l.workflows[timer.ID]
	switch timer.Kind {
	case sched.LeaseExpired:
		if t := l.leased(timer.ID); t != nil && t.renewals == timer.Version {
			l.waited(t.renewed, l.settings.LeaseDuration)
			l.attemptFailed(t, []byte("the lease expired"), true)
			l.w.cover(LeaseRanOut)
			return done
		} else if t != nil {
			l.w.cover(ExpiredTooLate)
		}
	case sched.AttemptExpired:
		if t := l.leased(timer.ID); t != nil {
			l.waited(t.claimed, l.settings.AttemptDuration)
			l.attemptFailed(t, []byte("the attempt took too long"), true)
			l.w.cover(AttemptRanOut)
			return done
		}
	case sched.BackoffOver:
		if w == nil {
			break
		}
		if t := w.tasks[timer.Task]; t.waiting && uint64(t.attempts) == timer.Version {
			l.waited(t.since, min(l.settings.Backoff<<(t.attempts-1), l.settings.MaxBackoff))
			t.waiting, t.waited = false, index
			return done
		}
	case sched.RetentionOver:
		if w != nil && w.state != sched.WorkflowRunning {
			l.waited(w.ended, l.settings.Retention)
			delete(l.workflows, timer.ID)
			l.w.cover(WorkflowRemoved)
			return done
		}
	}
	return late
}

// waited allows for a leader with the fastest clock.
func (l *ledger) waited(since, d time.Duration) {
	fastest := time.Duration(slices.Max(l.w.plan.ClockRates))
	if passed := l.w.now - since; passed < d*1000/fastest {
		l.w.oracle.fail(checkTimer, "a wait of %v ends after %v", d, passed)
	}
}

func (l *ledger) coverStaleCompletion(token uint64) {
	t := l.lastLeasedAs(token)
	switch {
	case t != nil && t.workflow.state == sched.WorkflowCancelled:
		l.w.cover(CompletedAfterCancel)
	case t == nil: // A later lease has replaced it, or the workflow is gone.
		l.w.cover(CompletedAfterReassignment)
	}
}

func (l *ledger) compare(s *sched.Scheduler) string {
	if s.Version() != l.settings.Version {
		return fmt.Sprintf("version %d, want %d", s.Version(), l.settings.Version)
	}
	for _, id := range sortedKeys(l.workflows) {
		want := l.workflows[id]
		have, ok := s.Workflow(id)
		if !ok || have.Key != want.key || have.State != want.state || len(have.Tasks) != len(want.tasks) {
			return fmt.Sprintf("workflow %d is %+v, want %+v", id, have, *want)
		}
		for i, t := range want.tasks {
			if h := have.Tasks[i]; h.State != t.state() {
				return fmt.Sprintf("task %d of workflow %d is in state %d, want %d", i, id, h.State, t.state())
			} else if h.Attempts != t.attempts || h.Token != t.token || h.Renewals != t.renewals || string(h.Result) != string(t.result) {
				return fmt.Sprintf("task %d of workflow %d is %+v, want %+v", i, id, h, *t)
			}
		}
	}
	return ""
}

func (t *plannedTask) state() sched.TaskState {
	switch {
	case t.succeeded != 0:
		return sched.TaskSucceeded
	case t.failed:
		return sched.TaskFailed
	case t.workflow.state != sched.WorkflowRunning:
		return sched.TaskCancelled
	case t.leased:
		return sched.TaskLeased
	case t.waiting:
		return sched.TaskBackoff
	case t.readySince() != 0:
		return sched.TaskReady
	}
	return sched.TaskBlocked
}
