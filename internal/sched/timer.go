package sched

import (
	"container/heap"
	"fmt"
	"time"
)

// TimerKind says what a timer is for.
type TimerKind byte

const (
	// LeaseExpired ends an attempt whose worker has not renewed its lease.
	LeaseExpired TimerKind = iota + 1
	// AttemptExpired ends an attempt that takes too long, although it is renewed.
	AttemptExpired
	// BackoffOver makes a task ready for its next attempt.
	BackoffOver
	// RetentionOver removes a finished workflow.
	RetentionOver
)

// Timer names something that waits for time, exactly as it was when the wait began. If it
// has changed since, such as a lease that was renewed, the name no longer fits, and a timer
// that fires late does nothing.
type Timer struct {
	Kind    TimerKind
	ID      uint64 // the token of a lease, or a workflow
	Task    int    // for BackoffOver
	Version uint64 // the renewals of a lease, or the attempts of a task
}

// duration returns how long an armed timer takes, or false if it is not armed.
func (s *Scheduler) duration(t Timer) (time.Duration, bool) {
	switch t.Kind {
	case LeaseExpired:
		ref, ok := s.leases[t.ID]
		return s.settings.LeaseDuration, ok && t == Timer{Kind: LeaseExpired, ID: t.ID, Version: s.task(ref).renewals}
	case AttemptExpired:
		_, ok := s.leases[t.ID]
		return s.settings.AttemptDuration, ok && t == Timer{Kind: AttemptExpired, ID: t.ID}
	case BackoffOver:
		w := s.workflows[t.ID]
		if w == nil || t.Task < 0 || t.Task >= len(w.tasks) || w.tasks[t.Task].state != TaskBackoff || t.Version != uint64(w.tasks[t.Task].attempts) {
			return 0, false
		}
		return s.settings.backoff(w.tasks[t.Task].attempts), true
	case RetentionOver:
		w := s.workflows[t.ID]
		return s.settings.Retention, w != nil && w.state != WorkflowRunning && t == Timer{Kind: RetentionOver, ID: t.ID}
	}
	return 0, false
}

func (s Settings) backoff(attempts int) time.Duration {
	d := s.Backoff
	for range attempts - 1 {
		if d >= s.MaxBackoff/2 {
			return s.MaxBackoff
		}
		d *= 2
	}
	return min(d, s.MaxBackoff)
}

// fire applies a timer. Whatever the leader has measured, only one that is still armed has
// an effect.
func (s *Scheduler) fire(index uint64, t Timer) Result {
	if _, armed := s.duration(t); !armed {
		return Result{Status: NotFound}
	}
	switch t.Kind {
	case LeaseExpired:
		s.endAttempt(s.leases[t.ID], []byte("the lease expired"))
	case AttemptExpired:
		s.endAttempt(s.leases[t.ID], []byte("the attempt took too long"))
	case BackoffOver:
		s.makeReady(index, taskRef{t.ID, t.Task})
	case RetentionOver:
		s.remove(t.ID)
	default:
		panic(fmt.Sprintf("sched: unknown timer %d", t.Kind))
	}
	return Result{Status: OK}
}

func (s *Scheduler) arm(timers ...Timer) { s.newTimers = append(s.newTimers, timers...) }

// armed returns every armed timer.
func (s *Scheduler) armed() (timers []Timer) {
	for _, w := range s.sortedWorkflows() {
		if w.state != WorkflowRunning {
			timers = append(timers, Timer{Kind: RetentionOver, ID: w.id})
		}
		for i := range w.tasks {
			switch t := &w.tasks[i]; t.state {
			case TaskLeased:
				timers = append(timers, Timer{Kind: LeaseExpired, ID: t.token, Version: t.renewals}, Timer{Kind: AttemptExpired, ID: t.token})
			case TaskBackoff:
				timers = append(timers, Timer{Kind: BackoffOver, ID: w.id, Task: i, Version: uint64(t.attempts)})
			case TaskBlocked, TaskReady, TaskSucceeded, TaskFailed, TaskCancelled:
			}
		}
	}
	return timers
}

// retryInterval is after what time a timer that is still armed fires again. The proposal
// may have been refused, for example during a leadership transfer.
const retryInterval = time.Second

// Timers measures the armed timers of a scheduler on the clock of the leader. A new leader
// starts all of them again, so a timer can fire late, but never early.
type Timers struct {
	scheduler *Scheduler
	leading   bool
	waiting   timerHeap
}

// NewTimers returns the timers of a scheduler.
func NewTimers(s *Scheduler) *Timers { return &Timers{scheduler: s} }

// Due returns the timers whose time has passed. The leader has to propose them. Due must be
// called after each turn, by followers too.
func (t *Timers) Due(now time.Duration, leading bool) (due []Timer) {
	begun := t.scheduler.newTimers
	t.scheduler.newTimers = nil
	switch {
	case !leading:
		t.leading, t.waiting = false, nil
		return nil
	case !t.leading:
		t.leading = true
		begun = t.scheduler.armed()
	}
	for _, timer := range begun {
		if d, armed := t.scheduler.duration(timer); armed {
			heap.Push(&t.waiting, waitingTimer{timer, now + d})
		}
	}
	for len(t.waiting) > 0 && t.waiting[0].deadline <= now {
		w := heap.Pop(&t.waiting).(waitingTimer) //nolint:errcheck // the heap holds nothing else
		if _, armed := t.scheduler.duration(w.Timer); armed {
			due = append(due, w.Timer)
			heap.Push(&t.waiting, waitingTimer{w.Timer, now + retryInterval})
		}
	}
	return due
}

type waitingTimer struct {
	Timer
	deadline time.Duration
}

type timerHeap []waitingTimer

func (h timerHeap) Len() int           { return len(h) }
func (h timerHeap) Less(i, j int) bool { return h[i].deadline < h[j].deadline }
func (h timerHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *timerHeap) Push(x any)        { *h = append(*h, x.(waitingTimer)) } //nolint:errcheck // only from Due
func (h *timerHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}
