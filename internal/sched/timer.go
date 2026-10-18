package sched

import (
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

// Duration returns how long an armed timer takes, or false if it is not armed.
func (s *Scheduler) Duration(t Timer) (time.Duration, bool) {
	switch t.Kind {
	case LeaseExpired:
		ref, ok := s.leases[t.ID]
		return s.settings.LeaseDuration, ok && t == Timer{Kind: LeaseExpired, ID: t.ID, Version: s.task(ref).Renewals}
	case AttemptExpired:
		_, ok := s.leases[t.ID]
		return s.settings.AttemptDuration, ok && t == Timer{Kind: AttemptExpired, ID: t.ID}
	case BackoffOver:
		w := s.workflows[t.ID]
		if w == nil || t.Task < 0 || t.Task >= len(w.Tasks) || w.Tasks[t.Task].State != TaskBackoff || t.Version != uint64(w.Tasks[t.Task].Attempts) {
			return 0, false
		}
		return s.settings.backoff(w.Tasks[t.Task].Attempts), true
	case RetentionOver:
		w := s.workflows[t.ID]
		return s.settings.Retention, w != nil && w.State != WorkflowRunning && t == Timer{Kind: RetentionOver, ID: t.ID}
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
	if _, armed := s.Duration(t); !armed {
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

// TakeNew returns the timers that were armed since the last call. Some may no longer be.
func (s *Scheduler) TakeNew() []Timer {
	timers := s.newTimers
	s.newTimers = nil
	return timers
}

// Armed returns every armed timer.
func (s *Scheduler) Armed() (timers []Timer) {
	for _, w := range s.sortedWorkflows() {
		if w.State != WorkflowRunning {
			timers = append(timers, Timer{Kind: RetentionOver, ID: w.ID})
		}
		for i := range w.Tasks {
			switch t := &w.Tasks[i]; t.State {
			case TaskLeased:
				timers = append(timers, Timer{Kind: LeaseExpired, ID: t.Token, Version: t.Renewals}, Timer{Kind: AttemptExpired, ID: t.Token})
			case TaskBackoff:
				timers = append(timers, Timer{Kind: BackoffOver, ID: w.ID, Task: i, Version: uint64(t.Attempts)})
			case TaskBlocked, TaskReady, TaskSucceeded, TaskFailed, TaskCancelled:
			}
		}
	}
	return timers
}
