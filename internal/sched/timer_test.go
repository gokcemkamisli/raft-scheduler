package sched

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func TestTimersFireWhenTheirTimeHasPassed(t *testing.T) {
	l := newLog(t, small())
	timers := NewTimers(l.Scheduler)
	due := func(now time.Duration, want ...Timer) {
		t.Helper()
		if diff := cmp.Diff(want, timers.Due(now, true)); diff != "" {
			t.Fatalf("due at %v (-want +got):\n%s", now, diff)
		}
	}
	id := l.want(SubmitWorkflow([]TaskSpec{spec("a")}), OK).Workflow
	token := l.want(claim(), OK).Token
	lease := Timer{Kind: LeaseExpired, ID: token}
	due(0)
	l.want(RenewLease(token), OK)
	due(6 * time.Second)
	due(10 * time.Second) // The first lease would be over, but it was renewed at 6 s.
	due(16*time.Second - 1)
	lease.Version = 1
	due(16*time.Second, lease)
	due(16*time.Second + 1) // It has just been proposed.
	due(17*time.Second, lease)
	l.want(TimerFired(lease), OK)
	due(20 * time.Second) // Neither the lease again nor the attempt.
	due(21*time.Second, Timer{Kind: BackoffOver, ID: id, Version: 1})
}

func TestNewLeaderMeasuresFromTheStart(t *testing.T) {
	l := newLog(t, small())
	timers := NewTimers(l.Scheduler)
	l.want(SubmitWorkflow([]TaskSpec{spec("a")}), OK)
	lease := Timer{Kind: LeaseExpired, ID: l.want(claim(), OK).Token}
	for _, step := range []struct {
		now     time.Duration
		leading bool
		want    []Timer
	}{
		{0, true, nil},
		{9 * time.Second, false, nil}, // It loses its leadership and gets it back.
		{9 * time.Second, true, nil},
		{18 * time.Second, true, nil},
		{19 * time.Second, true, []Timer{lease}},
	} {
		if diff := cmp.Diff(step.want, timers.Due(step.now, step.leading)); diff != "" {
			t.Errorf("due at %v (-want +got):\n%s", step.now, diff)
		}
	}
}
