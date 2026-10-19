package service

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

const pollTime = 10 * time.Second

type nowhere struct{}

func (nowhere) Send(raft.Message) {}

// member is the only member of its cluster that is alive. So it leads at once if there is no
// other, or never.
type member struct {
	*testing.T
	*Service
	now     time.Duration
	applied int // number of requests
}

func (m *member) Apply(index uint64, request []byte) []byte {
	m.applied++
	return m.sessions.Apply(index, request)
}
func (m *member) Snapshot() []byte     { return m.sessions.Snapshot() }
func (m *member) Restore(state []byte) { m.sessions.Restore(state) }

func newMember(t *testing.T, voters int) *member {
	t.Helper()
	m := &member{T: t, now: time.Minute}
	scheduler := sched.New(sched.DefaultSettings())
	sessions := session.New(session.DefaultSettings(), scheduler)
	snapshot := raft.Snapshot{LastIncludedIndex: 1, State: sessions.Snapshot()}
	for i := range voters {
		snapshot.Configuration.Members = append(snapshot.Configuration.Members, raft.Member{ID: raft.MemberID(i + 1)})
	}
	dir, options := store.Dir(t.TempDir()), store.Options{SegmentBytes: 1 << 20, ChunkBytes: 1 << 20}
	if err := store.Create(dir, options, snapshot); err != nil {
		t.Fatal(err)
	}
	log, _, err := store.Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	core := raft.New(raft.Options{
		ID: 1, Timing: raft.Timing{ElectionTimeout: time.Second, HeartbeatInterval: time.Second / 10},
		MaxAppendBytes: 1 << 20, ChunkBytes: 1 << 20, Rand: rand.New(rand.NewPCG(1, 1)),
	}, raft.State{Snapshot: snapshot}, 0)
	m.Service = New(replica.New(replica.Options{CompactBytes: 1 << 30}, core, log, nowhere{}, m), sessions, scheduler, pollTime)
	m.turn(0)
	return m
}

func (m *member) turn(later time.Duration) {
	m.Helper()
	m.now += later
	if err := m.EndTurn(m.now); err != nil {
		m.Fatal(err)
	}
}

// wait lets a time pass that begins with the next turn, as every measured wait does.
func (m *member) wait(d time.Duration) {
	m.Helper()
	m.turn(0)
	m.turn(d)
}

func (m *member) open(o session.Owner) (id uint64) {
	m.Helper()
	m.OpenSession(o, func(opened uint64, err error) {
		if err != nil {
			m.Fatal(err)
		}
		id = opened
	})
	m.turn(0)
	return id
}

func (m *member) do(id, seq uint64, command []byte) (r sched.Result) {
	m.Helper()
	m.Do(id, seq, command, func(got sched.Result, err error) {
		if err != nil {
			m.Fatal(err)
		}
		r = got
	})
	m.turn(0)
	return r
}

// answer is what a claim has got, if anything.
type answer struct {
	lease Lease
	err   error
	calls int
}

func (m *member) claim(id, seq uint64, types ...string) *answer {
	a := &answer{}
	m.Claim(m.now, id, seq, types, func(l Lease, err error) { a.lease, a.err = l, err; a.calls++ })
	m.turn(0)
	return a
}

func submission(tasks ...sched.TaskSpec) []byte {
	for i := range tasks {
		tasks[i].Type, tasks[i].MaxAttempts, tasks[i].MaxResultBytes = "a", 1, 10
	}
	return sched.SubmitWorkflow(tasks)
}

func TestClaimWaitsForATask(t *testing.T) {
	m := newMember(t, 1)
	client, worker := m.open(session.Client), m.open(session.Worker)
	a := m.claim(worker, 1, "a")
	before := m.applied
	m.turn(pollTime - 1)
	if a.calls != 0 || m.applied != before {
		t.Fatalf("a claim without a task was answered %d times and %d requests went through the log", a.calls, m.applied-before)
	}
	workflow := m.do(client, 1, submission(sched.TaskSpec{Payload: []byte("first")}, sched.TaskSpec{Payload: []byte("second"), Dependencies: []int{0}})).Workflow
	want := Lease{Workflow: workflow, Token: a.lease.Token, Spec: sched.TaskSpec{Type: "a", Payload: []byte("first"), MaxAttempts: 1, MaxResultBytes: 10}}
	if diff := cmp.Diff(want, a.lease, cmpopts.EquateEmpty()); diff != "" || a.err != nil || a.calls != 1 {
		t.Errorf("answered %d times, error %v, lease (-want +got):\n%s", a.calls, a.err, diff)
	}

	m.do(worker, 2, sched.CompleteTask(a.lease.Token, true, []byte("result")))
	next := m.claim(worker, 3, "a")
	if diff := cmp.Diff([][]byte{[]byte("result")}, next.lease.Inputs); diff != "" || next.lease.Task != 1 {
		t.Errorf("claimed task %d, inputs (-want +got):\n%s", next.lease.Task, diff)
	}
	if again := m.claim(worker, 3, "a"); !cmp.Equal(again.lease, next.lease) {
		t.Errorf("the repeated claim got %+v, want the same lease %+v", again.lease, next.lease)
	}
}

func TestClaimIsAnsweredAfterAWhile(t *testing.T) {
	m := newMember(t, 1)
	worker := m.open(session.Worker)
	a := m.claim(worker, 1, "a")
	m.turn(pollTime)
	if !errors.Is(a.err, ErrPollAgain) {
		t.Errorf("error = %v, want ErrPollAgain", a.err)
	}
	if a := m.claim(99, 1, "a"); !errors.Is(a.err, ErrSessionExpired) {
		t.Errorf("error in an unknown session = %v at once, want ErrSessionExpired", a.err)
	}
}

func TestOnlyTheLeaderLetsClaimsWait(t *testing.T) {
	m := newMember(t, 2)
	if a := m.claim(1, 1, "a"); !errors.Is(a.err, raft.ErrNotLeader) {
		t.Errorf("error = %v at once, want ErrNotLeader", a.err)
	}
}

func TestOneTaskWakesOneClaim(t *testing.T) {
	m := newMember(t, 1)
	client := m.open(session.Client)
	var claims []*answer
	for range 20 {
		claims = append(claims, m.claim(m.open(session.Worker), 1, "b", "a"))
	}
	before := m.applied
	m.do(client, 1, submission(sched.TaskSpec{}, sched.TaskSpec{}))
	answered := 0
	for _, a := range claims {
		answered += a.calls
	}
	if through := m.applied - before; answered != 2 || through != 3 {
		t.Errorf("%d claims were answered and %d requests went through the log, want 2 and 3", answered, through)
	}
	if len(m.claiming) != 0 {
		t.Errorf("claims on their way = %v, want none", m.claiming)
	}
}

func TestInvalidRequestsAreRefused(t *testing.T) {
	m := newMember(t, 1)
	id := m.open(session.Client)
	m.Do(id, 0, submission(), func(_ sched.Result, err error) {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("error of command 0 = %v, want ErrInvalid", err)
		}
	})
	m.turn(0)
	if a := m.claim(id, 1); !errors.Is(a.err, ErrInvalid) {
		t.Errorf("error of a claim for no type = %v, want ErrInvalid", a.err)
	}
	for seq, command := range [][]byte{sched.CancelWorkflow(99), submission(sched.TaskSpec{})} {
		m.do(id, uint64(seq+1), command)
		if a := m.claim(id, uint64(seq+1), "a"); !errors.Is(a.err, ErrInvalid) {
			t.Errorf("error of a claim with the number of another command = %v, want ErrInvalid", a.err)
		}
	}
}

func TestLargeCommandIsNotProposed(t *testing.T) {
	m := newMember(t, 1)
	id := m.open(session.Client)
	for size, want := range map[int]error{maxCommandBytes: nil, maxCommandBytes + 1: ErrInvalid} {
		before := m.applied
		m.Do(id, uint64(size), make([]byte, size), func(_ sched.Result, err error) {
			if !errors.Is(err, want) {
				t.Errorf("error of a command of %d bytes = %v, want %v", size, err, want)
			}
		})
		m.turn(0)
		if got := m.applied - before; got == 1 != (want == nil) {
			t.Errorf("a command of %d bytes made %d requests", size, got)
		}
	}
}

func TestLateCommandIsSuperseded(t *testing.T) {
	m := newMember(t, 1)
	id := m.open(session.Client)
	m.do(id, 2, submission(sched.TaskSpec{}))
	m.Do(id, 1, submission(sched.TaskSpec{}), func(_ sched.Result, err error) {
		if !errors.Is(err, ErrSuperseded) {
			t.Errorf("error = %v, want ErrSuperseded", err)
		}
	})
	m.turn(0)
}

func TestSecondClaimForOneTaskPollsAgain(t *testing.T) {
	m := newMember(t, 1)
	m.do(m.open(session.Client), 1, submission(sched.TaskSpec{}))
	workers := []uint64{m.open(session.Worker), m.open(session.Worker)}
	var errs []error
	for _, id := range workers { // Both are proposed, as if by two leaders.
		m.Service.claim(poll{session: id, seq: 1, types: []string{"a"}, done: func(_ Lease, err error) { errs = append(errs, err) }})
	}
	m.turn(0)
	if len(errs) != 2 || errs[0] != nil || !errors.Is(errs[1], ErrPollAgain) {
		t.Errorf("errors = %v, want none and ErrPollAgain", errs)
	}
}

func TestOldestClaimGetsTheTask(t *testing.T) {
	m := newMember(t, 1)
	client := m.open(session.Client)
	var claims []*answer
	for range 4 {
		claims = append(claims, m.claim(m.open(session.Worker), 1, "a"))
	}
	for i := range claims {
		m.do(client, uint64(i+1), submission(sched.TaskSpec{}))
		for j, a := range claims {
			if (a.calls == 1) != (j <= i) {
				t.Errorf("after %d tasks claim %d was answered %d times", i+1, j, a.calls)
			}
		}
	}
}

func TestExpiredLeaseGoesToAnotherWorker(t *testing.T) {
	m := newMember(t, 1)
	client, first, second := m.open(session.Client), m.open(session.Worker), m.open(session.Worker)
	specs := []sched.TaskSpec{{Type: "a", MaxAttempts: 2}}
	workflow := m.do(client, 1, sched.SubmitWorkflow(specs)).Workflow
	old := m.claim(first, 1, "a").lease
	settings := sched.DefaultSettings()
	m.wait(settings.LeaseDuration)
	m.wait(settings.Backoff)
	current := m.claim(second, 1, "a").lease
	if current.Workflow != workflow || current.Token <= old.Token {
		t.Fatalf("lease = %+v, want one of workflow %d after token %d", current, workflow, old.Token)
	}
	if r := m.do(first, 2, sched.CompleteTask(old.Token, true, nil)); r.Status != sched.StaleLease {
		t.Errorf("status of the late completion = %d, want StaleLease", r.Status)
	}
	m.do(second, 2, sched.CompleteTask(current.Token, true, nil))
	m.Workflow(workflow, func(w sched.Workflow, ok bool, err error) {
		if err != nil || !ok || w.State != sched.WorkflowSucceeded {
			t.Errorf("workflow = %+v, %t, %v; want it to have succeeded", w, ok, err)
		}
	})
	m.turn(0)
}

func TestTimerIsNotEarlyAfterALongTurn(t *testing.T) {
	m := newMember(t, 1)
	client, worker := m.open(session.Client), m.open(session.Worker)
	workflow := m.do(client, 1, submission(sched.TaskSpec{})).Workflow
	m.do(worker, 2, sched.RenewLease(m.claim(worker, 1, "a").lease.Token))
	const syncing = time.Second // The turn of the renewal may have ended as late as this.
	lease := sched.DefaultSettings().LeaseDuration
	for _, step := range []struct {
		later time.Duration
		want  sched.TaskState
	}{{syncing, sched.TaskLeased}, {lease - 1, sched.TaskLeased}, {1, sched.TaskFailed}} {
		m.turn(step.later)
		if w, _ := m.scheduler.Workflow(workflow); w.Tasks[0].State != step.want {
			t.Fatalf("after another %v the task is in state %d, want %d", step.later, w.Tasks[0].State, step.want)
		}
	}
}

func TestIdleSessionExpires(t *testing.T) {
	m := newMember(t, 1)
	id := m.open(session.Client)
	m.wait(session.DefaultSettings().Timeout)
	m.CloseSession(id, func(err error) {
		if !errors.Is(err, ErrSessionExpired) {
			t.Errorf("error = %v, want ErrSessionExpired", err)
		}
	})
	m.turn(0)
}
