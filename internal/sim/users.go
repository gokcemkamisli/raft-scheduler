package sim

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/service"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

const (
	submitters = 4
	workers    = 5
	pollTime   = 700 * time.Millisecond
	maxResult  = 11 // bytes. Some tasks allow only 10.
)

var taskTypes = []string{"a", "b"}

// The waits are short, so that each ends several times in a run.
func (p Plan) schedulerSettings() sched.Settings {
	return sched.Settings{
		Version: p.Version, TotalBytes: p.TotalBytes, PayloadBytes: 100, ResultBytes: 100, Tasks: 5, Dependencies: 3,
		LeaseDuration: 1500 * time.Millisecond, AttemptDuration: 3 * time.Second,
		Backoff: 100 * time.Millisecond, MaxBackoff: 300 * time.Millisecond, Retention: 2 * time.Second,
	}
}

// There is no place for the sessions that clients leave behind until those have expired.
func sessionSettings() session.Settings {
	return session.Settings{Clients: 2 * submitters, Workers: 2 * workers, Timeout: 3 * time.Second}
}

func (w *world) startUsers() {
	for id := range submitters + workers {
		c := &client{w: w, id: id, owner: session.Client}
		if id < submitters {
			c.next = (&submitter{client: c}).next
		} else {
			c.owner = session.Worker
			c.next = (&worker{client: c}).next
		}
		w.after(clientInterval, c.run)
	}
}

type submitter struct {
	*client
	workflow uint64 // 0 if there is none that it knows of
	rests    time.Duration
}

func (s *submitter) next(r *rand.Rand) *request {
	switch {
	case s.w.now < s.rests:
		return nil
	case s.session == 0:
		return s.open()
	case r.IntN(40) == 0:
		return s.close()
	case s.workflow == 0:
		q := s.do(randomSubmission(r), func(r sched.Result) {
			if r.Status == sched.OK {
				s.workflow = r.Workflow
			}
		})
		q.mayGiveUp = true
		return q
	case r.IntN(30) == 0:
		q := s.do(sched.CancelWorkflow(s.workflow), func(sched.Result) {})
		q.mayGiveUp = true
		return q
	}
	id, rests, asked := s.workflow, r.IntN(10) == 0, s.w.now
	return &request{mayGiveUp: true, send: func(n *node, answered func(error)) {
		n.service.Workflow(id, func(w sched.Workflow, ok bool, err error) {
			if err == nil {
				op := &Operation{Workflow: id, Call: asked, Return: s.w.now}
				if ok {
					op.Found = &w
				}
				s.w.history = append(s.w.history, op)
			}
			if err == nil && s.workflow == id && (!ok || w.State != sched.WorkflowRunning) {
				s.workflow = 0
				if rests && s.w.now < s.w.plan.FaultsEnd {
					s.rests = s.w.now + 4*time.Second
				}
			}
			answered(err)
		})
	}}
}

// randomSubmission often uses a key that others use too, mostly for the same tasks.
func randomSubmission(r *rand.Rand) []byte {
	if r.IntN(3) > 0 {
		return sched.SubmitWorkflow("", randomTasks(r))
	}
	key := r.Uint64N(3)
	if r.IntN(4) > 0 {
		r = rand.New(rand.NewPCG(key, 0))
	}
	return sched.SubmitWorkflow(fmt.Sprint("key ", key), randomTasks(r))
}

func randomTasks(r *rand.Rand) (tasks []sched.TaskSpec) {
	for i := range 1 + r.IntN(4) {
		t := sched.TaskSpec{
			Type: taskTypes[r.IntN(len(taskTypes))], Payload: make([]byte, r.IntN(20)),
			MaxAttempts: 2 + r.IntN(4), MaxResultBytes: 10 + r.IntN(50),
		}
		for dependency := range i {
			if len(t.Dependencies) < 3 && r.IntN(2) == 0 {
				t.Dependencies = append(t.Dependencies, dependency)
			}
		}
		tasks = append(tasks, t)
	}
	return tasks
}

// worker is one slot. During the faults it often behaves worse than a real one: it disappears,
// forgets to renew, or goes on with a lease that it has lost.
type worker struct {
	*client
	token    uint64 // 0 if it has no lease
	finishes time.Duration
	renews   time.Duration
	stubborn bool // it goes on after it has lost the lease
}

func (k *worker) next(r *rand.Rand) *request {
	lease := k.w.plan.schedulerSettings().LeaseDuration
	switch {
	case k.session == 0:
		return k.open()
	case k.token == 0:
		return k.claim(r)
	case k.w.now >= k.finishes:
		token := k.token
		k.token = 0
		// Whether it was accepted or not, the task is no longer this worker's.
		q := k.do(sched.CompleteTask(token, r.IntN(8) > 0, make([]byte, r.IntN(maxResult+1))), func(sched.Result) {})
		q.mayGiveUp = true
		q.lost = func() { k.token = token } // It sends the completion again in a new session.
		return q
	case k.w.now >= k.renews:
		k.renews = k.w.now + lease/3
		return k.do(sched.RenewLease(k.token), func(r sched.Result) {
			if r.Status != sched.OK && !k.stubborn {
				k.token = 0
			}
		})
	}
	return nil
}

func (k *worker) claim(r *rand.Rand) *request {
	k.seq++
	id, seq := k.session, k.seq
	types := taskTypes[k.id%len(taskTypes):] // Always the same, as every type needs a worker.
	fate, works := r.IntN(10), between(r, 20*time.Millisecond, 400*time.Millisecond)
	settings := k.w.plan.schedulerSettings()
	op := k.w.command(id, seq, sched.ClaimTask(types))
	q := &request{lost: func() {}}
	q.send = func(n *node, answered func(error)) {
		n.service.Claim(context.Background(), k.w.clock(n), id, seq, types, func(l service.Lease, err error) {
			if err == nil {
				k.w.oracle.leased(id, seq, l)
				k.w.answer(op, sched.Result{Status: sched.OK, Workflow: l.Workflow, Task: l.Task, Token: l.Token})
			}
			if err == nil && k.current == q {
				k.token, k.renews, k.stubborn = l.Token, k.w.now+settings.LeaseDuration/3, false
				k.finishes = k.w.now + works
				if k.w.now < k.w.plan.FaultsEnd {
					k.misbehave(fate, settings)
				}
			}
			if err == service.ErrPollAgain {
				k.w.cover(PolledAgain)
			}
			answered(err)
		})
	}
	return q
}

func (k *worker) misbehave(fate int, s sched.Settings) {
	k.stubborn = true
	switch fate {
	case 0: // It disappears. Another worker takes its place.
		k.token, k.session = 0, 0
	case 1: // It sleeps longer than its lease.
		k.finishes = k.w.now + 2*s.LeaseDuration
		k.renews = k.finishes
	case 2: // It works, and renews, for longer than an attempt may take.
		k.finishes = k.w.now + s.AttemptDuration + s.LeaseDuration
	case 3: // It is late with its renewals.
		k.finishes = k.w.now + 2*s.LeaseDuration
		k.renews = k.w.now + s.LeaseDuration
	default:
		k.stubborn = false
	}
}
