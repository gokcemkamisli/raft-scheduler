// Package service proposes what clients and workers of a member ask for, lets claims wait for
// a task, and measures the timers. Its methods must be called in the turns of the replica.
package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
	"github.com/gokcemkamisli/raft-scheduler/internal/timer"
)

// Requests can also fail with raft.ErrNotLeader, which means that nothing was done, and with
// replica.ErrUnknown.
var (
	// ErrSessionExpired says nothing about earlier copies of the request.
	ErrSessionExpired  = errors.New("the session has expired")
	ErrSuperseded      = errors.New("the session has run a later command")
	ErrTooManySessions = errors.New("too many sessions")
	// ErrPollAgain means that the claim must be repeated under the same number, because a copy
	// of it may still get a lease.
	ErrPollAgain = errors.New("no task is ready, poll again")
	ErrInvalid   = errors.New("invalid request")
)

// maxCommandBytes must fit into a message to the followers. Nothing would ever be committed after
// an entry that they cannot receive.
const maxCommandBytes = 1 << 20

type Lease struct {
	Workflow uint64
	Task     int
	Token    uint64
	Duration time.Duration
	// Spec is empty if the workflow has been removed since. The lease has ended long before.
	Spec sched.TaskSpec
	// Inputs holds the results of the dependencies, in their order.
	Inputs [][]byte
}

type Service struct {
	replica   *replica.Replica
	sessions  *session.Sessions
	scheduler *sched.Scheduler
	pollTime  time.Duration

	timers   *timer.Table[sched.Timer]   // of tasks and workflows
	timeouts *timer.Table[session.Timer] // of idle sessions
	polls    []poll
	claiming map[string]int // proposed claims without an answer, by task type
}

type poll struct {
	context      context.Context
	session, seq uint64
	types        []string
	deadline     time.Duration
	done         func(Lease, error)
}

// New needs a replica that applies its commands to sessions, which must be around the
// scheduler.
func New(r *replica.Replica, sessions *session.Sessions, scheduler *sched.Scheduler, pollTime time.Duration) *Service {
	return &Service{
		replica: r, sessions: sessions, scheduler: scheduler, pollTime: pollTime,
		timers: timer.NewTable(scheduler), timeouts: timer.NewTable(sessions), claiming: map[string]int{},
	}
}

// Every method below calls done exactly once, now or later, unless the process stops first.

func (s *Service) OpenSession(o session.Owner, done func(id uint64, err error)) {
	s.request(session.Open(o), func(a session.Answer, err error) { done(a.Session, err) })
}

func (s *Service) CloseSession(id uint64, done func(error)) {
	s.request(session.Close(id), func(_ session.Answer, err error) { done(err) })
}

// Do runs any command but a claim.
func (s *Service) Do(id, seq uint64, command []byte, done func(sched.Result, error)) {
	s.request(session.Command(id, seq, command), func(a session.Answer, err error) {
		if err != nil {
			done(sched.Result{}, err)
			return
		}
		done(decode(a.Result), nil)
	})
}

// Claim gives no lease to a caller that has gone.
func (s *Service) Claim(ctx context.Context, now time.Duration, id, seq uint64, types []string, done func(Lease, error)) {
	if sched.ValidateTypes(types) != nil {
		done(Lease{}, ErrInvalid) // It would wait forever.
		return
	}
	s.polls = append(s.polls, poll{ctx, id, seq, types, now + s.pollTime, done})
}

// Workflow includes every command that was answered before the call.
func (s *Service) Workflow(id uint64, done func(sched.Workflow, bool, error)) {
	s.replica.Read(func(err error) {
		if err != nil {
			done(sched.Workflow{}, false, err)
			return
		}
		w, ok := s.scheduler.Workflow(id)
		done(w, ok, nil)
	})
}

func (s *Service) Upgrade(version int, done func(error)) {
	s.request(session.Unnumbered(sched.UpgradeTo(version)), func(_ session.Answer, err error) { done(err) })
}

// List includes every command that was answered before the call. See sched.Scheduler.
func (s *Service) List(state sched.WorkflowState, below uint64, done func([]sched.Summary, error)) {
	s.replica.Read(func(err error) {
		if err != nil {
			done(nil, err)
			return
		}
		done(s.scheduler.List(state, below), nil)
	})
}

func (s *Service) EndTurn(now time.Duration) error {
	// First, because now is too early for the timers that this turn arms after a slow sync.
	s.proposeTimers(now)
	if err := s.replica.EndTurn(now); err != nil {
		return err
	}
	if s.proposeClaims(now) {
		return s.replica.EndTurn(now)
	}
	return nil
}

func (s *Service) proposeTimers(now time.Duration) {
	leading := s.replica.Leading()
	for _, t := range s.timers.Due(now, leading) {
		s.replica.Propose(session.Unnumbered(sched.TimerFired(t)), func([]byte, error) {})
	}
	for _, t := range s.timeouts.Due(now, leading) {
		s.replica.Propose(session.Expire(t), func([]byte, error) {})
	}
}

func (s *Service) proposeClaims(now time.Duration) (proposed bool) {
	leading := s.replica.Leading()
	polls := s.polls
	s.polls = nil
	for _, p := range polls {
		switch {
		case !leading:
			p.done(Lease{}, raft.ErrNotLeader)
		case p.context.Err() != nil:
			p.done(Lease{}, ErrPollAgain)
		// A settled claim needs no task. Whether a session has ended is for the log to decide:
		// this member may not know yet that it was opened.
		case s.sessions.Settled(p.session, p.seq) || s.canClaim(p.types):
			s.claim(p)
			proposed = true
		case now >= p.deadline:
			p.done(Lease{}, ErrPollAgain)
		default:
			s.polls = append(s.polls, p)
		}
	}
	return proposed
}

// canClaim counts the claims on their way, or each new task would wake all that wait.
func (s *Service) canClaim(types []string) bool {
	for _, name := range types {
		if s.scheduler.Ready(name) > s.claiming[name] {
			return true
		}
	}
	return false
}

func (s *Service) claim(p poll) {
	for _, name := range p.types {
		s.claiming[name]++
	}
	s.request(session.Command(p.session, p.seq, sched.ClaimTask(p.types)), func(a session.Answer, err error) {
		for _, name := range p.types {
			if s.claiming[name]--; s.claiming[name] == 0 {
				delete(s.claiming, name)
			}
		}
		if err != nil {
			p.done(Lease{}, err)
		} else if len(a.Result) == 0 {
			p.done(Lease{}, ErrPollAgain)
		} else if r := decode(a.Result); r.Token == 0 {
			p.done(Lease{}, ErrInvalid) // Also if another command has succeeded under this number.
		} else {
			p.done(s.lease(r), nil)
		}
	})
}

// lease adds the content of the task, which the stored result of a claim is too small for.
func (s *Service) lease(r sched.Result) Lease {
	l := Lease{Workflow: r.Workflow, Task: r.Task, Token: r.Token, Duration: s.scheduler.LeaseDuration()}
	if w, ok := s.scheduler.Workflow(r.Workflow); ok {
		l.Spec = w.Tasks[r.Task].TaskSpec
		for _, dependency := range l.Spec.Dependencies {
			l.Inputs = append(l.Inputs, w.Tasks[dependency].Result)
		}
	}
	return l
}

func (s *Service) request(data []byte, done func(session.Answer, error)) {
	if len(data) > maxCommandBytes {
		done(session.Answer{}, ErrInvalid)
		return
	}
	s.replica.Propose(data, func(result []byte, err error) {
		if err != nil {
			done(session.Answer{}, err)
			return
		}
		a := session.DecodeAnswer(result)
		done(a, statusError(a.Status))
	})
}

func statusError(s session.Status) error {
	switch s {
	case session.Done:
		return nil
	case session.Expired:
		return ErrSessionExpired
	case session.Superseded:
		return ErrSuperseded
	case session.Full:
		return ErrTooManySessions
	case session.Malformed:
		return ErrInvalid
	default:
		panic(fmt.Sprintf("service: unknown session status %d", s))
	}
}

func decode(result []byte) sched.Result {
	r, err := sched.DecodeResult(result)
	if err != nil {
		panic(fmt.Sprintf("service: result of a command: %v", err))
	}
	return r
}
