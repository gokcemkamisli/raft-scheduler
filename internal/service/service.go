// Package service is what clients and workers of a member talk to. It proposes their
// commands, lets claims wait for a task, and measures the timers while the member leads.
//
// The server and the simulator share it. Its methods must be called in the turns of the
// replica, from the same goroutine.
package service

import (
	"errors"
	"fmt"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
	"github.com/gokcemkamisli/raft-scheduler/internal/timer"
)

// Besides these, a request can fail with raft.ErrNotLeader, which means that it has done
// nothing, and with replica.ErrUnknown.
var (
	// ErrSessionExpired means that the session has ended. It says nothing about earlier
	// copies of the request.
	ErrSessionExpired = errors.New("the session has expired")
	// ErrSuperseded means that the session has run a later command.
	ErrSuperseded = errors.New("the session has run a later command")
	// ErrTooManySessions means that there is no place for another session now.
	ErrTooManySessions = errors.New("too many sessions")
	// ErrPollAgain means that a claim has found nothing yet. It must be repeated under the
	// same number, because a copy of it may still get a lease.
	ErrPollAgain = errors.New("no task is ready, poll again")
	// ErrInvalid means that a claim or the number of a command breaks the rules.
	ErrInvalid = errors.New("invalid request")
)

// maxCommandBytes bounds an entry of the log.
const maxCommandBytes = 1 << 20

// Lease is a task that a worker has claimed.
type Lease struct {
	Workflow uint64
	Task     int
	Token    uint64
	// Spec is empty if the workflow has been removed since. The lease has ended long before.
	Spec sched.TaskSpec
	// Inputs holds the results of the dependencies, in their order.
	Inputs [][]byte
}

// Service serves one member.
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

// poll is a claim that waits for a task.
type poll struct {
	session, seq uint64
	types        []string
	deadline     time.Duration
	done         func(Lease, error)
}

// New returns the service of a member. The replica must apply its commands to sessions,
// which must be around the scheduler. A claim waits for a task for up to pollTime.
func New(r *replica.Replica, sessions *session.Sessions, scheduler *sched.Scheduler, pollTime time.Duration) *Service {
	return &Service{
		replica: r, sessions: sessions, scheduler: scheduler, pollTime: pollTime,
		timers: timer.NewTable(scheduler), timeouts: timer.NewTable(sessions), claiming: map[string]int{},
	}
}

// Every method below calls done exactly once, now or in a later turn, unless the process
// stops first.

// OpenSession opens a session and passes its ID on.
func (s *Service) OpenSession(o session.Owner, done func(id uint64, err error)) {
	s.request(session.Open(o), func(a session.Answer, err error) { done(a.Session, err) })
}

// CloseSession ends a session.
func (s *Service) CloseSession(id uint64, done func(error)) {
	s.request(session.Close(id), func(_ session.Answer, err error) { done(err) })
}

// Do runs a command of a session, other than a claim.
func (s *Service) Do(id, seq uint64, command []byte, done func(sched.Result, error)) {
	if len(command) > maxCommandBytes {
		done(sched.Result{}, ErrInvalid)
		return
	}
	s.request(session.Command(id, seq, command), func(a session.Answer, err error) {
		if err != nil {
			done(sched.Result{}, err)
			return
		}
		done(decode(a.Result), nil)
	})
}

// Claim leases a task of one of the types.
func (s *Service) Claim(now time.Duration, id, seq uint64, types []string, done func(Lease, error)) {
	if sched.ValidateTypes(types) != nil {
		done(Lease{}, ErrInvalid) // It would wait forever.
		return
	}
	s.polls = append(s.polls, poll{id, seq, types, now + s.pollTime, done})
}

// Workflow passes on a workflow, or false if there is none with this ID. It includes every
// command that was answered before the call.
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

// EndTurn ends the turn that began at now and proposes what has become possible or due.
func (s *Service) EndTurn(now time.Duration) error {
	// First, because now is too early for the timers that this turn arms after a slow sync.
	s.proposeTimers(now)
	if err := s.replica.EndTurn(now); err != nil {
		return err
	}
	if s.proposeClaims(now) {
		// Send the proposals now and not with the next input. What their commit makes possible
		// is for a later turn.
		return s.replica.EndTurn(now)
	}
	return nil
}

func (s *Service) proposeTimers(now time.Duration) {
	leading := s.replica.Leading()
	// A timer that is refused or lost is due again later.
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
		// A settled claim gets its answer from the session without a ready task. Whether a
		// session has ended is for the log to decide: this member may not know yet that it
		// was opened.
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

// canClaim reports whether there are more ready tasks of a type than claims on their way
// that may take one. Without this, each new task would wake all waiting claims.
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

// lease adds the content of a task, which the stored result of a claim is too small for. It
// cannot have changed since the claim.
func (s *Service) lease(r sched.Result) Lease {
	l := Lease{Workflow: r.Workflow, Task: r.Task, Token: r.Token}
	if w, ok := s.scheduler.Workflow(r.Workflow); ok {
		l.Spec = w.Tasks[r.Task].TaskSpec
		for _, dependency := range l.Spec.Dependencies {
			l.Inputs = append(l.Inputs, w.Tasks[dependency].Result)
		}
	}
	return l
}

func (s *Service) request(data []byte, done func(session.Answer, error)) {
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
