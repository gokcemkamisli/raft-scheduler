// Package replica executes the effects that Raft asks for. It is the only code that
// decides in which order a member writes, sends and applies, so production and
// simulation share it.
package replica

import (
	"errors"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

var (
	// ErrNotLeader means that the command was not accepted by this member.
	ErrNotLeader = errors.New("not the leader")
	// ErrUnknown means that the member cannot tell whether the command will be
	// applied.
	ErrUnknown = errors.New("outcome unknown")
)

// Transport sends messages without waiting. It may lose, delay, duplicate and
// reorder them.
type Transport interface {
	Send(raft.Message)
}

// StateMachine is the replicated service. Apply must depend on nothing but the
// commands applied before.
type StateMachine interface {
	Apply(index uint64, command []byte) (result []byte)
}

// Replica is one member. Its methods must be called from one goroutine: Receive and
// Propose for every input that is waiting, then EndTurn.
type Replica struct {
	raft      *raft.Raft
	store     *store.Store
	transport Transport
	machine   StateMachine
	waiting   []proposal // in log order, all of the same term
}

type proposal struct {
	index, term uint64
	done        func(result []byte, err error)
}

// New returns a replica. The raft member must have been created from the state that
// was recovered with s.
func New(r *raft.Raft, s *store.Store, t Transport, m StateMachine) *Replica {
	return &Replica{raft: r, store: s, transport: t, machine: m}
}

// Receive processes a message from another member.
func (r *Replica) Receive(now time.Duration, m raft.Message) { r.raft.Step(now, m) }

// Propose asks for a command to be applied. It calls done exactly once, now or in a
// later turn, unless the process stops first.
func (r *Replica) Propose(command []byte, done func(result []byte, err error)) {
	r.failDeposed()
	index, term, ok := r.raft.Propose(command)
	if !ok {
		done(nil, ErrNotLeader)
		return
	}
	r.waiting = append(r.waiting, proposal{index, term, done})
}

// EndTurn tells Raft the time and handles all effects of the turn's inputs. After an
// error the process must stop.
func (r *Replica) EndTurn(now time.Duration) error {
	r.raft.Tick(now)
	// Handling an output can cause another one: once a candidate's vote or a leader's
	// entry is durable, it may have a quorum.
	for {
		out, ok := r.raft.Output()
		if !ok {
			break
		}
		if err := r.handle(out); err != nil {
			return err
		}
	}
	r.failDeposed()
	return nil
}

// handle runs one pass in the order of docs/design.md, section 3.1.
func (r *Replica) handle(out raft.Output) error {
	for _, m := range out.Appends {
		r.transport.Send(m)
	}
	if out.MustPersist {
		if err := r.store.Append(out.HardState, out.Entries); err != nil {
			return err
		}
		r.raft.Persisted()
	}
	for _, m := range out.Messages {
		r.transport.Send(m)
	}
	for _, e := range out.Committed {
		r.apply(e)
	}
	return nil
}

func (r *Replica) apply(e raft.Entry) {
	var result []byte
	if e.Kind == raft.EntryCommand {
		result = r.machine.Apply(e.Index, e.Data)
	}
	if len(r.waiting) == 0 || r.waiting[0].index != e.Index {
		return
	}
	p := r.waiting[0]
	r.waiting = r.waiting[1:]
	if p.term == e.Term {
		p.done(result, nil)
	} else {
		p.done(nil, ErrUnknown)
	}
}

// failDeposed answers the proposals of a term that this member no longer leads.
func (r *Replica) failDeposed() {
	s := r.raft.Status()
	if len(r.waiting) == 0 || s.Role == raft.Leader && s.CurrentTerm == r.waiting[0].term {
		return
	}
	for _, p := range r.waiting {
		p.done(nil, ErrUnknown)
	}
	r.waiting = nil
}
