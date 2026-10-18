// Package replica executes the effects that Raft asks for. It is the only code that
// decides in which order a member writes, sends and applies, so production and
// simulation share it.
package replica

import (
	"errors"
	"fmt"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

// ErrUnknown means that the member cannot tell whether the command or change will be
// committed.
var ErrUnknown = errors.New("outcome unknown")

// Transport sends messages without waiting. It may lose, delay, duplicate and
// reorder them.
type Transport interface {
	Send(raft.Message)
}

// StateMachine is the replicated service. Apply must depend on nothing but the
// commands applied before.
type StateMachine interface {
	Apply(index uint64, command []byte) (result []byte)
	// Snapshot returns the encoded state. Equal states have equal encodings.
	Snapshot() []byte
	Restore(state []byte)
}

// Options say when the log is compacted. They affect cost, never correctness.
type Options struct {
	// CompactBytes is the size of the applied entries after which a snapshot is taken.
	CompactBytes int
	// KeepEntries is the number of entries kept before the end of a snapshot, for
	// followers that are only a little behind.
	KeepEntries uint64
}

// Replica is one member. Its methods must be called from one goroutine: Receive and
// Propose or Read for every input that is waiting, then EndTurn.
type Replica struct {
	Options
	raft      *raft.Raft
	store     *store.Store
	transport Transport
	machine   StateMachine
	waiting   []proposal // in log order, all of the same term
	reads     []openRead // oldest first, all of the same term

	appliedBytes int           // since the last snapshot was begun
	saving       raft.Snapshot // the one that the store is saving
	savingBase   uint64
}

type proposal struct {
	index, term uint64
	done        func(result []byte, err error)
}

type openRead struct {
	id   raft.ReadID
	term uint64
	done func(error)
}

// entryOverhead makes entries without data count too.
const entryOverhead = 32

// New returns a replica. The raft member and the state machine must have been created
// from the state that was recovered with s.
func New(o Options, r *raft.Raft, s *store.Store, t Transport, m StateMachine) *Replica {
	return &Replica{Options: o, raft: r, store: s, transport: t, machine: m}
}

// Receive processes a message from another member.
func (r *Replica) Receive(now time.Duration, m raft.Message) { r.raft.Step(now, m) }

// Propose asks for a command to be applied. It calls done exactly once, now or in a
// later turn, unless the process stops first.
func (r *Replica) Propose(command []byte, done func(result []byte, err error)) {
	r.failDeposed()
	index, term, err := r.raft.Propose(command)
	r.wait(index, term, err, done)
}

// Change asks for a change of the members. It calls done like Propose, with nil once the
// change is committed.
func (r *Replica) Change(c raft.Change, done func(error)) {
	r.failDeposed()
	index, term, err := r.raft.ProposeChange(c)
	r.wait(index, term, err, func(_ []byte, err error) { done(err) })
}

// TransferLeadership makes another member the leader, if one is ready for it. It returns
// before that has happened.
func (r *Replica) TransferLeadership() error { return r.raft.TransferLeadership() }

// wait calls done when the entry of a proposal has been applied, or with the error now.
func (r *Replica) wait(index, term uint64, err error, done func([]byte, error)) {
	if err != nil {
		done(nil, err)
		return
	}
	r.waiting = append(r.waiting, proposal{index, term, done})
}

// Read calls done exactly once, now or in a later turn, unless the process stops first.
// If the error is nil, the state machine then contains every command that was
// acknowledged before the call to Read. raft.ErrNotLeader means that it may not.
func (r *Replica) Read(done func(error)) {
	r.failDeposed()
	id, err := r.raft.Read()
	if err != nil {
		done(err)
		return
	}
	r.reads = append(r.reads, openRead{id, r.raft.Status().CurrentTerm, done})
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
	return r.compact()
}

// compact does one bounded piece of the work on a snapshot, so that a turn stays short.
func (r *Replica) compact() error {
	switch {
	case r.store.Saving():
		if err := r.store.ContinueSave(); err != nil {
			return err
		}
		if !r.store.Saving() {
			r.raft.Compact(r.saving, r.savingBase)
		}
	case r.appliedBytes >= r.CompactBytes:
		r.appliedBytes = 0
		r.saving, r.savingBase = r.raft.NextSnapshot(r.KeepEntries)
		r.saving.State = r.machine.Snapshot()
		return r.store.BeginSave(r.saving, r.savingBase)
	}
	return nil
}

// handle runs one pass in the order of docs/design.md, section 3.1.
func (r *Replica) handle(out raft.Output) error {
	for _, m := range out.Appends {
		r.transport.Send(m)
	}
	if out.MustPersist {
		if out.Snapshot != nil {
			if err := r.store.Install(out.HardState, *out.Snapshot); err != nil {
				return err
			}
		}
		// Install has already stored the hard state.
		if out.Snapshot == nil || len(out.Entries) > 0 {
			if err := r.store.Append(out.HardState, out.Entries); err != nil {
				return err
			}
		}
		r.raft.Persisted()
	}
	for _, m := range out.Messages {
		r.transport.Send(m)
	}
	if out.Snapshot != nil {
		r.machine.Restore(out.Snapshot.State)
		r.appliedBytes = 0
	}
	for _, e := range out.Committed {
		r.apply(e)
	}
	for _, id := range out.Reads {
		next := r.reads[0]
		if next.id != id {
			panic(fmt.Sprintf("read %d confirmed before read %d", id, next.id))
		}
		r.reads = r.reads[1:]
		next.done(nil)
	}
	return nil
}

func (r *Replica) apply(e raft.Entry) {
	r.appliedBytes += len(e.Data) + entryOverhead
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

// Leading reports whether this member is the leader, as far as it knows.
func (r *Replica) Leading() bool { return r.raft.Status().Role == raft.Leader }

// failDeposed answers the reads and proposals of a term that this member no longer
// leads.
func (r *Replica) failDeposed() {
	s := r.raft.Status()
	leads := func(term uint64) bool { return s.Role == raft.Leader && s.CurrentTerm == term }
	// They are forgotten first, because done may propose or read again.
	if reads := r.reads; len(reads) > 0 && !leads(reads[0].term) {
		r.reads = nil
		for _, read := range reads {
			read.done(raft.ErrNotLeader)
		}
	}
	if waiting := r.waiting; len(waiting) > 0 && !leads(waiting[0].term) {
		r.waiting = nil
		for _, p := range waiting {
			p.done(nil, ErrUnknown)
		}
	}
}
