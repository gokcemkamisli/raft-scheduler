// Package replica decides in which order a member writes, sends and applies. Production and
// simulation share it.
package replica

import (
	"errors"
	"fmt"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

// ErrUnknown means that the proposal may still be committed or not.
var ErrUnknown = errors.New("outcome unknown")

// Transport may lose, delay, duplicate and reorder messages, but must not wait.
type Transport interface {
	Send(raft.Message)
}

// StateMachine must depend on nothing but the commands applied before.
type StateMachine interface {
	Apply(index uint64, command []byte) (result []byte)
	// Snapshot must return equal encodings for equal states.
	Snapshot() []byte
	Restore(state []byte)
}

type Options struct {
	// CompactBytes of applied entries lead to a new snapshot.
	CompactBytes int
	// KeepBytes of entries stay in the log before the end of a snapshot, for followers that are a
	// little behind.
	KeepBytes int
}

// Replica must be used from one goroutine: Receive, Propose or Read for each waiting input,
// then EndTurn.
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

// New needs a member and a state machine created from what s has recovered.
func New(o Options, r *raft.Raft, s *store.Store, t Transport, m StateMachine) *Replica {
	return &Replica{Options: o, raft: r, store: s, transport: t, machine: m}
}

func (r *Replica) Receive(now time.Duration, m raft.Message) { r.raft.Step(now, m) }

// Propose calls done exactly once, now or later, unless the process stops first.
func (r *Replica) Propose(command []byte, done func(result []byte, err error)) {
	r.failDeposed()
	index, term, err := r.raft.Propose(command)
	r.wait(index, term, err, done)
}

// Change calls done like Propose, with nil once the change is committed.
func (r *Replica) Change(c raft.Change, done func(error)) {
	r.failDeposed()
	index, term, err := r.raft.ProposeChange(c)
	r.wait(index, term, err, func(_ []byte, err error) { done(err) })
}

// TransferLeadership returns before another member leads.
func (r *Replica) TransferLeadership() error { return r.raft.TransferLeadership() }

func (r *Replica) wait(index, term uint64, err error, done func([]byte, error)) {
	if err != nil {
		done(nil, err)
		return
	}
	r.waiting = append(r.waiting, proposal{index, term, done})
}

// Read calls done exactly once, now or later, unless the process stops first. With a nil
// error, the state machine contains every command that was acknowledged before the call.
func (r *Replica) Read(done func(error)) {
	r.failDeposed()
	id, err := r.raft.Read()
	if err != nil {
		done(err)
		return
	}
	r.reads = append(r.reads, openRead{id, r.raft.Status().CurrentTerm, done})
}

// After an error of EndTurn the process must stop.
func (r *Replica) EndTurn(now time.Duration) error {
	r.raft.Tick(now)
	// A durable vote or entry can complete a quorum and cause another output.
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

// compact does one bounded piece of work, so that a turn stays short.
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
		r.saving, r.savingBase = r.raft.NextSnapshot(r.KeepBytes)
		r.saving.State = r.machine.Snapshot()
		return r.store.BeginSave(r.saving, r.savingBase)
	}
	return nil
}

// handle follows the order of docs/design.md, section 3.1.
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

func (r *Replica) Leading() bool { return r.raft.Status().Role == raft.Leader }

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
