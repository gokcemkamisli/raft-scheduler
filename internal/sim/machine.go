package sim

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

// machine is the state machine of a member: sessions around a register.
type machine struct {
	w *world
	n *node
}

func (m machine) Apply(index uint64, request []byte) []byte {
	m.w.oracle.commits(m.n)
	m.n.ran = false
	answer := m.n.sessions.Apply(index, request)
	switch a := session.DecodeAnswer(answer); {
	case a.Status == session.Superseded:
		m.w.cover(LateCopyRefused)
	case a.Status == session.Done && len(a.Result) > 0 && !m.n.ran: // Only commands have results.
		m.w.cover(RetryAnswered)
	}
	return answer
}

func (m machine) Snapshot() []byte {
	state := m.n.sessions.Snapshot()
	m.w.oracle.encoded(m.n, state)
	return state
}

func (m machine) Restore(state []byte) {
	m.n.sessions.Restore(state)
	if !bytes.Equal(m.n.sessions.Snapshot(), state) {
		m.w.oracle.fail(checkSameState, "member %d does not have the state it has restored", m.n.id)
	}
}

// register is a service whose state is a digest of all commands.
type register struct {
	Digest uint64
	Index  uint64 // of the last command
	// Padding makes a snapshot longer than a small chunk.
	Padding []byte
}

type service struct {
	w *world
	n *node
}

func (s service) Apply(index uint64, command []byte) []byte {
	r := s.n.register
	r.Digest, r.Index = hash(r.Digest, command), index
	s.n.ran = true
	result := fmt.Appendf(nil, "%x", r.Digest)
	s.w.oracle.applied(s.n, index, string(command), r.Digest, result)
	return result
}

func (s service) Snapshot() []byte {
	r := *s.n.register
	r.Padding = make([]byte, 3000)
	state, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	return state
}

func (s service) Restore(state []byte) {
	r := s.n.register
	*r = register{}
	if err := json.Unmarshal(state, r); err != nil {
		s.w.oracle.fail(checkSameState, "member %d restores an unreadable state: %v", s.n.id, err)
		return
	}
	if r.Index > 0 {
		s.w.oracle.restored(s.n, r.Index, r.Digest)
	}
}
