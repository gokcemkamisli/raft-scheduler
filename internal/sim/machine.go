package sim

import (
	"bytes"
)

// machine shows the oracle what a member does with its state machine.
type machine struct {
	w *world
	n *node
}

// sampleInterval is how many entries lie between two comparisons of whole states.
const sampleInterval = 16

func (m machine) Apply(index uint64, request []byte) []byte {
	m.w.oracle.commits(m.n)
	answer := m.n.sessions.Apply(index, request)
	m.w.oracle.applied(m.n, index, request, answer)
	if index%sampleInterval == 0 {
		m.w.oracle.encoded(m.n, index, m.n.sessions.Snapshot())
	}
	return answer
}

func (m machine) Snapshot() []byte {
	state := m.n.sessions.Snapshot()
	m.w.oracle.encoded(m.n, m.n.raft.Status().LastApplied, state)
	return state
}

func (m machine) Restore(state []byte) {
	m.n.sessions.Restore(state)
	if !bytes.Equal(m.n.sessions.Snapshot(), state) {
		m.w.oracle.fail(checkSameState, "member %d does not have the state it has restored", m.n.id)
	}
	m.w.oracle.restored(m.n, state)
}
