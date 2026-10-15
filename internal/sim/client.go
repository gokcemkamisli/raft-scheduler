package sim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

const (
	clients = 4
	// clientPatience is how long a client waits before it tries the next member.
	clientPatience = 300 * time.Millisecond
)

// client has one request outstanding, as design section 7.4 demands. It repeats the
// request until it has an answer, but sometimes gives up on a command.
type client struct {
	id       int
	session  uint64 // 0 if it has none
	seq      uint64
	commands int
	request  *request // nil if none is outstanding
	target   int
	patience time.Duration // when to try the next member
	turns    uint64
	sent     uint64
}

type request struct {
	data    []byte
	command string // empty if the request opens or closes a session
	closes  bool
}

func (w *world) runClient(c *client) {
	w.after(clientInterval, func() { w.runClient(c) })
	c.turns++
	r := random(w.plan.Seed, forClients, uint64(c.id), c.turns)
	switch {
	case c.request == nil:
		c.request = c.next(r)
	case w.now < c.patience:
		return
	default:
		c.target = (c.target + 1) % len(w.nodes)
		if c.request.command != "" && r.IntN(5) == 0 {
			c.request = c.next(r)
		}
	}
	c.patience = w.now + clientPatience
	c.sent++
	n, q := w.nodes[c.target], c.request
	for _, delay := range w.travel(random(w.plan.Seed, forRequests, uint64(c.id), c.sent)) {
		w.after(delay, func() { w.request(c, n, q) })
	}
}

// request hands a member a copy of a request.
func (w *world) request(c *client, n *node, q *request) {
	if !n.up {
		return
	}
	n.inbox = append(n.inbox, func() {
		n.replica.Propose(q.data, func(answer []byte, err error) {
			switch err {
			case nil:
				w.answered(c, q, session.DecodeAnswer(answer))
			case replica.ErrUnknown:
				w.cover(OutcomeUnknown)
			case replica.ErrNotLeader:
				if c.request == q {
					c.patience = w.now
				}
			}
		})
	})
	w.wake(n)
}

func (c *client) next(r *rand.Rand) *request {
	switch {
	case c.session == 0:
		return &request{data: session.Open()}
	case r.IntN(40) == 0:
		return &request{data: session.Close(c.session), closes: true}
	}
	c.seq++
	c.commands++
	command := fmt.Sprintf("client %d command %d", c.id, c.commands)
	return &request{data: session.Command(c.session, c.seq, []byte(command)), command: command}
}

// answered handles the answer to q, which may be a request that the client has given up.
func (w *world) answered(c *client, q *request, a session.Answer) {
	w.record("answer", nil, struct {
		Client  int
		Command string
		session.Answer
	}{c.id, q.command, a})
	if a.Status == session.Done && q.command != "" {
		w.oracle.acknowledged(q.command, a.Result)
	}
	if c.request != q {
		return
	}
	if q.command != "" && a.Status != session.Done {
		w.oracle.fail(checkSession, "client %d gets status %d for %q", c.id, a.Status, q.command)
	}
	c.request = nil
	switch {
	case q.closes:
		c.session = 0
	case q.command == "":
		c.session, c.seq = a.Session, 0
	}
}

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
