package sim

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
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
			case raft.ErrNotLeader:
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
		return &request{data: session.Open(session.Client)}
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

// runReader asks every member, because a deposed leader is the one that may answer with
// an old state.
func (w *world) runReader() {
	for _, n := range w.nodes {
		if !n.up {
			continue
		}
		n.inbox = append(n.inbox, func() {
			began, committed := n.raft.Status().Role == raft.Leader, w.oracle.committedIndex()
			n.replica.Read(func(err error) {
				applied := n.raft.Status().LastApplied
				switch {
				case err == nil && applied < committed:
					w.oracle.fail(checkRead, "member %d has applied %d, committed was %d", n.id, applied, committed)
				case err == nil:
					w.reach(n, ReadAnswered)
				case began:
					w.cover(ReadRefused)
				}
			})
		})
		w.wake(n)
	}
	w.after(clientInterval, w.runReader)
}
