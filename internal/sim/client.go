package sim

import (
	"errors"
	"math/rand/v2"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/service"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

// patience is how long a client waits before it tries the next member. It is longer than a
// claim waits for a task.
const patience = pollTime + 300*time.Millisecond

// client speaks the session protocol of docs/design.md, section 7.4: it has one request
// outstanding and repeats it until it has an answer.
type client struct {
	w       *world
	id      int
	owner   session.Owner
	session uint64 // 0 if it has none
	seq     uint64
	current *request // nil if none is outstanding
	target  int
	nextTry time.Duration
	turns   uint64
	sent    uint64
	// next returns the next request, or nil if there is nothing to do now.
	next func(*rand.Rand) *request
}

type request struct {
	// send hands a copy to a member, which calls the function once it has an answer.
	send func(*node, func(error))
	// mayGiveUp says that the client may go on without an answer.
	mayGiveUp bool
	// lost is called if the session has ended, so that there will never be an answer.
	lost func()
}

func (c *client) run() {
	c.w.after(clientInterval, c.run)
	c.turns++
	r := random(c.w.plan.Seed, forClients, uint64(c.id), c.turns)
	switch {
	case c.current == nil:
		c.current = c.next(r)
	case c.w.now < c.nextTry:
		return
	default:
		c.target = (c.target + 1) % len(c.w.nodes)
		if c.current.mayGiveUp && r.IntN(3) == 0 {
			c.current = c.next(r)
		}
	}
	if c.current == nil {
		return
	}
	c.nextTry = c.w.now + patience
	c.sent++
	n, q := c.w.nodes[c.target], c.current
	for _, delay := range c.w.travel(random(c.w.plan.Seed, forRequests, uint64(c.id), c.sent)) {
		c.w.after(delay, func() { c.deliver(n, q) })
	}
}

// deliver hands a member a copy of a request. The answer takes no time.
func (c *client) deliver(n *node, q *request) {
	if !n.up {
		return
	}
	n.inbox = append(n.inbox, func() {
		answered := false
		q.send(n, func(err error) {
			if answered {
				c.w.oracle.fail(checkAnsweredOnce, "client %d gets another answer to the same copy", c.id)
			}
			answered = true
			if errors.Is(err, replica.ErrUnknown) {
				c.w.cover(OutcomeUnknown)
			}
			if c.current != q {
				return // It has given up on q, or another copy was faster.
			}
			switch err {
			case nil:
				c.current = nil
			case raft.ErrNotLeader, service.ErrPollAgain:
				c.nextTry = c.w.now
			case service.ErrSessionExpired:
				c.current, c.session = nil, 0
				q.lost()
			case replica.ErrUnknown, service.ErrTooManySessions:
			default:
				c.w.oracle.fail(checkSession, "client %d: %v", c.id, err)
			}
		})
	})
	c.w.wake(n)
}

func (c *client) open() *request {
	return &request{send: func(n *node, answered func(error)) {
		n.service.OpenSession(c.owner, func(id uint64, err error) {
			if err == nil && c.session == 0 {
				c.session, c.seq = id, 0
			}
			answered(err)
		})
	}}
}

func (c *client) close() *request {
	id := c.session
	return &request{lost: func() {}, send: func(n *node, answered func(error)) {
		n.service.CloseSession(id, func(err error) {
			if err == nil {
				c.session = 0
			}
			answered(err)
		})
	}}
}

// do returns the request to run a command. If the client has not given it up, then is called
// with the result.
func (c *client) do(command []byte, then func(sched.Result)) *request {
	c.seq++
	id, seq := c.session, c.seq
	op := c.w.command(id, seq, command)
	q := &request{lost: func() {}}
	q.send = func(n *node, answered func(error)) {
		n.service.Do(id, seq, command, func(r sched.Result, err error) {
			if err == nil {
				c.w.oracle.acknowledged(id, seq, r)
				c.w.answer(op, r)
				if c.current == q {
					then(r)
				}
			}
			answered(err)
		})
	}
	return q
}

// runReader asks every member, because a deposed leader is the one that may answer with
// an old state.
func (w *world) runReader() {
	for _, n := range w.nodes {
		if !n.up {
			continue
		}
		n.inbox = append(n.inbox, func() {
			began, committed := n.replica.Leading(), w.oracle.committedIndex()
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
