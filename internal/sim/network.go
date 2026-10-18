package sim

import (
	"math/rand/v2"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

type link struct{ from, to int }

// transport is the replica.Transport of one member.
type transport struct {
	w *world
	n *node
}

func (t transport) Send(m raft.Message) {
	w, n := t.w, t.n
	switch b := m.Body.(type) {
	case raft.AppendEntries:
		if len(b.Entries) > 0 {
			_, synced := w.oracle.diskEntry(n.number, b.Entries[len(b.Entries)-1].Index)
			n.sentAppends = n.sentAppends || !synced
		}
	case raft.RequestVoteReply:
		if b.VoteGranted {
			if n.votedIn != 0 && n.votedIn != m.Term {
				w.cover(VotesInTwoTerms)
			}
			n.votedIn = m.Term
			w.reach(n, VoteSyncedNotSent)
		}
	case raft.AppendEntriesReply:
		if b.Success && n.savedEntries {
			w.reach(n, EntriesSyncedNotSent)
		}
		if !b.Success {
			w.cover(EntriesRejected)
		}
	case raft.PreVoteReply:
		if !b.VoteGranted && n.raft.Status().Leader != 0 {
			w.cover(PreVoteRefused)
		}
	case raft.PreVote, raft.RequestVote, raft.InstallSnapshot, raft.InstallSnapshotReply, raft.StaleTerm, raft.TimeoutNow:
	}
	w.oracle.sending(n, m)
	w.record("send", n, m)

	l := link{n.number, int(m.To) - 1}
	w.sent[l]++
	delays := w.travel(random(w.plan.Seed, forMessages, uint64(l.from*w.plan.nodes()+l.to), w.sent[l]))
	if len(delays) == 0 {
		w.record("drop", n, m)
	}
	for _, delay := range delays {
		if to := w.nodes[m.To-1]; w.now < min(to.slowUntil, w.plan.FaultsEnd) {
			delay += (w.now - to.slowSince) / 2
		}
		w.deliver(m, delay)
	}
}

// travel returns after which times the copies of something sent now arrive.
func (w *world) travel(fate *rand.Rand) (delays []time.Duration) {
	delay := between(fate, 0, w.plan.MaxDelay)
	if w.plan.Steady {
		delay = w.plan.MaxDelay
	}
	if w.now < w.plan.FaultsEnd {
		if fate.IntN(1000) < w.plan.Loss {
			return nil
		}
		if fate.IntN(1000) < w.plan.Duplicates {
			delays = append(delays, between(fate, 0, 20*w.plan.MaxDelay))
		}
		if fate.IntN(1000) < w.plan.Late {
			delay = between(fate, 0, 4*time.Second)
		}
	}
	return append(delays, delay)
}

// deliver hands over a message after a delay. A link that is cut by then loses what
// is on its way, as a broken connection does.
func (w *world) deliver(m raft.Message, delay time.Duration) {
	w.after(delay, func() {
		to := w.nodes[m.To-1]
		cut := w.cuts[link{int(m.From) - 1, to.number}] > 0 && w.now < w.plan.FaultsEnd
		if !to.up || cut {
			w.record("drop", to, m)
			return
		}
		to.inbox = append(to.inbox, func() {
			w.record("receive", to, m)
			before := to.raft.Status()
			if m.Term < before.CurrentTerm {
				w.cover(OldTermMessage)
			}
			if b, ok := m.Body.(raft.InstallSnapshot); ok && b.LastIncludedIndex <= before.BaseIndex {
				w.cover(OldSnapshot)
			}
			if _, ok := m.Body.(raft.TimeoutNow); ok && m.Term < before.CurrentTerm {
				w.cover(LateTimeoutNow)
			}
			to.replica.Receive(w.clock(to), m)
		})
		w.wake(to)
	})
}
