package sim

import (
	"slices"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

const operatorInterval = 200 * time.Millisecond

// operator replaces members one by one until every spare one has joined. It takes each step
// from the configuration of whoever leads. So it can ask two leaders at the same time for
// different changes.
type operator struct {
	turns  uint64
	newest raft.MemberID // that was ever in a configuration
}

func (w *world) runOperator() {
	w.after(operatorInterval, w.runOperator)
	w.operator.turns++
	for _, n := range w.nodes {
		if !n.up || n.raft.Status().Role != raft.Leader {
			continue
		}
		r := random(w.plan.Seed, forOperator, w.operator.turns, uint64(n.id))
		n.inbox = append(n.inbox, func() {
			// Each new leader measures all timers from the start. So transfers have to stop at
			// some point, or no session and no lease would ever expire.
			if w.now < w.plan.FaultsEnd && r.IntN(10) == 0 {
				if err := n.replica.TransferLeadership(); err == nil {
					w.cover(TransferBegun)
				}
				return
			}
			c, ok := w.nextChange(n.raft.Configuration(), r.IntN(w.plan.Members))
			if !ok {
				return
			}
			w.oracle.commits(n) // The change affects which quorum the next entries need.
			answered := false
			n.replica.Change(c, func(error) { answered = true })
			if !answered {
				w.reach(n, ChangeProposed)
				if c.Kind == raft.Remove {
					w.reach(n, RemovalProposed)
				}
			}
		})
		w.wake(n)
	}
}

// nextChange returns false if the cluster has the members it should have. If there is one
// too many, a dead one has to go first, else the one that the number selects.
func (w *world) nextChange(c raft.Configuration, number int) (raft.Change, bool) {
	for _, m := range c.Members {
		w.operator.newest = max(w.operator.newest, m.ID)
	}
	learner := slices.IndexFunc(c.Members, func(m raft.Member) bool { return m.Learner })
	dead := slices.IndexFunc(c.Members, func(m raft.Member) bool { return w.nodes[m.ID-1].dead })
	switch {
	case learner >= 0:
		return raft.Change{Kind: raft.Promote, ID: c.Members[learner].ID}, true
	case len(c.Members) > w.plan.Members && dead >= 0:
		return raft.Change{Kind: raft.Remove, ID: c.Members[dead].ID}, true
	case len(c.Members) > w.plan.Members:
		return raft.Change{Kind: raft.Remove, ID: c.Members[number].ID}, true
	case int(w.operator.newest) < len(w.nodes):
		return raft.Change{Kind: raft.AddLearner, ID: w.operator.newest + 1}, true
	}
	return raft.Change{}, false
}
