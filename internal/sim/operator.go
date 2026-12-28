package sim

import (
	"slices"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

const operatorInterval = 200 * time.Millisecond

// operator replaces members one by one, and upgrades the cluster once. It asks whoever leads, so it can ask two leaders for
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
			// Each new leader measures all timers from the start, so without an end no lease
			// would ever expire.
			if w.now < w.plan.FaultsEnd && r.IntN(10) == 0 {
				if err := n.replica.TransferLeadership(); err == nil {
					w.cover(TransferBegun)
				}
				return
			}
			if n.scheduler.Version() < sched.Latest && r.IntN(20) == 0 {
				n.service.Upgrade(sched.Latest, func(error) {})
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

// nextChange removes a dead member first if there is one too many.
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
