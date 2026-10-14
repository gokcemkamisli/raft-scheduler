package sim

import (
	"bytes"
	"fmt"
	"hash/fnv"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

const (
	checkOneLeader     = "one leader per term"
	checkBackedByDisk  = "each message is backed by durable state"
	checkLogMatching   = "same index and term, same entry and predecessor"
	checkCompleteness  = "a new leader has every committed entry"
	checkAppendOnly    = "a leader keeps its own entries"
	checkSameCommitted = "the same entry is committed everywhere"
	checkQuorum        = "a committed entry is durable on a quorum"
	checkMonotonic     = "commitIndex never decreases"
	checkSameState     = "equal state at equal index"
	checkAcknowledged  = "an acknowledged command is committed"
	checkRecovers      = "the cluster recovers when faults stop"
)

// oracle checks a run against a history that no crash can erase.
type oracle struct {
	w         *world
	violation *Violation

	// disks holds for each member what its log is certain to contain after a power
	// loss.
	disks   []store.Recovered
	entries map[position]seenEntry
	leaders map[uint64]raft.MemberID
	// candidates counts the members that asked for votes in a term.
	candidates map[uint64]map[raft.MemberID]bool
	committed  []raft.Entry // from firstIndex on
	commands   map[string]bool
	digests    map[uint64]uint64
	// onMajority holds uncommitted entries of old terms that were on a majority.
	onMajority map[uint64]uint64
	reigns     map[uint64]reign
	healthy    uint64 // highest index acknowledged after the faults stopped
}

type position struct{ index, term uint64 }

type seenEntry struct {
	entry    raft.Entry
	prevTerm uint64
}

// reign describes the start of a leader's term.
type reign struct {
	lastOldIndex uint64 // last entry before its no-op
	atRisk       bool   // that entry was not on a majority yet
}

func newOracle(w *world) *oracle {
	return &oracle{
		w:          w,
		disks:      make([]store.Recovered, w.plan.Members),
		entries:    map[position]seenEntry{},
		leaders:    map[uint64]raft.MemberID{},
		candidates: map[uint64]map[raft.MemberID]bool{},
		commands:   map[string]bool{},
		digests:    map[uint64]uint64{},
		onMajority: map[uint64]uint64{},
		reigns:     map[uint64]reign{},
	}
}

// fail records the first violation. The run stops after the current event.
func (o *oracle) fail(check, format string, args ...any) {
	if o.violation == nil {
		o.violation = &Violation{Check: check, Detail: fmt.Sprintf(format, args...), At: o.w.now}
		o.w.record("violation", nil, o.violation)
	}
}

func (o *oracle) committedIndex() uint64 { return firstIndex + uint64(len(o.committed)) - 1 }

// diskEntry returns an entry that is durable on a member.
func (o *oracle) diskEntry(n int, index uint64) (raft.Entry, bool) {
	entries := o.disks[n].Entries
	if index < firstIndex || index >= firstIndex+uint64(len(entries)) {
		return raft.Entry{}, false
	}
	return entries[index-firstIndex], true
}

// recovered notes what is on a member's disk after it has started.
func (o *oracle) recovered(n *node) {
	f := n.disk.durable["log"]
	o.disks[n.number] = store.Recovered{}
	if _, err := o.disks[n.number].Replay(f.content[:f.durable]); err != nil {
		o.fail("a member stops only after a disk fault", "member %d started on an unreadable log: %v", n.id, err)
	}
}

// synced notes the batch that a member has just made durable.
func (o *oracle) synced(n *node, added []byte) {
	if !n.up {
		return // Recovery writes a copy; see recovered.
	}
	disk := &o.disks[n.number]
	batch := store.Recovered{Batches: disk.Batches}
	if _, err := batch.Replay(added); err != nil {
		o.fail("a member writes complete batches", "member %d: %v", n.id, err)
		return
	}
	n.savedEntries = n.savedEntries || len(batch.Entries) > 0
	if len(batch.Entries) > 0 {
		o.overwrites(n, batch.Entries[0].Index)
	}
	if _, err := disk.Replay(added); err != nil {
		o.fail("a member writes complete batches", "member %d: %v", n.id, err)
		return
	}
	for _, e := range batch.Entries {
		prev, _ := o.diskEntry(n.number, e.Index-1)
		now := seenEntry{e, prev.Term}
		if seen, ok := o.entries[position{e.Index, e.Term}]; !ok {
			o.entries[position{e.Index, e.Term}] = now
		} else if seen.prevTerm != now.prevTerm || seen.entry.Kind != e.Kind || !bytes.Equal(seen.entry.Data, e.Data) {
			o.fail(checkLogMatching, "member %d has %v after term %d, another had %v after term %d", n.id, e, now.prevTerm, seen.entry, seen.prevTerm)
		}
	}
}

// overwrites notes that a member is about to replace its entries from index on.
func (o *oracle) overwrites(n *node, index uint64) {
	for e, ok := o.diskEntry(n.number, index); ok; e, ok = o.diskEntry(n.number, e.Index+1) {
		if e.Index == index {
			o.w.cover(ConflictOverwritten)
		}
		if o.onMajority[e.Index] == e.Term {
			o.w.cover(OldTermOverwritten)
			delete(o.onMajority, e.Index)
		}
	}
}

// sending checks that a message promises nothing the disk could forget (docs/design.md,
// section 4.3). A promise in a term that the member has durably left binds nobody.
func (o *oracle) sending(n *node, m raft.Message) {
	disk := o.disks[n.number]
	hs := disk.HardState
	votedFor := func(id raft.MemberID) bool {
		return hs.CurrentTerm > m.Term || hs == raft.HardState{CurrentTerm: m.Term, VotedFor: id}
	}
	backed := hs.CurrentTerm >= m.Term
	switch b := m.Body.(type) {
	case raft.StaleTerm:
	case raft.PreVote:
		backed = true
	case raft.PreVoteReply:
		backed = backed || b.VoteGranted
	case raft.RequestVote:
		backed = votedFor(n.id)
		if o.candidates[m.Term] == nil {
			o.candidates[m.Term] = map[raft.MemberID]bool{}
			if len(o.candidates[m.Term-1]) > 1 && o.leaders[m.Term-1] == 0 {
				o.w.cover(SplitVote)
			}
		}
		o.candidates[m.Term][n.id] = true
	case raft.RequestVoteReply:
		backed = backed && (!b.VoteGranted || votedFor(m.To))
	case raft.AppendEntries:
		backed = votedFor(n.id)
		o.leads(n, m.Term)
	case raft.AppendEntriesReply:
		have, ok := o.diskEntry(n.number, b.MatchIndex)
		if backed && b.Success && hs.CurrentTerm == m.Term && b.MatchIndex >= firstIndex {
			backed = ok
			// Having some entry there is not enough. It must be the leader's.
			leader := o.w.nodes[m.To-1]
			if s := leader.last; ok && leader.up && s.Role == raft.Leader && s.CurrentTerm == m.Term {
				want, _ := leader.raft.Entry(b.MatchIndex)
				backed = have.Term == want.Term
			}
		}
	}
	if !backed {
		o.fail(checkBackedByDisk, "member %d sends %T %+v in term %d with %+v and %d entries on disk", n.id, m.Body, m.Body, m.Term, hs, len(disk.Entries))
	}
}

func (o *oracle) leads(n *node, term uint64) {
	if other := o.leaders[term]; other != 0 && other != n.id {
		o.fail(checkOneLeader, "members %d and %d lead term %d", other, n.id, term)
	}
	o.leaders[term] = n.id
}

// observe checks a member after each of its turns.
func (o *oracle) observe(n *node) {
	last, now := n.last, n.raft.Status()
	n.last = now
	if now.Role != last.Role || now.CurrentTerm != last.CurrentTerm {
		o.w.record("role", n, now)
	}
	o.commits(n)
	sameTerm := now.CurrentTerm == last.CurrentTerm
	if last.Role == raft.Leader && sameTerm {
		if now.Role == raft.Leader {
			if e, _ := n.raft.Entry(last.LastIndex); e.Term != now.CurrentTerm {
				o.fail(checkAppendOnly, "leader %d of term %d changed entry %d", n.id, now.CurrentTerm, last.LastIndex)
			}
		} else {
			o.w.cover(QuorumLost)
		}
	}
	if now.Role != raft.Leader {
		return
	}
	o.leads(n, now.CurrentTerm)
	if last.Role != raft.Leader || !sameTerm {
		o.elected(n, now)
	}
	o.lookForFigure8(n, now)
}

func (o *oracle) elected(n *node, now raft.Status) {
	for _, e := range o.committed {
		if have, _ := n.raft.Entry(e.Index); have.Term != e.Term {
			o.fail(checkCompleteness, "leader %d of term %d has term %d at index %d, committed was term %d", n.id, now.CurrentTerm, have.Term, e.Index, e.Term)
			return
		}
	}
	r := reign{lastOldIndex: now.LastIndex}
	for e, ok := n.raft.Entry(r.lastOldIndex); ok && e.Term == now.CurrentTerm; e, ok = n.raft.Entry(r.lastOldIndex) {
		r.lastOldIndex--
	}
	old, _ := n.raft.Entry(r.lastOldIndex)
	r.atRisk = r.lastOldIndex >= firstIndex && !o.onQuorum(n, position{old.Index, old.Term})
	o.reigns[now.CurrentTerm] = r
	for _, other := range o.w.nodes {
		if other != n && other.up && other.last.Role == raft.Leader {
			o.w.cover(TwoLeaders)
		}
	}
	if r.atRisk {
		o.w.reach(n, LeaderAtRisk)
	} else {
		o.w.reach(n, LeaderElected)
	}
}

// lookForFigure8 finds a leader that has brought an old entry to a majority but none
// of its own. The entry may still be lost, so it must not be committed. An entry that
// was on a majority before the election is safe: its own leader could commit it.
func (o *oracle) lookForFigure8(n *node, now raft.Status) {
	r := o.reigns[now.CurrentTerm]
	old, _ := n.raft.Entry(r.lastOldIndex)
	if !r.atRisk || !o.onQuorum(n, position{old.Index, old.Term}) || o.onQuorum(n, position{old.Index + 1, now.CurrentTerm}) {
		return
	}
	o.onMajority[old.Index] = old.Term
	o.w.reach(n, OldTermOnMajority)
}

func (o *oracle) onQuorum(n *node, p position) bool {
	return n.raft.Configuration().HasQuorum(func(id raft.MemberID) bool {
		e, ok := o.diskEntry(int(id)-1, p.index)
		return ok && e.Term == p.term
	})
}

// commits checks the entries that a member has newly committed.
func (o *oracle) commits(n *node) {
	commitIndex := n.raft.Status().CommitIndex
	if commitIndex < n.committed {
		o.fail(checkMonotonic, "member %d went from %d to %d", n.id, n.committed, commitIndex)
	}
	for n.committed < commitIndex {
		n.committed++
		e, _ := n.raft.Entry(n.committed)
		if n.committed <= o.committedIndex() {
			if c := o.committed[n.committed-firstIndex]; c.Term != e.Term || !bytes.Equal(c.Data, e.Data) {
				o.fail(checkSameCommitted, "member %d has %v, committed was %v", n.id, e, c)
			}
			continue
		}
		if !o.onQuorum(n, position{e.Index, e.Term}) {
			o.fail(checkQuorum, "member %d commits %v", n.id, e)
		}
		o.committed = append(o.committed, e)
		o.commands[string(e.Data)] = true
	}
}

func (o *oracle) applied(n *node, index, digest uint64) {
	o.commits(n)
	if have, ok := o.digests[index]; ok && have != digest {
		o.fail(checkSameState, "member %d differs at index %d", n.id, index)
	}
	o.digests[index] = digest
}

func (o *oracle) acknowledged(command string) {
	if !o.commands[command] {
		o.fail(checkAcknowledged, "%q was acknowledged", command)
	}
	if o.w.now > o.w.plan.FaultsEnd {
		o.healthy = o.committedIndex()
	}
}

// checkRecovered runs at the end, long after the last fault.
func (o *oracle) checkRecovered() {
	if o.violation != nil {
		return
	}
	if o.healthy == 0 {
		o.fail(checkRecovers, "no command was acknowledged after %v", o.w.plan.FaultsEnd)
	}
	for _, n := range o.w.nodes {
		// The last few entries may still be on their way.
		if !n.up || n.committed+50 < o.healthy {
			o.fail(checkRecovers, "member %d: up = %t, committed %d of %d", n.id, n.up, n.committed, o.healthy)
		}
	}
}

func hash(previous uint64, data []byte) uint64 {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d %s", previous, data) //nolint:errcheck // a hash never fails
	return h.Sum64()
}
