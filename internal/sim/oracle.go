package sim

import (
	"bytes"
	"cmp"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/service"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

const (
	checkOneLeader     = "one leader per term"
	checkConfiguration = "a configuration comes from the log"
	checkStepsDown     = "a leader steps down when its removal is committed"
	checkElected       = "a leader has a quorum of durable votes"
	checkOneVote       = "a member votes once per term"
	checkKeepsSynced   = "a member recovers everything it has synced"
	checkWritesWhole   = "a member writes complete batches"
	checkBackedByDisk  = "each message is backed by durable state"
	checkLogMatching   = "same index and term, same entry and predecessor"
	checkCompleteness  = "a new leader has every entry committed in earlier terms"
	checkAppendOnly    = "a leader keeps its own entries"
	checkSameCommitted = "the same entry is committed everywhere"
	checkQuorum        = "a committed entry is durable on a quorum"
	checkMonotonic     = "commitIndex never decreases"
	checkSameState     = "equal state at equal index"
	checkRead          = "a read sees every command committed before it began"
	checkOnce          = "a command runs once, before the later ones of its session"
	checkFencing       = "only the active lease completes a task"
	checkResult        = "a command does what the design says"
	checkTimer         = "no wait ends before its time"
	checkAnsweredOnce  = "a member answers a request once"
	checkAcknowledged  = "an acknowledged command has run and has its own result"
	checkSession       = "a client that follows the protocol gets an answer"
	checkNoPanic       = "no panic"
	checkStops         = "a member stops only after a disk fault"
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
	successors map[uint64]raft.MemberID // chosen by the leader before
	committed  []committedEntry         // from firstIndex on
	ledger     *ledger
	answers    map[uint64][]byte // to each request that has been applied, by index
	lastRun    uint64            // index of the newest of them
	results    map[numbered]sched.Result
	// states holds a digest of the whole state at some indices, and known has the same
	// digests as keys.
	states map[uint64]uint64
	known  map[uint64]bool
	// onMajority holds uncommitted entries of old terms that were on a majority.
	onMajority       map[uint64]uint64
	reigns           map[uint64]reign
	lastAcknowledged time.Duration
}

type position struct{ index, term uint64 }

// numbered names a command by its session and its number there.
type numbered struct{ session, seq uint64 }

type committedEntry struct {
	raft.Entry
	in uint64 // the term of the leader that committed it
}

type seenEntry struct {
	entry    raft.Entry
	prevTerm uint64
}

// reign describes the start of a leader's term.
type reign struct {
	lastOldIndex uint64 // last entry before its no-op
	atRisk       bool   // that entry was not on a majority yet
	spread       bool   // it has reached one since
}

func newOracle(w *world) *oracle {
	return &oracle{
		w:          w,
		disks:      make([]store.Recovered, w.plan.nodes()),
		entries:    map[position]seenEntry{},
		leaders:    map[uint64]raft.MemberID{},
		candidates: map[uint64]map[raft.MemberID]bool{},
		successors: map[uint64]raft.MemberID{},
		ledger:     newLedger(w),
		answers:    map[uint64][]byte{},
		results:    map[numbered]sched.Result{},
		states:     map[uint64]uint64{},
		known:      map[uint64]bool{},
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
	if len(entries) == 0 || index < entries[0].Index || index >= entries[0].Index+uint64(len(entries)) {
		return raft.Entry{}, false
	}
	return entries[index-entries[0].Index], true
}

// covers reports whether a member holds the entry at p durably, in its log or as part
// of its snapshot.
func (o *oracle) covers(n int, p position) bool {
	e, ok := o.diskEntry(n, p.index)
	return ok && e.Term == p.term || p.index <= o.disks[n].Snapshot.LastIncludedIndex
}

// prevTerm returns the term of the entry before index on a member's disk.
func (o *oracle) prevTerm(n int, index uint64) uint64 {
	if s := o.disks[n].Snapshot; s.LastIncludedIndex == index-1 {
		return s.LastIncludedTerm
	}
	e, _ := o.diskEntry(n, index-1)
	return e.Term
}

// recovered notes what is on a member's disk after it has started.
func (o *oracle) recovered(n *node) {
	r, err := store.Load(n.disk.certain())
	if err != nil {
		o.fail(checkStops, "member %d started on an unreadable disk: %v", n.id, err)
	}
	synced := o.disks[n.number].Batches
	o.disks[n.number] = r
	if have := r.Batches; have < synced {
		o.fail(checkKeepsSynced, "member %d has %d batches, had synced %d", n.id, have, synced)
	}
	if s := r.Snapshot; s.LastIncludedIndex >= firstIndex {
		if index, c := o.committedConfiguration(s.LastIncludedIndex); !slices.Equal(s.Configuration.Members, c.Members) {
			o.fail(checkConfiguration, "member %d has a snapshot at %d with %v, but entry %d is %v", n.id, s.LastIncludedIndex, s.Configuration, index, c)
		}
	}
}

// synced notes the batch that a member has just made durable.
func (o *oracle) synced(n *node, name string, added []byte) {
	if !n.up {
		return // Recovery writes copies; see recovered.
	}
	if name == "snapshot" {
		o.recovered(n) // What a restart would find now.
		return
	}
	if !strings.HasPrefix(name, "log-") {
		return
	}
	disk := &o.disks[n.number]
	batch := store.Recovered{Batches: disk.Batches}
	if _, _, err := batch.Replay(added); err != nil {
		o.fail(checkWritesWhole, "member %d: %v", n.id, err)
		return
	}
	n.savedEntries = n.savedEntries || len(batch.Entries) > 0
	if len(batch.Entries) > 0 {
		o.overwrites(n, batch.Entries[0].Index)
	}
	before := disk.HardState
	if _, _, err := disk.Replay(added); err != nil {
		o.fail(checkWritesWhole, "member %d: %v", n.id, err)
		return
	}
	if hs := disk.HardState; hs.CurrentTerm < before.CurrentTerm ||
		hs.CurrentTerm == before.CurrentTerm && before.VotedFor != 0 && hs.VotedFor != before.VotedFor {
		o.fail(checkOneVote, "member %d replaces %+v by %+v", n.id, before, hs)
	}
	for _, e := range batch.Entries {
		now := seenEntry{e, o.prevTerm(n.number, e.Index)}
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
		if e.Kind == raft.EntryConfiguration {
			o.w.cover(ChangeOverwritten)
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
	o.commits(n) // A receiver may commit the same entries before the sender's turn ends.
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
		if b.LeadershipTransfer {
			o.successors[m.Term] = n.id
		}
	case raft.RequestVoteReply:
		backed = backed && (!b.VoteGranted || votedFor(m.To))
	case raft.AppendEntries:
		backed = votedFor(n.id)
		o.leads(n, m.Term)
	case raft.InstallSnapshot, raft.TimeoutNow:
		backed = votedFor(n.id)
	case raft.InstallSnapshotReply:
	case raft.AppendEntriesReply:
		have, ok := o.diskEntry(n.number, b.MatchIndex)
		if backed && b.Success && hs.CurrentTerm == m.Term && b.MatchIndex > disk.Snapshot.LastIncludedIndex {
			backed = ok
			// Having some entry there is not enough. It must be the leader's.
			leader := o.w.nodes[m.To-1]
			if s := leader.last; ok && leader.up && s.Role == raft.Leader && s.CurrentTerm == m.Term {
				want, ok := leader.raft.Entry(b.MatchIndex)
				backed = !ok || have.Term == want.Term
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
			if n.raft.Configuration().IsVoter(n.id) {
				o.w.cover(QuorumLost)
			} else {
				o.w.cover(LeaderRemoved)
			}
		}
	}
	if now.Role != raft.Leader {
		return
	}
	o.leads(n, now.CurrentTerm)
	if last.Role != raft.Leader || !sameTerm {
		o.elected(n, now)
	}
	if !n.raft.Configuration().IsVoter(n.id) {
		if index, _ := o.configuration(n); index <= now.CommitIndex {
			o.fail(checkStepsDown, "member %d has committed its removal at %d", n.id, index)
		}
	}
	o.lookForFigure8(n, now)
}

func (o *oracle) elected(n *node, now raft.Status) {
	// A voter that has moved on to a later term may have voted before. Its disk no
	// longer tells.
	if !n.raft.Configuration().HasQuorum(func(id raft.MemberID) bool {
		hs := o.disks[id-1].HardState
		return hs.CurrentTerm > now.CurrentTerm || hs == raft.HardState{CurrentTerm: now.CurrentTerm, VotedFor: n.id}
	}) {
		o.fail(checkElected, "member %d leads term %d", n.id, now.CurrentTerm)
	}
	for _, e := range o.committed {
		// A candidate can sleep on its votes and find out late that it was elected, when a
		// later term has already committed entries. It cannot commit anything.
		if e.in >= now.CurrentTerm {
			break
		}
		if have, ok := n.raft.Entry(e.Index); have.Term != e.Term && (ok || e.Index > now.BaseIndex) {
			o.fail(checkCompleteness, "leader %d of term %d has term %d at index %d, committed was term %d", n.id, now.CurrentTerm, have.Term, e.Index, e.Term)
			return
		}
	}
	index, c := o.configuration(n)
	if index > now.CommitIndex {
		o.w.cover(ChangeInherited)
	}
	if have := n.raft.Configuration(); !slices.Equal(have.Members, c.Members) {
		o.fail(checkConfiguration, "leader %d has %v, but entry %d is %v", n.id, have, index, c)
	}
	if !n.raft.Configuration().IsVoter(n.id) {
		o.w.cover(RemovedMemberLeads)
	}
	if o.successors[now.CurrentTerm] == n.id {
		o.w.cover(SuccessorElected)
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

// configuration returns the latest configuration in a member's log and its index.
func (o *oracle) configuration(n *node) (uint64, raft.Configuration) {
	s := n.raft.Status()
	for i := s.LastIndex; i > s.BaseIndex; i-- {
		if e, _ := n.raft.Entry(i); e.Kind == raft.EntryConfiguration {
			return i, o.decode(e)
		}
	}
	return o.committedConfiguration(s.BaseIndex)
}

// committedConfiguration returns the configuration that was committed last up to an index.
func (o *oracle) committedConfiguration(index uint64) (uint64, raft.Configuration) {
	for i := index; i >= firstIndex; i-- {
		if e := o.committed[i-firstIndex].Entry; e.Kind == raft.EntryConfiguration {
			return i, o.decode(e)
		}
	}
	return firstIndex - 1, o.w.genesis(o.w.nodes[0]).Configuration
}

func (o *oracle) decode(e raft.Entry) raft.Configuration {
	c, err := raft.DecodeConfiguration(e.Data)
	if err != nil {
		o.fail(checkConfiguration, "entry %d: %v", e.Index, err)
	}
	return c
}

// lookForFigure8 finds a leader that has brought an old entry to a majority but none
// of its own. The entry may still be lost, so it must not be committed. An entry that
// was on a majority before the election is safe: its own leader could commit it.
func (o *oracle) lookForFigure8(n *node, now raft.Status) {
	r := o.reigns[now.CurrentTerm]
	old, _ := n.raft.Entry(r.lastOldIndex)
	if !r.atRisk || r.spread || !o.onQuorum(n, position{old.Index, old.Term}) || o.onQuorum(n, position{old.Index + 1, now.CurrentTerm}) {
		return
	}
	r.spread = true
	o.reigns[now.CurrentTerm] = r
	o.onMajority[old.Index] = old.Term
	o.w.reach(n, OldTermOnMajority)
}

func (o *oracle) onQuorum(n *node, p position) bool {
	return n.raft.Configuration().HasQuorum(func(id raft.MemberID) bool {
		return o.covers(int(id)-1, p)
	})
}

// commits checks the entries that a member has newly committed.
func (o *oracle) commits(n *node) {
	now := n.raft.Status()
	commitIndex := now.CommitIndex
	if commitIndex < n.committed {
		o.fail(checkMonotonic, "member %d went from %d to %d", n.id, n.committed, commitIndex)
	}
	if now.BaseIndex > n.committed { // It has installed a snapshot.
		base, _ := n.raft.Entry(now.BaseIndex)
		if now.BaseIndex > o.committedIndex() || now.BaseIndex >= firstIndex && o.committed[now.BaseIndex-firstIndex].Term != base.Term {
			o.fail(checkSameCommitted, "member %d has a snapshot at %d of term %d", n.id, base.Index, base.Term)
		}
		n.committed = now.BaseIndex
	}
	for n.committed < commitIndex && o.violation == nil {
		n.committed++
		e, _ := n.raft.Entry(n.committed)
		if n.committed <= o.committedIndex() {
			if c := o.committed[n.committed-firstIndex]; c.Term != e.Term || !bytes.Equal(c.Data, e.Data) {
				o.fail(checkSameCommitted, "member %d has %v, committed was %v", n.id, e, c.Entry)
			}
			continue
		}
		if !o.onQuorum(n, position{e.Index, e.Term}) {
			o.fail(checkQuorum, "member %d commits %v", n.id, e)
		}
		o.committed = append(o.committed, committedEntry{e, now.CurrentTerm})
	}
	if n.committed+3 >= o.committedIndex() { // The last few may still be on their way.
		n.caughtUp = o.w.now
	}
}

// applied checks the answer to a request. The first member to get to an index is compared
// with the ledger, the others with the first.
func (o *oracle) applied(n *node, index uint64, request, answer []byte) {
	if index <= o.lastRun {
		if !bytes.Equal(o.answers[index], answer) {
			o.fail(checkSameState, "member %d gives another answer than others at index %d", n.id, index)
		}
		return
	}
	o.lastRun, o.answers[index] = index, answer
	q, _ := session.DecodeRequest(request)
	have, result := session.DecodeAnswer(answer), sched.Result{}
	if len(have.Result) > 0 {
		var err error
		if result, err = sched.DecodeResult(have.Result); err != nil {
			o.fail(checkResult, "result at index %d: %v", index, err)
		}
	}
	status, id, want := o.ledger.apply(index, request)
	switch {
	case have.Status != status || have.Session != id:
		o.fail(checkOnce, "request %+v at index %d has status %d, want %d", q, index, have.Status, status)
	case result != want && want.Status == sched.StaleLease:
		o.fail(checkFencing, "request %+v at index %d has result %+v without a lease", q, index, result)
	case result != want:
		o.fail(checkResult, "request %+v at index %d has result %+v, want %+v", q, index, result, want)
	}
	if difference := o.ledger.compare(n.scheduler); difference != "" {
		o.fail(checkResult, "after request %+v at index %d: %s", q, index, difference)
	}
	if q.Kind == session.KindCommand && have.Status == session.Done && result.Status != 0 {
		o.results[numbered{q.Session, q.Seq}] = result
	}
}

// encoded notes the whole state of a member after the entry at index.
func (o *oracle) encoded(n *node, index uint64, state []byte) {
	digest := hash(state)
	if have, ok := o.states[index]; ok && have != digest {
		o.fail(checkSameState, "member %d has another state than others at index %d", n.id, index)
	}
	o.states[index], o.known[digest] = digest, true
}

// restored checks the state in a snapshot that a member takes over.
func (o *oracle) restored(n *node, state []byte) {
	if !o.known[hash(state)] {
		o.fail(checkSameState, "member %d restores a state that no member had", n.id)
	}
	if n.up {
		o.w.cover(SnapshotInstalled)
	}
}

// acknowledged checks the answer that a client gets for a command.
func (o *oracle) acknowledged(id, seq uint64, result sched.Result) {
	if want, ok := o.results[numbered{id, seq}]; !ok || result != want {
		o.fail(checkAcknowledged, "command %d of session %d was acknowledged with %+v, its result is %+v", seq, id, result, want)
	}
	o.lastAcknowledged = o.w.now
}

// leased checks the lease that a worker gets.
func (o *oracle) leased(id, seq uint64, l service.Lease) {
	o.acknowledged(id, seq, sched.Result{Status: sched.OK, Workflow: l.Workflow, Task: l.Task, Token: l.Token})
	w := o.ledger.workflows[l.Workflow]
	if w == nil {
		return // The member may be behind and still have it, or not.
	}
	t := w.tasks[l.Task]
	same := t.Type == l.Spec.Type && bytes.Equal(t.Payload, l.Spec.Payload) && len(l.Inputs) == len(t.Dependencies)
	for i, d := range t.Dependencies {
		same = same && bytes.Equal(l.Inputs[i], w.tasks[d].result)
	}
	if !same {
		o.fail(checkAcknowledged, "the lease %+v does not have the content of its task %+v", l, t.TaskSpec)
	}
}

// checkRecovered runs at the end, long after the last fault.
func (o *oracle) checkRecovered() {
	if o.violation != nil {
		return
	}
	recent := o.w.plan.End - 2*time.Second
	if o.lastAcknowledged < recent {
		o.fail(checkRecovers, "the last command was acknowledged at %v", o.lastAcknowledged)
	}
	for _, id := range sortedKeys(o.ledger.workflows) {
		if at := o.ledger.workflows[id].at; o.ledger.workflows[id].state == sched.WorkflowRunning && at < o.w.plan.FaultsEnd {
			o.fail(checkRecovers, "workflow %d of %v has not ended", id, at)
		}
	}
	newest := slices.MaxFunc(o.w.nodes, func(a, b *node) int { return cmp.Compare(a.committed, b.committed) })
	members := newest.raft.Configuration().Members
	if _, ok := o.w.nextChange(newest.raft.Configuration(), 0); ok {
		o.fail(checkRecovers, "the members are %v, not all are replaced", members)
	}
	for _, m := range members {
		n := o.w.nodes[m.ID-1]
		if !n.dead && (!n.up || n.caughtUp < recent) {
			o.fail(checkRecovers, "member %d: up = %t, had almost all entries at %v, now %d of %d", n.id, n.up, n.caughtUp, n.committed, o.committedIndex())
		}
	}
}

func hash(data []byte) uint64 {
	h := fnv.New64a()
	h.Write(data)
	return h.Sum64()
}
