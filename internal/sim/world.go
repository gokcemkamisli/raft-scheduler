// Package sim runs a whole cluster in one goroutine, with a simulated clock, network
// and disk below the code that ships. A Plan determines every event of a run.
package sim

import (
	"cmp"
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

const (
	tickInterval   = 10 * time.Millisecond
	clientInterval = 30 * time.Millisecond
	// syncTime keeps a member busy after a turn, so that inputs pile up.
	syncTime = 2 * time.Millisecond
)

var timing = raft.Timing{ElectionTimeout: time.Second, HeartbeatInterval: 100 * time.Millisecond}

// Violation is a broken property.
type Violation struct {
	Check  string
	Detail string
	At     time.Duration
}

func (v *Violation) Error() string { return fmt.Sprintf("%s: %s (at %v)", v.Check, v.Detail, v.At) }

// Result is the outcome of a run.
type Result struct {
	Violation *Violation // nil if every check held
	Coverage  map[Situation]int
	Committed int
}

type world struct {
	plan   Plan
	now    time.Duration
	events eventQueue
	queued uint64 // number of events ever queued; breaks ties

	nodes   []*node
	running *node // whose turn it is
	fired   []bool
	skipped []int
	cuts    map[link]int // number of faults that block a link
	sent    map[link]uint64

	oracle   *oracle
	coverage map[Situation]int
	trace    *json.Encoder
	traced   int
}

type link struct{ from, to int }

// node is one member. Everything but the disk is lost in a crash.
type node struct {
	number int
	id     raft.MemberID
	disk   *disk

	up         bool
	life       uint64 // number of starts
	raft       *raft.Raft
	replica    *replica.Replica
	machine    *register
	inbox      []func()
	turnQueued bool
	busyUntil  time.Duration
	suspended  time.Duration // how long its clock has stood still
	lastOp     diskOp
	// Messages sent to the member between these times are slow.
	slowSince, slowUntil time.Duration
	diskFails            bool // the next disk operation returns an error
	diskFailed           bool // one has, since the last power loss
	damaged              bool // something it had synced has changed
	removed              bool // it has stopped for good

	// What the current turn has done so far.
	sentAppends, savedEntries bool
	votedIn                   uint64 // last term it granted a vote in

	last      raft.Status // after the previous turn
	committed uint64      // highest index shown to the oracle
}

// Run executes a plan. If trace is not nil it receives one JSON object per event.
func Run(p Plan, trace io.Writer) Result {
	w := &world{
		plan:    p,
		fired:   make([]bool, len(p.Faults)),
		skipped: make([]int, len(p.Faults)),
		cuts:    map[link]int{}, sent: map[link]uint64{},
		coverage: map[Situation]int{},
	}
	if trace != nil {
		w.trace = json.NewEncoder(trace)
		w.record("plan", nil, p)
	}
	w.oracle = newOracle(w)
	for i := range p.Members {
		n := &node{number: i, id: raft.MemberID(i + 1), disk: newDisk()}
		n.disk.before = func(op diskOp, name string) error { return w.beforeDisk(n, op, name) }
		n.disk.rand = random(p.Seed, 4, uint64(n.id), 0)
		n.disk.synced = func(name string, added []byte) { w.oracle.synced(n, name, added) }
		w.nodes = append(w.nodes, n)
	}
	for _, n := range w.nodes {
		w.start(n)
		w.tick(n)
	}
	for i, f := range p.Faults {
		if f.When == "" {
			w.after(f.At, func() { w.fire(i, w.nodes[f.Node]) })
		}
	}
	w.after(clientInterval, func() { w.runClient(&client{}) })
	w.after(clientInterval, w.runReader)

	for w.oracle.violation == nil && len(w.events) > 0 && w.events[0].at <= p.End {
		e := heap.Pop(&w.events).(event) //nolint:errcheck // the queue holds nothing else
		w.now = e.at
		e.do()
	}
	w.oracle.checkRecovered()
	return Result{Violation: w.oracle.violation, Coverage: w.coverage, Committed: len(w.oracle.committed)}
}

// start recovers a member from its disk. It may crash again while it does.
func (w *world) start(n *node) {
	n.life++
	w.guard(n, func() {
		o := store.Options{SegmentBytes: w.plan.SegmentBytes, ChunkBytes: w.plan.ChunkBytes}
		log, recovered, err := store.Open(n.disk, o)
		if errors.Is(err, store.ErrNew) {
			if err = store.Create(n.disk, o, w.genesis()); err == nil {
				log, recovered, err = store.Open(n.disk, o)
			}
		}
		if err != nil {
			w.stopAfter(n, err)
			return
		}
		if recovered.Torn {
			w.cover(TornBatch)
		}
		n.raft = raft.New(raft.Options{
			ID: n.id, Timing: timing, MaxAppendBytes: w.plan.MaxAppendBytes, ChunkBytes: w.plan.ChunkBytes,
			Rand: random(w.plan.Seed, 1, uint64(n.id), n.life),
		}, raft.State{HardState: recovered.HardState, Snapshot: recovered.Snapshot, Entries: recovered.Entries}, w.clock(n))
		n.machine = &register{}
		if recovered.Snapshot.State != nil {
			machine{w, n}.Restore(recovered.Snapshot.State)
		}
		n.replica = replica.New(replica.Options{CompactBytes: w.plan.CompactBytes, KeepEntries: w.plan.KeepEntries}, n.raft, log, transport{w, n}, machine{w, n})
		n.up = true
		n.last, n.committed = n.raft.Status(), n.raft.Status().CommitIndex
		w.oracle.recovered(n)
		w.record("start", n, n.last)
	})
}

// genesis is the snapshot from which every member starts.
func (w *world) genesis() raft.Snapshot {
	s := raft.Snapshot{LastIncludedIndex: firstIndex - 1}
	for i := range w.plan.Members {
		s.Configuration.Members = append(s.Configuration.Members, raft.Member{ID: raft.MemberID(i + 1)})
	}
	return s
}

// firstIndex is the first index after the genesis snapshot.
const firstIndex = 2

// clock returns the time on a member's own clock.
func (w *world) clock(n *node) time.Duration {
	return (w.now - n.suspended) * time.Duration(w.plan.ClockRates[n.number]) / 1000
}

func (w *world) tick(n *node) {
	w.wake(n)
	w.after(tickInterval, func() { w.tick(n) })
}

// wake queues a turn. Inputs that arrive before it starts share it.
func (w *world) wake(n *node) {
	if !n.up || n.turnQueued {
		return
	}
	n.turnQueued = true
	life := n.life
	w.after(max(0, n.busyUntil-w.now), func() {
		if n.up && n.life == life {
			w.turn(n)
		}
	})
}

func (w *world) turn(n *node) {
	if n.busyUntil > w.now { // stalled after the turn was queued
		n.turnQueued = false
		w.wake(n)
		return
	}
	n.turnQueued, n.sentAppends, n.savedEntries, n.votedIn = false, false, false, 0
	inbox := n.inbox
	n.inbox = nil
	w.guard(n, func() {
		for _, input := range inbox {
			input()
		}
		if err := n.replica.EndTurn(w.clock(n)); err != nil {
			w.stopAfter(n, err)
			return
		}
		w.oracle.observe(n)
	})
}

// stopAfter stops a member that has returned an error. After a failed operation it
// starts again, but damage does not go away.
func (w *world) stopAfter(n *node, err error) {
	switch {
	case errors.Is(err, errDisk):
		w.cover(DiskFailed)
		w.stop(n, Fault{Kind: ProcessCrash, For: time.Second})
	case errors.Is(err, store.ErrDamaged) && n.damaged:
		w.cover(DamageFound)
		w.record("removed", n, err.Error())
		n.removed = true
	default:
		w.oracle.fail(checkStops, "member %d: %v", n.id, err)
	}
}

// crash unwinds the turn of the running member.
type crash struct{ fault Fault }

// guard runs a member's code and handles a crash in the middle of it.
func (w *world) guard(n *node, code func()) {
	w.running = n
	defer func() {
		w.running = nil
		switch r := recover().(type) {
		case nil:
		case crash:
			w.stop(n, r.fault)
		default:
			w.oracle.fail("no panic", "member %d: %v", n.id, r)
		}
	}()
	code()
}

func (w *world) stop(n *node, f Fault) {
	n.up, n.turnQueued, n.inbox, n.busyUntil, n.diskFails = false, false, nil, 0, false
	if f.Kind == PowerLoss {
		if n.diskFailed {
			w.cover(PowerLossAfterError)
			n.diskFailed = false
		}
		n.disk.losePower(random(w.plan.Seed, 2, uint64(n.id), n.life))
	}
	if f.Kind == Damage {
		n.damaged = true
		n.disk.damage(random(w.plan.Seed, 5, uint64(n.id), n.life))
	}
	w.record("crash", n, f.Kind)
	if !slices.ContainsFunc(w.nodes, func(n *node) bool { return n.up }) {
		w.cover(AllDown)
	}
	w.after(min(f.For, max(0, w.plan.FaultsEnd-w.now)), func() { w.start(n) })
}

// reach reports that the running member is in a situation and triggers the faults
// that wait for it.
func (w *world) reach(n *node, s Situation) {
	if !slices.Contains(crashPoints, s) {
		w.cover(s)
	}
	for i, f := range w.plan.Faults {
		if f.When != s || w.fired[i] || w.now < f.At {
			continue
		}
		if w.skipped[i]++; w.skipped[i] > f.Skip {
			w.fire(i, n)
			return
		}
	}
}

func (w *world) cover(s Situation) { w.coverage[s]++ }

func (w *world) fire(i int, n *node) {
	f := w.plan.Faults[i]
	if w.fired[i] || w.now >= w.plan.FaultsEnd {
		return
	}
	w.fired[i] = true
	if !n.up && w.running != n {
		return // Already down.
	}
	w.record("fault", n, f)
	switch f.Kind {
	case ProcessCrash, PowerLoss:
		if slices.Contains(crashPoints, f.When) {
			w.cover(f.When)
		}
		if w.running == n {
			panic(crash{f})
		}
		w.stop(n, f)
	case DiskFails:
		n.diskFails = true
	case Damage:
		w.stop(n, f)
	case Cut:
		w.cut(n, f, 1)
		w.after(f.For, func() { w.cut(n, f, -1) })
	case Slow:
		n.slowSince, n.slowUntil = w.now, w.now+f.For
	case Stall, Suspend:
		from := max(n.busyUntil, w.now)
		n.busyUntil = max(from, w.now+f.For)
		if f.Kind == Suspend {
			n.suspended += n.busyUntil - from
		}
	default:
		panic(fmt.Sprintf("sim: unknown fault %q", f.Kind))
	}
}

func (w *world) cut(n *node, f Fault, change int) {
	for _, peer := range f.Peers {
		if f.Outbound {
			w.cuts[link{n.number, peer}] += change
		}
		if f.Inbound {
			w.cuts[link{peer, n.number}] += change
		}
	}
}

var errDisk = errors.New("input/output error")

// beforeDisk decides whether a member crashes before a disk operation, or whether the
// operation fails.
func (w *world) beforeDisk(n *node, op diskOp, name string) error {
	w.record(string(op), n, name)
	switch {
	case !n.up && op == opSync:
		w.reach(n, CopyNotSynced)
	case !n.up && op == opRename:
		w.reach(n, CopyNotRenamed)
	case !n.up && op == opSyncDir:
		w.reach(n, CopyNotDurable)
	case !n.up:
	case op == opSync && name == "snapshot.tmp":
		w.reach(n, SaveNotSynced)
	case op == opRename && name == "snapshot.tmp":
		w.reach(n, SaveNotRenamed)
	case op == opSync && name == "incoming.tmp":
		w.reach(n, InstallNotSynced)
	case op == opRename && name == "incoming.tmp":
		w.reach(n, InstallNotRenamed)
	case op == opSyncDir && n.lastOp == opRename:
		w.reach(n, SnapshotNotDurable)
	case op == opRemove:
		w.reach(n, SegmentNotRemoved)
	case op == opSyncDir:
		w.reach(n, SegmentNotDurable)
	case op == opWrite && n.sentAppends:
		w.reach(n, AppendSentNotSynced)
	case op == opFinish:
		w.reach(n, HalfWritten)
	case op == opSync:
		w.reach(n, WrittenNotSynced)
	}
	n.lastOp = op
	n.busyUntil = max(n.busyUntil, w.now+syncTime)
	if n.diskFails {
		n.diskFails, n.diskFailed = false, true
		w.record("error", n, name)
		return fmt.Errorf("%s %s: %w", op, name, errDisk)
	}
	return nil
}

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
	case raft.PreVote, raft.RequestVote, raft.InstallSnapshot, raft.InstallSnapshotReply, raft.StaleTerm:
	}
	w.oracle.sending(n, m)
	w.record("send", n, m)

	l := link{n.number, int(m.To) - 1}
	w.sent[l]++
	delays := w.travel(random(w.plan.Seed, 3, uint64(l.from*w.plan.Members+l.to), w.sent[l]))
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
			to.replica.Receive(w.clock(to), m)
		})
		w.wake(to)
	})
}

// client proposes commands to one member, and moves on to the next when it has not
// had an acknowledgement for a while.
type client struct {
	number   int // of the next command
	target   int
	patience time.Duration // when to try the next member
}

const clientPatience = 300 * time.Millisecond

func (w *world) runClient(c *client) {
	if w.now >= c.patience {
		c.target = (c.target + 1) % len(w.nodes)
		c.patience = w.now + clientPatience
	}
	command := fmt.Sprintf("command %d", c.number)
	c.number++
	if n := w.nodes[c.target]; n.up {
		n.inbox = append(n.inbox, func() {
			n.replica.Propose([]byte(command), func(_ []byte, err error) {
				switch err {
				case nil:
					c.patience = w.now + clientPatience
					w.record("acknowledge", n, command)
					w.oracle.acknowledged(command)
				case replica.ErrUnknown:
					w.cover(OutcomeUnknown)
				}
			})
		})
		w.wake(n)
	}
	w.after(clientInterval, func() { w.runClient(c) })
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

// register is a state machine that stores the last command. Its digest covers all.
type register struct {
	Digest uint64
	Index  uint64 // of the last command
	Last   []byte
	// Padding makes a snapshot longer than a small chunk.
	Padding []byte
}

type machine struct {
	w *world
	n *node
}

func (m machine) Apply(index uint64, command []byte) []byte {
	r := m.n.machine
	result := r.Last
	r.Last, r.Index = command, index
	r.Digest = hash(r.Digest, command)
	m.w.oracle.applied(m.n, index, r.Digest)
	return result
}

func (m machine) Snapshot() []byte {
	r := *m.n.machine
	r.Padding = make([]byte, 3000)
	state, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	return state
}

func (m machine) Restore(state []byte) {
	r := m.n.machine
	*r = register{}
	if err := json.Unmarshal(state, r); err != nil {
		m.w.oracle.fail(checkSameState, "member %d restores an unreadable state: %v", m.n.id, err)
		return
	}
	if r.Index > 0 {
		m.w.oracle.restored(m.n, r.Index, r.Digest)
	}
}

// record writes one line of the trace.
func (w *world) record(kind string, n *node, data any) {
	if w.trace == nil {
		return
	}
	e := struct {
		N    int           `json:"n"`
		T    time.Duration `json:"t"`
		Node raft.MemberID `json:"node,omitempty"`
		Kind string        `json:"kind"`
		Data any           `json:"data,omitempty"`
	}{N: w.traced, T: w.now, Kind: kind, Data: data}
	if n != nil {
		e.Node = n.id
	}
	if m, ok := data.(raft.Message); ok {
		e.Data = struct {
			Type string
			raft.Message
		}{fmt.Sprintf("%T", m.Body)[len("raft."):], m}
	}
	w.traced++
	if err := w.trace.Encode(e); err != nil {
		panic(fmt.Sprintf("sim: writing trace: %v", err))
	}
}

type event struct {
	at  time.Duration
	seq uint64
	do  func()
}

// eventQueue is a heap ordered by time, then by age.
type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	return cmp.Or(cmp.Compare(q[i].at, q[j].at), cmp.Compare(q[i].seq, q[j].seq)) < 0
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) } //nolint:errcheck // only after pushes
func (q *eventQueue) Pop() any {
	old := *q
	last := old[len(old)-1]
	*q = old[:len(old)-1]
	return last
}

func (w *world) after(d time.Duration, do func()) {
	w.queued++
	heap.Push(&w.events, event{w.now + d, w.queued, do})
}

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K { return slices.Sorted(maps.Keys(m)) }
