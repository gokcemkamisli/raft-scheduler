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
	"slices"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/service"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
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
	History   []Operation
	Applied   []Applied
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
	operator operator
	coverage map[Situation]int
	history  []*Operation
	trace    *json.Encoder
	traced   int
}

// node is one member. Everything but the disk is lost in a crash.
type node struct {
	number int
	id     raft.MemberID
	disk   *disk

	up         bool
	life       uint64 // number of starts
	raft       *raft.Raft
	replica    *replica.Replica
	sessions   *session.Sessions
	scheduler  *sched.Scheduler
	service    *service.Service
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
	dead                 bool // it has stopped for good

	// What the current turn has done so far.
	sentAppends, savedEntries bool
	votedIn                   uint64 // last term it granted a vote in

	last      raft.Status   // after the previous turn
	committed uint64        // highest index shown to the oracle
	caughtUp  time.Duration // when it last had almost all committed entries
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
	for i := range p.nodes() {
		n := &node{number: i, id: raft.MemberID(i + 1), disk: newDisk()}
		n.disk.before = func(op diskOp, name string) error { return w.beforeDisk(n, op, name) }
		n.disk.rand = random(p.Seed, forFailedSyncs, uint64(n.id), 0)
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
	w.startUsers()
	w.after(clientInterval, w.runReader)
	w.after(operatorInterval, w.runOperator)

	for w.oracle.violation == nil && len(w.events) > 0 && w.events[0].at <= p.End {
		e := heap.Pop(&w.events).(event) //nolint:errcheck // the queue holds nothing else
		w.now = e.at
		e.do()
	}
	w.oracle.checkRecovered()
	return Result{Violation: w.oracle.violation, Coverage: w.coverage, Committed: len(w.oracle.committed), History: w.answered(), Applied: w.oracle.ledger.ran}
}

// start recovers a member from its disk. It may crash again while it does.
func (w *world) start(n *node) {
	n.life++
	w.guard(n, func() {
		n.scheduler = sched.New(w.plan.schedulerSettings())
		n.sessions = session.New(sessionSettings(), n.scheduler)
		o := store.Options{SegmentBytes: w.plan.SegmentBytes, ChunkBytes: w.plan.ChunkBytes}
		log, recovered, err := store.Open(n.disk, o)
		if errors.Is(err, store.ErrNew) {
			genesis := w.genesis(n)
			w.oracle.encoded(n, firstIndex-1, genesis.State)
			if err = store.Create(n.disk, o, genesis); err == nil {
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
			Rand: random(w.plan.Seed, forElections, uint64(n.id), n.life),
		}, raft.State{HardState: recovered.HardState, Snapshot: recovered.Snapshot, Entries: recovered.Entries}, w.clock(n))
		machine{w, n}.Restore(recovered.Snapshot.State)
		n.replica = replica.New(replica.Options{CompactBytes: w.plan.CompactBytes, KeepEntries: w.plan.KeepEntries}, n.raft, log, transport{w, n}, machine{w, n})
		n.service = service.New(n.replica, n.sessions, n.scheduler, pollTime)
		n.up = true
		n.last, n.committed = n.raft.Status(), n.raft.Status().CommitIndex
		w.oracle.recovered(n)
		w.record("start", n, n.last)
	})
}

// genesis is the snapshot from which a member starts. It has a state like any other,
// because a leader may send it. A spare member knows no cluster yet.
func (w *world) genesis(n *node) raft.Snapshot {
	s := raft.Snapshot{State: n.sessions.Snapshot()}
	if n.number >= w.plan.Members {
		return s
	}
	s.LastIncludedIndex = firstIndex - 1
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
		if err := n.service.EndTurn(w.clock(n)); err != nil {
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
		w.record("dead", n, err.Error())
		n.dead = true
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
			w.oracle.fail(checkNoPanic, "member %d: %v", n.id, r)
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
		n.disk.losePower(random(w.plan.Seed, forPowerLoss, uint64(n.id), n.life))
	}
	if f.Kind == Damage {
		n.damaged = true
		n.disk.damage(random(w.plan.Seed, forDamage, uint64(n.id), n.life))
	}
	w.record("crash", n, f.Kind)
	if !slices.ContainsFunc(w.nodes, func(n *node) bool { return n.up }) {
		w.cover(AllDown)
	}
	w.after(min(f.For, max(0, w.plan.FaultsEnd-w.now)), func() { w.start(n) })
}

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K { return slices.Sorted(maps.Keys(m)) }
