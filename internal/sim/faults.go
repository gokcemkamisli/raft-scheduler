package sim

import (
	"errors"
	"fmt"
	"slices"
)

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
