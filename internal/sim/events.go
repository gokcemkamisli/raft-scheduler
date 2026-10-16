package sim

import (
	"cmp"
	"container/heap"
	"time"
)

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
