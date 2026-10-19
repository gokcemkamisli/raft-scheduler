// Package timer measures the waits of a replicated state machine on the leader's clock. The
// state says how long a wait takes, but not since when, because clocks differ.
package timer

import (
	"container/heap"
	"slices"
	"time"
)

// Source names a wait exactly as it was when it began, so an outdated key is no longer armed.
type Source[K any] interface {
	Armed() []K
	// TakeNew returns the timers armed since the last call. Some may no longer be.
	TakeNew() []K
	// Duration returns false if the timer is not armed.
	Duration(K) (time.Duration, bool)
}

// retryInterval is for proposals that were refused, for example during a leadership transfer.
const retryInterval = time.Second

// Table starts all timers again on a new leader, so a timer can be late, but never early.
type Table[K any] struct {
	source  Source[K]
	leading bool
	waiting waitingHeap[K]
	limit   int // of waiting, before the timers that are no longer armed are removed
}

func NewTable[K any](s Source[K]) *Table[K] { return &Table[K]{source: s} }

// Due must be called at the start of each turn, by followers too. The leader proposes the
// result.
func (t *Table[K]) Due(now time.Duration, leading bool) (due []K) {
	begun := t.source.TakeNew() // Followers drop them, or the source would collect them forever.
	switch {
	case !leading:
		t.leading, t.waiting = false, nil
		return nil
	case !t.leading:
		t.leading = true
		begun = t.source.Armed()
	}
	for _, key := range begun {
		if d, armed := t.source.Duration(key); armed {
			heap.Push(&t.waiting, waiting[K]{key, now + d})
		}
	}
	// Most timers are disarmed long before their time and would fill the memory.
	if len(t.waiting) > t.limit {
		t.waiting = slices.DeleteFunc(t.waiting, func(w waiting[K]) bool {
			_, armed := t.source.Duration(w.key)
			return !armed
		})
		heap.Init(&t.waiting)
		t.limit = 2*len(t.waiting) + 100
	}
	for len(t.waiting) > 0 && t.waiting[0].deadline <= now {
		first := &t.waiting[0]
		if _, armed := t.source.Duration(first.key); !armed {
			heap.Pop(&t.waiting)
			continue
		}
		due = append(due, first.key)
		first.deadline = now + retryInterval
		heap.Fix(&t.waiting, 0)
	}
	return due
}

type waiting[K any] struct {
	key      K
	deadline time.Duration
}

type waitingHeap[K any] []waiting[K]

func (h waitingHeap[K]) Len() int           { return len(h) }
func (h waitingHeap[K]) Less(i, j int) bool { return h[i].deadline < h[j].deadline }
func (h waitingHeap[K]) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *waitingHeap[K]) Push(x any)        { *h = append(*h, x.(waiting[K])) } //nolint:errcheck // only from Due
func (h *waitingHeap[K]) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}
