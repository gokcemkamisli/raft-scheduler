package sim

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

// history is what a script has stored, with its last step done and not done.
type history struct {
	hardStates [2]raft.HardState
	logs       [2][]raft.Entry
	states     map[uint64]string // of the snapshots that may be the current one
}

func (h *history) begin(hs raft.HardState, log []raft.Entry) {
	h.hardStates[1], h.logs[1] = hs, log
}

func (h *history) done() { h.hardStates[0], h.logs[0] = h.hardStates[1], h.logs[1] }

var tiny = store.Options{SegmentBytes: 5000, ChunkBytes: 3}

func genesis() raft.Snapshot {
	return raft.Snapshot{LastIncludedIndex: 1, Configuration: raft.Configuration{Members: []raft.Member{{ID: 1}}}}
}

func openOrCreate(d *disk) (*store.Store, store.Recovered, error) {
	s, r, err := store.Open(d, tiny)
	if !errors.Is(err, store.ErrNew) {
		return s, r, err
	}
	if err := store.Create(d, tiny, genesis(), []byte("genesis")); err != nil {
		return nil, store.Recovered{}, err
	}
	return store.Open(d, tiny)
}

// script uses everything the store can do: new segments, replaced entries, and saves
// that are abandoned, interrupted by appends, and complete.
func script(d *disk, h *history) error {
	s, _, err := openOrCreate(d)
	if err != nil {
		return err
	}
	write := func(term, from uint64, n int) error {
		log := h.logs[0][: from-2 : from-2]
		first := len(log)
		for i := range n {
			log = append(log, raft.Entry{Index: from + uint64(i), Term: term, Data: fmt.Append(nil, term)})
		}
		h.begin(raft.HardState{CurrentTerm: term, VotedFor: raft.MemberID(term%2 + 1)}, log)
		if err := s.Append(h.hardStates[1], log[first:]); err != nil {
			return err
		}
		h.done()
		return nil
	}
	save := func(index, firstKept uint64) error {
		snapshot := genesis()
		snapshot.LastIncludedIndex, snapshot.LastIncludedTerm = index, h.logs[0][index-2].Term
		h.states[index] = fmt.Sprint("state at ", index)
		return s.BeginSave(snapshot, []byte(h.states[index]), firstKept)
	}
	for _, step := range []func() error{
		func() error { return write(1, 2, 3) },
		func() error { return write(2, 3, 4) }, // replaces 3 and 4
		func() error { return write(3, 7, 0) }, // only a vote
		func() error { return write(3, 7, 2) },
		func() error { return save(3, 2) },
		s.ContinueSave,
		func() error { return save(5, 4) },
		s.ContinueSave,
		func() error { return write(4, 8, 2) }, // replaces 8 during the save
		s.ContinueSave,
	} {
		if err := step(); err != nil {
			return err
		}
	}
	for s.Saving() {
		if err := s.ContinueSave(); err != nil {
			return err
		}
	}
	return write(5, 10, 1)
}

// crashBefore runs code and stops it before operation n. It reports whether the code
// got that far.
func crashBefore(d *disk, n int, code func() error) (crashed bool, err error) {
	d.before = func(diskOp, string) error {
		if n--; n < 0 {
			panic(crash{})
		}
		return nil
	}
	defer func() {
		d.before = noCrash
		if r := recover(); r != nil {
			if _, ok := r.(crash); !ok {
				panic(r)
			}
			crashed = true
		}
	}()
	return false, code()
}

func (h *history) check(r store.Recovered) error {
	last := r.Snapshot.LastIncludedIndex
	if want := h.states[last]; string(r.State) != want {
		return fmt.Errorf("state at %d = %q, want %q", last, r.State, want)
	}
	for i, log := range h.logs {
		if int(last)-1 > len(log) || r.HardState != h.hardStates[i] {
			continue
		}
		first := last + 1
		if len(r.Entries) > 0 {
			first = r.Entries[0].Index
		}
		if cmp.Equal(log[first-2:], r.Entries, cmpopts.EquateEmpty()) {
			return nil
		}
	}
	return fmt.Errorf("recovered %+v and %v, want %+v", r.HardState, r.Entries, h)
}

// A crash before every operation of the script, and another one before every operation
// of the recovery from it, must leave the last completed step or the one in progress.
func TestStoreSurvivesACrashAtEveryOperation(t *testing.T) {
	cases := 0
	for _, powerLoss := range []bool{false, true} {
		for seed := range uint64(6) {
			for first := 0; ; first++ {
				finished := false
				for second := 0; ; second++ {
					d, h := newTestDisk(), &history{states: map[uint64]string{1: "genesis"}}
					fail := func(k uint64) {
						if powerLoss {
							d.losePower(random(seed, uint64(first), uint64(second), k))
						}
					}
					crashed, err := crashBefore(d, first, func() error { return script(d, h) })
					if err != nil {
						t.Fatalf("seed %d, crash %d: %v", seed, first, err)
					}
					fail(0)
					again, err := crashBefore(d, second, func() error { _, _, err := openOrCreate(d); return err })
					if err != nil {
						t.Fatalf("power loss %t, seed %d, crash %d: %v", powerLoss, seed, first, err)
					}
					fail(1)
					_, r, err := openOrCreate(d)
					if err == nil {
						err = h.check(r)
					}
					if err != nil {
						t.Fatalf("power loss %t, seed %d, crashes %d and %d: %v", powerLoss, seed, first, second, err)
					}
					cases++
					finished = !crashed
					if !again {
						break
					}
				}
				if finished {
					break
				}
			}
		}
	}
	t.Logf("%d combinations of crashes", cases)
}
