package sim

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

type stored struct {
	hardState raft.HardState
	log       []raft.Entry
}

type history struct {
	possible []stored          // the last completed step first, then the one in progress
	states   map[uint64]string // of the snapshots that may be the current one
}

func (h *history) begin(steps ...stored) { h.possible = append(h.possible, steps...) }
func (h *history) done()                 { h.possible = h.possible[len(h.possible)-1:] }

var tiny = store.Options{SegmentBytes: 5000, ChunkBytes: 3}

func genesis() raft.Snapshot {
	return raft.Snapshot{State: []byte("genesis"), LastIncludedIndex: 1, Configuration: raft.Configuration{Members: []raft.Member{{ID: 1}}}}
}

func openOrCreate(d *disk) (*store.Store, store.Recovered, error) {
	s, r, err := store.Open(d, tiny)
	if !errors.Is(err, store.ErrNew) {
		return s, r, err
	}
	if err := store.Create(d, tiny, genesis()); err != nil {
		return nil, store.Recovered{}, err
	}
	return store.Open(d, tiny)
}

// script uses new segments, replaced entries, and saves that are abandoned, interrupted and
// complete.
func script(d *disk, h *history) error {
	s, _, err := openOrCreate(d)
	if err != nil {
		return err
	}
	write := func(term, from uint64, n int) error {
		log := h.possible[0].log[: from-2 : from-2]
		first := len(log)
		for i := range n {
			log = append(log, raft.Entry{Index: from + uint64(i), Term: term, Data: fmt.Append(nil, term)})
		}
		hs := raft.HardState{CurrentTerm: term, VotedFor: raft.MemberID(term%2 + 1)}
		h.begin(stored{hs, log})
		if err := s.Append(hs, log[first:]); err != nil {
			return err
		}
		h.done()
		return nil
	}
	save := func(index, firstKept uint64) error {
		snapshot := genesis()
		snapshot.LastIncludedIndex, snapshot.LastIncludedTerm = index, h.possible[0].log[index-2].Term
		h.states[index] = fmt.Sprint("state at ", index)
		snapshot.State = []byte(h.states[index])
		return s.BeginSave(snapshot, firstKept)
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
	if err := write(5, 10, 1); err != nil {
		return err
	}
	h.states[20] = "state at 20"
	installed := raft.Snapshot{LastIncludedIndex: 20, LastIncludedTerm: 6, Configuration: genesis().Configuration, State: []byte(h.states[20])}
	if err := save(9, 9); err != nil { // The installation abandons this save.
		return err
	}
	hs := raft.HardState{CurrentTerm: 6}
	h.begin(stored{hs, h.possible[0].log}, stored{hs, nil}) // The term comes first.
	if err := s.Install(hs, installed); err != nil {
		return err
	}
	h.done()
	log := []raft.Entry{{Index: 21, Term: 6}}
	h.begin(stored{hs, log})
	if err := s.Append(hs, log); err != nil {
		return err
	}
	h.done()
	return nil
}

// crashBefore reports whether the code got as far as operation n.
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
	if want := h.states[last]; string(r.Snapshot.State) != want {
		return fmt.Errorf("state at %d = %q, want %q", last, r.Snapshot.State, want)
	}
	for _, p := range h.possible {
		first := last + 1
		if len(r.Entries) > 0 {
			first = r.Entries[0].Index
		}
		want := slices.DeleteFunc(slices.Clone(p.log), func(e raft.Entry) bool { return e.Index < first })
		if r.HardState == p.hardState && cmp.Equal(want, r.Entries, cmpopts.EquateEmpty()) {
			return nil
		}
	}
	return fmt.Errorf("recovered a snapshot at %d, %+v and %v, want one of %+v", last, r.HardState, r.Entries, h.possible)
}

// Going on could give a file its final name although a step before that has failed.
func TestStoreDoesNothingAfterAFailedOperation(t *testing.T) {
	failed := errors.New("failed")
	for k := 0; ; k++ {
		d, h := newTestDisk(), &history{possible: []stored{{}}, states: map[uint64]string{1: "genesis"}}
		d.rand = random(0, forFailedSyncs, uint64(k), 0)
		count := 0
		d.before = func(op diskOp, name string) error {
			count++
			switch {
			case count == k+1:
				return failed
			case count > k+1:
				t.Errorf("operation %d failed, then the store went on with %v of %s", k, op, name)
			}
			return nil
		}
		err := script(d, h)
		if count <= k {
			return
		}
		if !errors.Is(err, failed) {
			t.Errorf("operation %d failed, but the store returned %v", k, err)
		}
	}
}

// The page cache may hold what the disk does not, and a restarted member must not depend on
// that.
func TestStoreSurvivesAFailedOperationAndALaterPowerLoss(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			for k, more := 0, true; more; k++ {
				var err error
				if more, err = failThenLosePower(k, seed); err != nil {
					t.Fatalf("operation %d fails: %v", k, err)
				}
			}
		})
	}
}

// failThenLosePower reports whether the script got as far as operation k.
func failThenLosePower(k int, seed uint64) (reached bool, err error) {
	d := newTestDisk()
	d.rand = random(seed, forFailedSyncs, uint64(k), 0)
	h := &history{possible: []stored{{}}, states: map[uint64]string{1: "genesis"}}
	failed := errors.New("failed")
	count := 0
	d.before = func(diskOp, string) error {
		if count++; count == k+1 {
			return failed
		}
		return nil
	}
	err = script(d, h)
	d.before = noCrash
	if !errors.Is(err, failed) {
		return false, err
	}
	s, restarted, err := openOrCreate(d)
	if err != nil {
		return true, fmt.Errorf("restart: %w", err)
	}
	if err := h.check(restarted); err != nil {
		return true, fmt.Errorf("restart: %w", err)
	}
	hs := raft.HardState{CurrentTerm: 9}
	if err := s.Append(hs, nil); err != nil {
		return true, err
	}
	d.losePower(random(seed, forPowerLoss, uint64(k), 0))
	_, got, err := openOrCreate(d)
	if err != nil {
		return true, fmt.Errorf("after the power loss: %w", err)
	}
	want := restarted
	want.HardState, want.Batches, want.Torn = hs, got.Batches, false
	if diff := cmp.Diff(want, got, cmpopts.EquateEmpty()); diff != "" {
		return true, fmt.Errorf("state after the power loss (-want +got):\n%s", diff)
	}
	return true, nil
}

func TestRepeatedCreateSurvivesAPowerLoss(t *testing.T) {
	failed := errors.New("failed")
	for seed := range uint64(20) {
		for k, more := 0, true; more; k++ {
			d := newTestDisk()
			d.rand = random(seed, forFailedSyncs, uint64(k), 0)
			count := 0
			d.before = func(diskOp, string) error {
				if count++; count == k+1 {
					return failed
				}
				return nil
			}
			more = errors.Is(store.Create(d, tiny, genesis()), failed)
			d.before = noCrash
			if _, err := store.Load(d); errors.Is(err, store.ErrNew) {
				if err := store.Create(d, tiny, genesis()); err != nil {
					t.Fatal(err)
				}
				d.losePower(random(seed, forPowerLoss, uint64(k), 0))
				if _, err := store.Load(d); err != nil {
					t.Fatalf("seed %d, operation %d fails: after the second Create and a power loss: %v", seed, k, err)
				}
			}
		}
	}
}

func TestStoreSurvivesACrashAtEveryOperation(t *testing.T) {
	for _, powerLoss := range []bool{false, true} {
		for seed := range uint64(6) {
			t.Run(fmt.Sprintf("powerLoss=%t/seed=%d", powerLoss, seed), func(t *testing.T) {
				t.Parallel()
				cases := 0
				for first, more := 0, true; more; first++ {
					for second, again := 0, true; again; second++ {
						var err error
						more, again, err = crashTwice(first, second, seed, powerLoss)
						if err != nil {
							t.Fatalf("crashes before operations %d and %d: %v", first, second, err)
						}
						cases++
					}
				}
				t.Logf("%d combinations of crashes", cases)
			})
		}
	}
}

// crashTwice reports whether the script and the recovery got that far.
func crashTwice(first, second int, seed uint64, powerLoss bool) (inScript, inRecovery bool, err error) {
	d := newTestDisk()
	h := &history{possible: []stored{{}}, states: map[uint64]string{1: "genesis"}}
	stop := func(k uint64) {
		if powerLoss {
			d.losePower(random(seed, forPowerLoss, uint64(first*1000+second), k))
		}
	}
	if inScript, err = crashBefore(d, first, func() error { return script(d, h) }); err != nil {
		return false, false, fmt.Errorf("script: %w", err)
	}
	stop(0)
	open := func() error { _, _, err := openOrCreate(d); return err }
	if inRecovery, err = crashBefore(d, second, open); err != nil {
		return false, false, fmt.Errorf("first recovery: %w", err)
	}
	stop(1)
	_, r, err := openOrCreate(d)
	if err != nil {
		return false, false, fmt.Errorf("second recovery: %w", err)
	}
	return inScript, inRecovery, h.check(r)
}
