package replica

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

type recorder struct {
	store.FS
	events []string
}

func (r *recorder) note(s string) { r.events = append(r.events, s) }

func (r *recorder) Create(name string) (store.File, error) {
	f, err := r.FS.Create(name)
	return recordedFile{f, r}, err
}

type recordedFile struct {
	store.File
	r *recorder
}

func (f recordedFile) Sync() error {
	f.r.note("sync")
	return f.File.Sync()
}

func (r *recorder) Send(m raft.Message) {
	switch b := m.Body.(type) {
	case raft.AppendEntries:
		r.note("send entries")
	case raft.AppendEntriesReply:
		if b.Success {
			r.note("send success")
		}
	case raft.RequestVoteReply:
		r.note("send vote")
	case raft.PreVote, raft.PreVoteReply, raft.RequestVote, raft.InstallSnapshot, raft.InstallSnapshotReply, raft.StaleTerm, raft.TimeoutNow:
	}
}

func (r *recorder) Apply(_ uint64, command []byte) []byte {
	r.note("apply " + string(command))
	return []byte("result of " + string(command))
}

func (r *recorder) Snapshot() []byte { return []byte("state") }
func (r *recorder) Restore(b []byte) { r.note("restore " + string(b)) }

func newReplica(t *testing.T) (*Replica, *recorder) {
	t.Helper()
	rec := &recorder{FS: store.Dir(t.TempDir())}
	snapshot := raft.Snapshot{
		LastIncludedIndex: 1,
		Configuration:     raft.Configuration{Members: []raft.Member{{ID: 1}, {ID: 2}, {ID: 3}}},
	}
	options := store.Options{SegmentBytes: 1 << 20, ChunkBytes: 1 << 20}
	if err := store.Create(rec, options, snapshot); err != nil {
		t.Fatal(err)
	}
	log, _, err := store.Open(rec, options)
	if err != nil {
		t.Fatal(err)
	}
	core := raft.New(raft.Options{
		ID: 1, Timing: raft.Timing{ElectionTimeout: time.Second, HeartbeatInterval: time.Second / 10},
		MaxAppendBytes: 1 << 20, ChunkBytes: 1 << 20, Rand: rand.New(rand.NewPCG(1, 1)),
	}, raft.State{Snapshot: snapshot}, 0)
	rec.events = nil
	return New(Options{CompactBytes: 1 << 30}, core, log, rec, rec), rec
}

func endTurn(t *testing.T, r *Replica, now time.Duration) {
	t.Helper()
	if err := r.EndTurn(now); err != nil {
		t.Fatal(err)
	}
}

func lead(t *testing.T, r *Replica) {
	t.Helper()
	const now = 2 * time.Second
	endTurn(t, r, now)
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.PreVoteReply{VoteGranted: true}})
	endTurn(t, r, now)
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.RequestVoteReply{VoteGranted: true}})
	endTurn(t, r, now)
}

func TestFollowerSyncsBeforeItAnswersAndThenApplies(t *testing.T) {
	r, rec := newReplica(t)
	r.Receive(0, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntries{
		PrevLogIndex: 1, Entries: []raft.Entry{{Index: 2, Term: 1, Data: []byte("x")}}, LeaderCommit: 2,
	}})
	endTurn(t, r, 0)
	if want := []string{"sync", "send success", "apply x"}; !slices.Equal(rec.events, want) {
		t.Errorf("events = %q, want %q", rec.events, want)
	}
}

func TestLeaderSendsEntriesBeforeItsOwnSync(t *testing.T) {
	r, rec := newReplica(t)
	lead(t, r)
	rec.events = nil
	r.Propose([]byte("x"), func([]byte, error) {})
	endTurn(t, r, 2*time.Second)
	if want := []string{"send entries", "send entries", "sync"}; !slices.Equal(rec.events, want) {
		t.Errorf("events = %q, want %q", rec.events, want)
	}
}

func TestProposalGetsItsResult(t *testing.T) {
	r, _ := newReplica(t)
	lead(t, r)
	var result string
	r.Propose([]byte("x"), func(b []byte, err error) { result = string(b) })
	endTurn(t, r, 2*time.Second)
	r.Receive(2*time.Second, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntriesReply{Success: true, MatchIndex: 3}})
	endTurn(t, r, 2*time.Second)
	if want := "result of x"; result != want {
		t.Errorf("result = %q, want %q", result, want)
	}
}

func TestFollowerRefusesProposals(t *testing.T) {
	r, _ := newReplica(t)
	var got error
	r.Propose([]byte("x"), func(_ []byte, err error) { got = err })
	if !errors.Is(got, raft.ErrNotLeader) {
		t.Errorf("error = %v, want ErrNotLeader", got)
	}
}

func TestDeposedLeaderAnswersOpenProposals(t *testing.T) {
	r, _ := newReplica(t)
	lead(t, r)
	var got error
	r.Propose([]byte("x"), func(_ []byte, err error) { got = err })
	endTurn(t, r, 2*time.Second)
	r.Receive(2*time.Second, raft.Message{From: 3, To: 1, Term: 2, Body: raft.StaleTerm{}})
	endTurn(t, r, 2*time.Second)
	if !errors.Is(got, ErrUnknown) {
		t.Errorf("proposal of a deposed leader answered with %v, want ErrUnknown", got)
	}
}

// Another command can be committed at the same index in the very turn in which the leader is
// deposed.
func TestDeposedLeaderDoesNotConfirmAnotherCommand(t *testing.T) {
	r, rec := newReplica(t)
	lead(t, r)
	var got error
	calls := 0
	r.Propose([]byte("mine"), func(_ []byte, err error) { got = err; calls++ })
	endTurn(t, r, 2*time.Second)
	r.Receive(2*time.Second, raft.Message{From: 3, To: 1, Term: 2, Body: raft.AppendEntries{
		PrevLogIndex: 1, LeaderCommit: 3,
		Entries: []raft.Entry{{Index: 2, Term: 2, Kind: raft.EntryNoOp}, {Index: 3, Term: 2, Data: []byte("other")}},
	}})
	endTurn(t, r, 2*time.Second)
	if !slices.Contains(rec.events, "apply other") {
		t.Fatalf("events = %q, want the other command applied", rec.events)
	}
	if calls != 1 || !errors.Is(got, ErrUnknown) {
		t.Errorf("proposal answered %d times, last with %v; want once with ErrUnknown", calls, got)
	}
}

func TestReadIsAnsweredAfterEverythingBeforeItIsApplied(t *testing.T) {
	r, rec := newReplica(t)
	lead(t, r)
	const now = 2 * time.Second
	r.Propose([]byte("x"), func([]byte, error) {})
	endTurn(t, r, now)
	r.Read(func(err error) { rec.note(fmt.Sprintf("read: %v", err)) })
	endTurn(t, r, now)
	rec.events = nil
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntriesReply{Success: true, MatchIndex: 3}})
	endTurn(t, r, now)
	if want := []string{"apply x"}; !slices.Equal(rec.events, want) {
		t.Fatalf("events without proof of leadership = %q, want %q", rec.events, want)
	}
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntriesReply{Success: true, MatchIndex: 3, Round: 1}})
	endTurn(t, r, now)
	if want := []string{"apply x", "read: <nil>"}; !slices.Equal(rec.events, want) {
		t.Errorf("events = %q, want %q", rec.events, want)
	}
}

func TestCommittedEntriesAreAppliedBeforeReadsOfTheSameTurn(t *testing.T) {
	r, rec := newReplica(t)
	lead(t, r)
	const now = 2 * time.Second
	r.Propose([]byte("x"), func([]byte, error) {})
	r.Read(func(err error) { rec.note(fmt.Sprintf("read: %v", err)) })
	endTurn(t, r, now)
	rec.events = nil
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntriesReply{Success: true, MatchIndex: 3, Round: 1}})
	endTurn(t, r, now)
	if want := []string{"apply x", "read: <nil>"}; !slices.Equal(rec.events, want) {
		t.Errorf("events = %q, want %q", rec.events, want)
	}
}

func TestReadsWithoutLeadershipAreRefused(t *testing.T) {
	r, _ := newReplica(t)
	var got []error
	note := func(err error) { got = append(got, err) }
	r.Read(note)
	lead(t, r)
	r.Read(note)
	r.Read(note)
	endTurn(t, r, 2*time.Second)
	if len(got) != 1 {
		t.Fatalf("%d reads answered before the leader is deposed, want 1", len(got))
	}
	r.Receive(2*time.Second, raft.Message{From: 3, To: 1, Term: 2, Body: raft.StaleTerm{}})
	endTurn(t, r, 2*time.Second)
	if want := []error{raft.ErrNotLeader, raft.ErrNotLeader, raft.ErrNotLeader}; !slices.Equal(got, want) {
		t.Errorf("reads answered with %v, want %v", got, want)
	}
}

// They are acknowledged in the same turn, so they must be on the disk.
func TestEntriesRightBehindASnapshotAreStored(t *testing.T) {
	r, rec := newReplica(t)
	c := raft.Configuration{Members: []raft.Member{{ID: 1}, {ID: 2}, {ID: 3}}}
	r.Receive(0, raft.Message{From: 2, To: 1, Term: 1, Body: raft.InstallSnapshot{
		LastIncludedIndex: 8, LastIncludedTerm: 1, Configuration: c, Data: []byte("new state"), Done: true,
	}})
	r.Receive(0, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntries{
		PrevLogIndex: 8, PrevLogTerm: 1, Entries: []raft.Entry{{Index: 9, Term: 1, Data: []byte("x")}}, LeaderCommit: 9,
	}})
	endTurn(t, r, 0)
	if want := []string{"send success", "send success", "restore new state", "apply x"}; !slices.Equal(rec.events[len(rec.events)-len(want):], want) {
		t.Errorf("events = %q, want %q at the end", rec.events, want)
	}
	stored, err := store.Load(rec)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(stored.Entries); stored.Snapshot.LastIncludedIndex != 8 || n != 1 || stored.Entries[0].Index != 9 {
		t.Errorf("stored a snapshot at %d and entries %v, want 8 and entry 9", stored.Snapshot.LastIncludedIndex, stored.Entries)
	}
}

func TestChangeIsConfirmedWhenItIsCommitted(t *testing.T) {
	r, _ := newReplica(t)
	const now = 2 * time.Second
	var answers []error
	change := func() {
		r.Change(raft.Change{Kind: raft.Remove, ID: 3}, func(err error) { answers = append(answers, err) })
	}
	change()
	lead(t, r)
	change()
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntriesReply{Success: true, MatchIndex: 2}})
	endTurn(t, r, now)
	change()
	endTurn(t, r, now)
	if want := []error{raft.ErrNotLeader, raft.ErrNotReady}; !slices.Equal(answers, want) {
		t.Fatalf("answers before the commit = %v, want %v", answers, want)
	}
	r.Receive(now, raft.Message{From: 2, To: 1, Term: 1, Body: raft.AppendEntriesReply{Success: true, MatchIndex: 3}})
	endTurn(t, r, now)
	if len(answers) != 3 || answers[2] != nil {
		t.Errorf("answers after the commit = %v, want nil at the end", answers)
	}
}

func TestClientMayTryAgainAsSoonAsItHasAnAnswer(t *testing.T) {
	r, _ := newReplica(t)
	lead(t, r)
	answers := map[string]int{}
	r.Propose([]byte("a"), func([]byte, error) {
		if answers["proposal"]++; answers["proposal"] < 5 {
			r.Propose([]byte("a"), func([]byte, error) {})
		}
	})
	r.Read(func(error) {
		if answers["read"]++; answers["read"] < 5 {
			r.Read(func(error) {})
		}
	})
	endTurn(t, r, 2*time.Second)
	endTurn(t, r, time.Minute) // Nobody has answered for long, so it steps down.
	if answers["proposal"] != 1 || answers["read"] != 1 {
		t.Errorf("answers = %v, want one to each", answers)
	}
}

// A small command takes a whole page of the disk.
func TestSmallCommandsLeadToASnapshotBeforeTheyFillTheDisk(t *testing.T) {
	r, _ := newReplica(t)
	lead(t, r)
	r.CompactBytes = 10 * 4096
	for range 12 {
		r.Propose([]byte("x"), func([]byte, error) {})
		endTurn(t, r, 0)
	}
	if got := r.store.Unsaved(); got >= r.CompactBytes {
		t.Errorf("the log has grown by %d bytes without a snapshot", got)
	}
}
