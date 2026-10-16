package raft

import (
	"slices"
	"testing"
)

// mustRead begins a read and hands out the messages that it causes.
func mustRead(t *testing.T, r *Raft) (ReadID, []Message) {
	t.Helper()
	id, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	out, _ := r.Output()
	if len(out.Reads) > 0 {
		t.Fatalf("reads %v were confirmed without an answer from another member", out.Reads)
	}
	return id, append(out.Appends, out.Messages...)
}

// confirmed handles the outputs of r and returns the reads that may be answered.
func confirmed(r *Raft) (ids []ReadID) {
	for out, ok := r.Output(); ok; out, ok = r.Output() {
		if out.MustPersist {
			r.Persisted()
		}
		ids = append(ids, out.Reads...)
	}
	return ids
}

// leaderOfTerm1 has committed its no-op at index 2.
func leaderOfTerm1(t *testing.T) *Raft {
	t.Helper()
	r := newMember(1, 3, HardState{})
	elect(t, r)
	r.Step(r.now, success(2, 0))
	drain(r)
	if r.commitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2", r.commitIndex)
	}
	return r
}

func success(matchIndex, round uint64) Message {
	return Message{From: 2, To: 1, Term: 1, Body: AppendEntriesReply{
		Success: true, MatchIndex: matchIndex, PrevLogIndex: matchIndex, Round: round,
	}}
}

// The answer to an older round may have been sent before another member was elected.
func TestAnswerToAnOlderRoundConfirmsNoRead(t *testing.T) {
	r := leaderOfTerm1(t)
	first, _ := mustRead(t, r)
	second, sent := mustRead(t, r)
	rounds := bodies[AppendEntries](sent)
	if len(rounds) != 2 || rounds[0].Round != 2 {
		t.Fatalf("the second read sent %+v, want round 2 to both followers", rounds)
	}
	r.Step(r.now, success(2, 0))
	if got := confirmed(r); len(got) > 0 {
		t.Errorf("round 0 confirmed %v", got)
	}
	r.Step(r.now, success(2, 1))
	if got, want := confirmed(r), []ReadID{first}; !slices.Equal(got, want) {
		t.Errorf("round 1 confirmed %v, want %v", got, want)
	}
	r.Step(r.now, success(2, 2))
	if got, want := confirmed(r), []ReadID{second}; !slices.Equal(got, want) {
		t.Errorf("round 2 confirmed %v, want %v", got, want)
	}
}

func TestReadsBeforeOneOutputShareARound(t *testing.T) {
	r := leaderOfTerm1(t)
	first, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	second, sent := mustRead(t, r)
	if got := bodies[AppendEntries](sent); len(got) != 2 {
		t.Errorf("two reads sent %d messages, want one to each follower", len(got))
	}
	r.Step(r.now, success(2, 1))
	if got, want := confirmed(r), []ReadID{first, second}; !slices.Equal(got, want) {
		t.Errorf("confirmed %v, want %v", got, want)
	}
}

// Until then the leader may not know what earlier leaders have committed.
func TestReadWaitsForAnEntryOfTheLeadersTerm(t *testing.T) {
	r := newMember(1, 3, HardState{})
	elect(t, r)
	drain(r)
	id, _ := mustRead(t, r)
	r.Step(r.now, Message{From: 2, To: 1, Term: 1, Body: AppendEntriesReply{PrevLogIndex: 1, ConflictIndex: 1, Round: 1}})
	if got := confirmed(r); len(got) > 0 {
		t.Errorf("%v confirmed before the no-op was committed", got)
	}
	r.Step(r.now, success(2, 1))
	if got, want := confirmed(r), []ReadID{id}; !slices.Equal(got, want) {
		t.Errorf("confirmed %v, want %v", got, want)
	}
}

func TestHeartbeatRepeatsALostRound(t *testing.T) {
	r := leaderOfTerm1(t)
	mustRead(t, r)
	r.Tick(r.heartbeatDeadline)
	sent, _ := drain(r)
	if got := bodies[AppendEntries](sent); len(got) != 2 || got[0].Round != 1 {
		t.Errorf("heartbeats = %+v, want round 1 to both followers", got)
	}
}

func TestReadIsLostWithTheLeadership(t *testing.T) {
	r := leaderOfTerm1(t)
	mustRead(t, r)
	r.Step(r.now, Message{From: 3, To: 1, Term: 2, Body: StaleTerm{}})
	if _, err := r.Read(); err == nil {
		t.Error("a follower accepted a read")
	}
	drain(r)
	elect(t, r)
	term := r.hardState.CurrentTerm
	last := r.log.last().Index
	r.Step(r.now, Message{From: 2, To: 1, Term: term, Body: AppendEntriesReply{Success: true, MatchIndex: last, PrevLogIndex: last, Round: 9}})
	if got := confirmed(r); len(got) > 0 {
		t.Errorf("%v confirmed in a later term", got)
	}
}

func TestEveryAnswerRepeatsTheRound(t *testing.T) {
	old := snapshot(1, 0, "old")
	tests := []struct {
		name string
		body Body
	}{
		{"entries fit", AppendEntries{PrevLogIndex: 1, Round: 7}},
		{"entries do not fit", AppendEntries{PrevLogIndex: 5, PrevLogTerm: 1, Round: 7}},
		{"known snapshot", InstallSnapshot{LastIncludedIndex: old.LastIncludedIndex, Done: true, Round: 7}},
		{"part of a snapshot", InstallSnapshot{LastIncludedIndex: 5, Data: []byte("abc"), Round: 7}},
		{"last part of a snapshot", InstallSnapshot{
			LastIncludedIndex: 5, LastIncludedTerm: 1, Configuration: old.Configuration, Done: true, Round: 7,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newMember(1, 3, HardState{CurrentTerm: 1})
			r.Step(0, Message{From: 2, To: 1, Term: 1, Body: tt.body})
			sent, _ := drain(r)
			var rounds []uint64
			for _, b := range bodies[AppendEntriesReply](sent) {
				rounds = append(rounds, b.Round)
			}
			for _, b := range bodies[InstallSnapshotReply](sent) {
				rounds = append(rounds, b.Round)
			}
			if !slices.Equal(rounds, []uint64{7}) {
				t.Errorf("answers carry rounds %v, want [7]", rounds)
			}
		})
	}
}

func TestSnapshotAnswerConfirmsARead(t *testing.T) {
	r := New(newMember(1, 3, HardState{}).Options, State{Snapshot: snapshot(8, 0, "abcdef")}, 0)
	elect(t, r)
	r.Step(r.now, Message{From: 2, To: 1, Term: 1, Body: AppendEntriesReply{Success: true, MatchIndex: 9, PrevLogIndex: 9}})
	r.Step(r.now, Message{From: 3, To: 1, Term: 1, Body: AppendEntriesReply{PrevLogIndex: 8, ConflictIndex: 2}})
	drain(r)
	id, _ := mustRead(t, r)
	r.Step(r.now, Message{From: 3, To: 1, Term: 1, Body: InstallSnapshotReply{LastIncludedIndex: 8, NextOffset: 3, Round: 1}})
	if got, want := confirmed(r), []ReadID{id}; !slices.Equal(got, want) {
		t.Errorf("confirmed %v, want %v", got, want)
	}
}
