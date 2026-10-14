package raft

import (
	"testing"

	"github.com/google/go-cmp/cmp"
)

// configuration returns one with voters 1 to 3 and a learner whose address is the name.
func configuration(name string) Configuration {
	return Configuration{Members: []Member{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4, Address: name, Learner: true}}}
}

func snapshot(index, term uint64, state string) Snapshot {
	return Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Configuration: configuration(state), State: []byte(state)}
}

func installMessage(term uint64, s Snapshot, offset int, data string, done bool) Message {
	return Message{From: 2, To: 1, Term: term, Body: InstallSnapshot{
		LastIncludedIndex: s.LastIncludedIndex, LastIncludedTerm: s.LastIncludedTerm, Configuration: s.Configuration,
		Offset: offset, Data: []byte(data), Done: done,
	}}
}

// deliver handles the outputs of a and b and passes their messages to each other until
// both are quiet. It returns the last snapshot that b had to install.
func deliver(a, b *Raft) (installed *Snapshot) {
	for quiet := false; !quiet; {
		quiet = true
		for _, r := range []*Raft{a, b} {
			for out, ok := r.Output(); ok; out, ok = r.Output() {
				quiet = false
				if out.MustPersist {
					r.Persisted()
				}
				if r == b && out.Snapshot != nil {
					installed = out.Snapshot
				}
				for _, m := range append(out.Appends, out.Messages...) {
					switch m.To {
					case a.ID:
						a.Step(a.now, m)
					case b.ID:
						b.Step(b.now, m)
					}
				}
			}
		}
	}
	return installed
}

func TestFollowerFarBehindGetsASnapshot(t *testing.T) {
	leader := New(newMember(1, 3, HardState{}).Options, State{
		HardState: HardState{CurrentTerm: 4}, Snapshot: snapshot(8, 4, "ten bytes!"),
		Entries: []Entry{command(7, 3, "kept"), command(8, 4, "kept"), command(9, 4, "new")},
	}, 0)
	follower := newMember(3, 3, HardState{CurrentTerm: 4}, command(2, 1, "a"), command(3, 2, "never committed"))
	elect(t, leader)
	leader.Tick(leader.heartbeatDeadline)
	got := deliver(leader, follower)
	if got == nil {
		t.Fatal("no snapshot was installed")
	}
	if diff := cmp.Diff(snapshot(8, 4, "ten bytes!"), *got); diff != "" {
		t.Errorf("installed (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(configuration("ten bytes!"), follower.Configuration()); diff != "" {
		t.Errorf("configuration of the follower (-want +got):\n%s", diff)
	}
	leader.Tick(leader.heartbeatDeadline) // It tells the follower what is committed.
	deliver(leader, follower)
	if follower.log.last().Index != 10 || follower.commitIndex != 10 || leader.followers[3].matchIndex != 10 {
		t.Errorf("follower ends at %d and has committed %d, leader knows %d; want 10 each",
			follower.log.last().Index, follower.commitIndex, leader.followers[3].matchIndex)
	}
	if leader.followers[3].transfer != nil {
		t.Error("the leader still holds on to the snapshot it has sent")
	}
}

// A member that went back to an old snapshot would forget entries it has acknowledged.
func TestOldSnapshotIsNotInstalled(t *testing.T) {
	r := New(newMember(1, 3, HardState{}).Options, State{HardState: HardState{CurrentTerm: 1}, Snapshot: snapshot(8, 1, "new")}, 0)
	r.Step(0, installMessage(1, snapshot(5, 1, "old"), 0, "old", true))
	out, _ := r.Output()
	if out.Snapshot != nil || r.commitIndex != 8 || r.log.last().Index != 8 {
		t.Errorf("installed %v, commitIndex = %d, last = %d; want nothing, 8, 8", out.Snapshot, r.commitIndex, r.log.last().Index)
	}
	if got := bodies[AppendEntriesReply](out.Messages); len(got) != 1 || !got[0].Success || got[0].MatchIndex != 5 {
		t.Errorf("replies = %+v, want one success at 5", got)
	}
}

func TestSnapshotOfKnownEntriesOnlyCommitsThem(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 1}, command(2, 1, "a"), command(3, 1, "b"), command(4, 1, "c"))
	r.Step(0, installMessage(1, snapshot(3, 1, "x"), 0, "x", true))
	out, _ := r.Output()
	if out.Snapshot != nil || r.commitIndex != 3 || r.log.last().Index != 4 {
		t.Errorf("installed %v, commitIndex = %d, last = %d; want nothing, 3, 4", out.Snapshot, r.commitIndex, r.log.last().Index)
	}
}

func TestPartsOfDifferentSnapshotsAreNotMixed(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 1})
	r.Step(0, installMessage(1, snapshot(5, 1, "abcdef"), 0, "abc", false))
	r.Step(0, installMessage(1, snapshot(7, 1, "ABCDEF"), 3, "DEF", true))
	r.Step(0, installMessage(1, snapshot(7, 1, "ABCDEF"), 0, "ABC", false))
	r.Step(0, installMessage(1, snapshot(7, 1, "ABCDEF"), 0, "ABC", false))
	r.Step(0, installMessage(1, snapshot(7, 1, "ABCDEF"), 3, "DEF", true))
	out, _ := r.Output()
	if out.Snapshot == nil || string(out.Snapshot.State) != "ABCDEF" {
		t.Errorf("installed %+v, want ABCDEF", out.Snapshot)
	}
	var offsets []int
	for _, b := range bodies[InstallSnapshotReply](out.Messages) {
		offsets = append(offsets, b.NextOffset)
	}
	if want := []int{3, 0, 3, 3}; !cmp.Equal(offsets, want) {
		t.Errorf("asked for offsets %v, want %v", offsets, want)
	}
}

func TestTransferGoesOnWithTheSameSnapshot(t *testing.T) {
	r := New(newMember(1, 3, HardState{}).Options, State{Snapshot: snapshot(8, 0, "abcdef")}, 0)
	elect(t, r)
	r.Step(r.now, Message{From: 3, To: 1, Term: 1, Body: AppendEntriesReply{PrevLogIndex: 8, ConflictIndex: 2}})
	drain(r)
	r.commitIndex, r.lastApplied = 9, 9 // The no-op.
	r.Compact(snapshot(9, 1, "ABCDEF"), 9)
	r.Step(r.now, Message{From: 3, To: 1, Term: 1, Body: InstallSnapshotReply{LastIncludedIndex: 8, NextOffset: 3}})
	sent, _ := drain(r)
	if got := bodies[InstallSnapshot](sent); len(got) != 1 || string(got[0].Data) != "def" || got[0].LastIncludedIndex != 8 {
		t.Errorf("sent %+v, want the rest of the first snapshot", got)
	}
}

func TestSnapshotHasTheConfigurationAtItsEnd(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 1},
		Entry{Index: 2, Term: 1, Kind: EntryConfiguration, Data: configuration("at 2").Encode()},
		command(3, 1, "a"), command(4, 1, "b"),
		Entry{Index: 5, Term: 1, Kind: EntryConfiguration, Data: configuration("not committed").Encode()})
	r.Step(0, Message{From: 2, To: 1, Term: 1, Body: AppendEntries{PrevLogIndex: 5, PrevLogTerm: 1, LeaderCommit: 4}})
	drain(r)
	s, base := r.NextSnapshot(1)
	if diff := cmp.Diff(configuration("at 2"), s.Configuration); s.LastIncludedIndex != 4 || base != 3 || diff != "" {
		t.Errorf("snapshot at %d, base %d, want 4 and 3; configuration (-want +got):\n%s", s.LastIncludedIndex, base, diff)
	}
	r.Compact(s, base)
	if _, ok := r.Entry(4); !ok || r.Status().BaseIndex != 3 {
		t.Errorf("log starts after %d, want 3", r.Status().BaseIndex)
	}

	// After a restart the entries before the end of the snapshot are there again. Their
	// configurations are older than the snapshot's.
	s.Configuration = configuration("of the snapshot")
	again := New(r.Options, State{Snapshot: s, Entries: []Entry{
		command(1, 1, ""), {Index: 2, Term: 1, Kind: EntryConfiguration, Data: configuration("at 2").Encode()}, command(3, 1, "a"), command(4, 1, "b"),
	}}, 0)
	if diff := cmp.Diff(s.Configuration, again.Configuration()); diff != "" {
		t.Errorf("configuration after a restart (-want +got):\n%s", diff)
	}
}
