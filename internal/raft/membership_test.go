package raft

import (
	"errors"
	"testing"
	"time"
)

// cluster delivers messages between members at once and in order.
type cluster map[MemberID]*Raft

func (c cluster) settle(now time.Duration) {
	for busy := true; busy; {
		busy = false
		for id := MemberID(1); int(id) <= len(c); id++ {
			sent, _ := drain(c[id])
			for _, m := range sent {
				busy = true
				if to := c[m.To]; to != nil {
					to.Step(now, m)
				}
			}
		}
	}
}

// change makes a change and waits until it is committed.
func (c cluster) change(t *testing.T, leader *Raft, change Change) {
	t.Helper()
	index, _, err := leader.ProposeChange(change)
	if err != nil {
		t.Fatalf("%+v: %v", change, err)
	}
	c.settle(leader.now)
	if leader.commitIndex < index {
		t.Fatalf("%+v at index %d is not committed, commitIndex = %d", change, index, leader.commitIndex)
	}
}

func empty(id MemberID) *Raft {
	return New(newMember(id, 0, HardState{}).Options, State{}, 0)
}

func TestClusterGrowsFromOneMemberAndShrinksAgain(t *testing.T) {
	first := newMember(1, 1, HardState{})
	c := cluster{1: first, 2: empty(2), 3: empty(3)}
	first.Tick(longSilence)
	c.settle(longSilence)
	if first.role != Leader {
		t.Fatalf("the only voter is a %v, want leader", first.role)
	}
	for _, id := range []MemberID{2, 3} {
		c.change(t, first, Change{Kind: AddLearner, ID: id})
		c.change(t, first, Change{Kind: Promote, ID: id})
	}
	for id, r := range c {
		if voters := r.Configuration().Members; len(voters) != 3 || !r.Configuration().IsVoter(id) {
			t.Errorf("member %d knows the members %v, want three voters", id, voters)
		}
	}
	c.change(t, first, Change{Kind: Remove, ID: 1})
	if first.role != Follower {
		t.Errorf("the removed leader is a %v, want follower", first.role)
	}
	first.Tick(first.now + longSilence)
	if sent, _ := drain(first); len(sent) > 0 {
		t.Errorf("the removed member sends %v, want nothing", sent)
	}
	c[2].Tick(first.now)
	c.settle(first.now)
	if c[2].role != Leader {
		t.Errorf("a remaining voter is a %v, want leader", c[2].role)
	}
}

func TestOneChangeAtATime(t *testing.T) {
	add := Change{Kind: AddLearner, ID: 4}
	r := newMember(1, 3, HardState{})
	refused := func(when string) {
		t.Helper()
		if _, _, err := r.ProposeChange(add); !errors.Is(err, ErrNotReady) {
			t.Errorf("%s: error = %v, want ErrNotReady", when, err)
		}
	}
	if _, _, err := r.ProposeChange(add); !errors.Is(err, ErrNotLeader) {
		t.Errorf("before the election: error = %v, want ErrNotLeader", err)
	}
	elect(t, r)
	refused("before a commit in this term")
	r.Step(r.now, success(2, 0))
	if _, _, err := r.ProposeChange(add); err != nil {
		t.Fatal(err)
	}
	if got := r.followers[2].matchIndex; got != 2 {
		t.Errorf("after the change member 2 is known to have entry %d, want 2", got)
	}
	add.ID = 5
	refused("before the last change is committed")
	drain(r)
	r.Step(r.now, success(3, 0))
	if _, _, err := r.ProposeChange(add); err != nil {
		t.Errorf("after the last change is committed: %v", err)
	}
}

func TestImpossibleChanges(t *testing.T) {
	r := leaderOfTerm1(t)
	for _, c := range []Change{
		{Kind: AddLearner, ID: 2},
		{Kind: AddLearner},
		{Kind: Promote, ID: 2},
		{Kind: Promote, ID: 9},
		{Kind: Remove, ID: 9},
		{ID: 2},
	} {
		if _, _, err := r.ProposeChange(c); !errors.Is(err, ErrImpossibleChange) {
			t.Errorf("%+v: error = %v, want ErrImpossibleChange", c, err)
		}
	}
	alone := newMember(1, 1, HardState{})
	alone.Tick(longSilence)
	drain(alone)
	if _, _, err := alone.ProposeChange(Change{Kind: Remove, ID: 1}); !errors.Is(err, ErrImpossibleChange) {
		t.Errorf("removing the last voter: error = %v, want ErrImpossibleChange", err)
	}
}

func TestLearnerIsPromotedOnlyWhenItHasCaughtUp(t *testing.T) {
	r := leaderOfTerm1(t)
	if _, _, err := r.ProposeChange(Change{Kind: AddLearner, ID: 4}); err != nil {
		t.Fatal(err)
	}
	drain(r)
	r.Step(r.now, success(3, 0))
	for range 2 * maxPromotionLag {
		propose(t, r, "")
	}
	last := r.log.last().Index
	heard := r.now
	for _, tc := range []struct {
		name       string
		matchIndex uint64
		lastHeard  time.Duration
		want       error
	}{
		{"far behind", last - maxPromotionLag - 1, heard, ErrNotReady},
		{"silent", last, heard - electionTimeout, ErrNotReady},
		{"a little behind", last - maxPromotionLag, heard, nil},
	} {
		r.followers[4].matchIndex, r.followers[4].lastHeard = tc.matchIndex, tc.lastHeard
		if _, _, err := r.ProposeChange(Change{Kind: Promote, ID: 4}); !errors.Is(err, tc.want) {
			t.Errorf("%s: error = %v, want %v", tc.name, err, tc.want)
		}
	}
}

// A learner that has only the entry before its own could be needed for a quorum without
// belonging to the cluster.
func TestLearnerNeedsTheEntryThatAddedIt(t *testing.T) {
	r := leaderOfTerm1(t)
	if _, _, err := r.ProposeChange(Change{Kind: AddLearner, ID: 4}); err != nil {
		t.Fatal(err)
	}
	drain(r)
	r.Step(r.now, success(3, 0))
	r.followers[4].matchIndex = 2
	if _, _, err := r.ProposeChange(Change{Kind: Promote, ID: 4}); !errors.Is(err, ErrNotReady) {
		t.Errorf("error = %v, want ErrNotReady", err)
	}
}

func TestLeaderLeadsWithoutCountingItselfUntilItsRemovalIsCommitted(t *testing.T) {
	r := leaderOfTerm1(t)
	before, _ := propose(t, r, "")
	index, _, err := r.ProposeChange(Change{Kind: Remove, ID: 1})
	if err != nil {
		t.Fatal(err)
	}
	drain(r)
	answer := func(from MemberID, matchIndex uint64) {
		m := success(matchIndex, 0)
		m.From = from
		r.Step(r.now, m)
	}
	answer(2, index)
	answer(3, before)
	if r.commitIndex != before || r.role != Leader {
		t.Fatalf("one of two remaining voters has the removal: commitIndex = %d, role = %v, want %d and a leader", r.commitIndex, r.role, before)
	}
	drain(r)
	answer(3, index)
	if _, committed := drain(r); r.role != Follower || len(committed) != 1 || committed[0].Index != index {
		t.Errorf("role = %v after the commit of %v, want a follower that has committed its removal", r.role, committed)
	}
}

func configurationEntry(index, term uint64, members ...Member) Entry {
	return Entry{Index: index, Term: term, Kind: EntryConfiguration, Data: Configuration{Members: members}.Encode()}
}

func TestWhoMayCampaign(t *testing.T) {
	without1 := configurationEntry(3, 1, Member{ID: 2}, Member{ID: 3})
	for _, tc := range []struct {
		name    string
		learner bool // in the snapshot
		entries []Entry
		commit  uint64
		want    bool
	}{
		{"a voter", false, nil, 1, true},
		{"a learner", true, nil, 1, false},
		{"while its removal is uncommitted", false, []Entry{command(2, 1, ""), without1}, 2, true},
		{"after its removal is committed", false, []Entry{command(2, 1, ""), without1}, 3, false},
		// After a restart it knows only the snapshot as committed, where it was a learner.
		{"promoted, then removed", true, []Entry{configurationEntry(2, 1, Member{ID: 1}, Member{ID: 2}, Member{ID: 3}), without1}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := snapshot(1, 0, "")
			s.Configuration = Configuration{Members: []Member{{ID: 1, Learner: tc.learner}, {ID: 2}, {ID: 3}}}
			r := New(newMember(1, 3, HardState{}).Options, State{HardState: HardState{CurrentTerm: 1}, Snapshot: s, Entries: tc.entries}, 0)
			r.commitIndex = tc.commit
			r.Tick(longSilence)
			sent, _ := drain(r)
			if got := len(bodies[PreVote](sent)) > 0; got != tc.want {
				t.Errorf("campaigns = %t, want %t", got, tc.want)
			}
		})
	}
}

// A member may not know yet that it is a voter, or that the candidate is one.
func TestLearnerVotes(t *testing.T) {
	r := empty(4)
	r.Step(0, Message{From: 9, To: 4, Term: 1, Body: RequestVote{LastLogIndex: 1}})
	sent, _ := drain(r)
	if votes := bodies[RequestVoteReply](sent); len(votes) != 1 || !votes[0].VoteGranted {
		t.Errorf("votes = %v, want one granted", votes)
	}
}
