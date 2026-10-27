package raft

import (
	"errors"
	"testing"
)

func threeMembers(t *testing.T) cluster {
	t.Helper()
	c := cluster{}
	for id := range MemberID(3) {
		c[id+1] = newMember(id+1, 3, HardState{})
	}
	c[1].Tick(longSilence)
	c.settle(longSilence)
	if c[1].role != Leader {
		t.Fatalf("member 1 is a %v, want leader", c[1].role)
	}
	return c
}

// The followers have just heard from the leader and would refuse an ordinary candidate.
func TestLeadershipIsTransferredWithoutWaiting(t *testing.T) {
	c := threeMembers(t)
	index, _ := propose(t, c[1], "before")
	if err := c[1].TransferLeadership(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c[1].Propose(nil); !errors.Is(err, ErrNotLeader) {
		t.Errorf("proposal during the transfer: error = %v, want ErrNotLeader", err)
	}
	if _, _, err := c[1].ProposeChange(Change{Kind: Remove, ID: 3}); !errors.Is(err, ErrNotLeader) {
		t.Errorf("change during the transfer: error = %v, want ErrNotLeader", err)
	}
	c.settle(longSilence)
	if c[1].role == Leader || c[2].role != Leader {
		t.Fatalf("member 1 is a %v and member 2 a %v, want a new leader", c[1].role, c[2].role)
	}
	if e, _ := c[2].log.at(index); string(e.Data) != "before" {
		t.Errorf("entry %d of the new leader is %q, want the last one of the old leader", index, e.Data)
	}

	if err := c[2].TransferLeadership(); err != nil {
		t.Fatal(err)
	}
	c.settle(longSilence)
	if _, _, err := c[1].Propose(nil); err != nil {
		t.Errorf("proposal after the leadership came back: %v", err)
	}
}

func TestNewLeaderKnowsNoSuccessorBeforeAnAnswer(t *testing.T) {
	r := newMember(1, 3, HardState{})
	elect(t, r)
	if err := r.TransferLeadership(); !errors.Is(err, ErrNoSuccessor) {
		t.Errorf("error = %v, want ErrNoSuccessor", err)
	}
}

func TestSuccessorIsAVoterThatAnswersAndHasTheLongestLog(t *testing.T) {
	r := leaderOfTerm1(t)
	if _, _, err := r.ProposeChange(Change{Kind: AddLearner, ID: 4}); err != nil {
		t.Fatal(err)
	}
	drain(r)
	r.followers[4].matchIndex = 3
	r.followers[3].matchIndex = 1
	r.followers[3].answered, r.followers[4].answered = true, true
	if err := r.TransferLeadership(); err != nil || r.successor.id != 2 {
		t.Errorf("successor = %d (%v), want 2, which has more than 3", r.successor.id, err)
	}
	r.successor = successor{}
	r.followers[2].lastHeard = r.now - electionTimeout
	if err := r.TransferLeadership(); err != nil || r.successor.id != 3 {
		t.Errorf("successor = %d (%v), want 3, as 2 is silent", r.successor.id, err)
	}
	r.successor = successor{}
	r.followers[3].lastHeard = r.now - electionTimeout
	if err := r.TransferLeadership(); !errors.Is(err, ErrNoSuccessor) {
		t.Errorf("error = %v with a learner only, want ErrNoSuccessor", err)
	}
	r.becomeFollower(1, 0)
	if err := r.TransferLeadership(); !errors.Is(err, ErrNotLeader) {
		t.Errorf("error of a follower = %v, want ErrNotLeader", err)
	}
}

func TestSuccessorIsToldOnceItHasEverything(t *testing.T) {
	r := leaderOfTerm1(t)
	index, _ := propose(t, r, "x")
	if err := r.TransferLeadership(); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		name       string
		matchIndex uint64
		want       int
	}{{"behind", index - 1, 0}, {"complete", index, 1}, {"told before", index, 0}} {
		r.Step(r.now, success(step.matchIndex, 0))
		sent, _ := drain(r)
		if got := len(bodies[TimeoutNow](sent)); got != step.want {
			t.Errorf("%s: %d messages, want %d", step.name, got, step.want)
		}
	}
}

func TestLeaderGoesOnIfTheTransferFails(t *testing.T) {
	r := leaderOfTerm1(t)
	if err := r.TransferLeadership(); err != nil {
		t.Fatal(err)
	}
	drain(r) // The message to the successor gets lost.
	r.now += electionTimeout - 1
	r.Step(r.now, success(2, 0))
	r.Tick(r.now)
	if _, _, err := r.Propose(nil); err == nil {
		t.Error("the leader accepts a proposal although its successor may be campaigning")
	}
	r.Tick(r.now + 1)
	propose(t, r, "after")
}

func TestRepeatedTransferDoesNotExtendTheWait(t *testing.T) {
	r := leaderOfTerm1(t)
	start := r.now
	for ; r.now < start+electionTimeout; r.now += electionTimeout / 4 {
		if err := r.TransferLeadership(); err != nil {
			t.Fatal(err)
		}
		drain(r)
		r.Step(r.now, success(2, 0))
	}
	r.Tick(r.now)
	propose(t, r, "a")
}

func TestOnlyAVoterFollowsTimeoutNow(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   MemberID // 4 is a learner.
		term uint64
		want bool
	}{{"voter", 3, 1, true}, {"learner", 4, 1, false}, {"in a later term", 3, 2, false}} {
		r := New(newMember(tc.id, 0, HardState{}).Options, State{HardState: HardState{CurrentTerm: tc.term}, Snapshot: snapshot(1, 0, "")}, 0)
		r.Step(0, Message{From: 1, To: tc.id, Term: tc.term, Body: AppendEntries{PrevLogIndex: 1}})
		r.Step(0, Message{From: 1, To: tc.id, Term: 1, Body: TimeoutNow{}})
		if got := r.role == Candidate; got != tc.want {
			t.Errorf("%s: campaigns = %t, want %t", tc.name, got, tc.want)
		}
		if leader := r.Status().Leader; tc.want && leader != 0 {
			t.Errorf("the candidate still follows %d and would refuse others", leader)
		}
	}
}
