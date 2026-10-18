package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

const (
	electionTimeout = time.Second
	// longSilence is longer than any election timeout.
	longSilence = 2 * electionTimeout
)

// newMember returns a member of a cluster with voters 1 to n. Its log starts
// after a snapshot at index 1.
func newMember(id MemberID, n int, hs HardState, entries ...Entry) *Raft {
	var c Configuration
	for i := range n {
		c.Members = append(c.Members, Member{ID: MemberID(i + 1)})
	}
	return New(Options{
		ID:             id,
		Timing:         Timing{ElectionTimeout: electionTimeout, HeartbeatInterval: electionTimeout / 10},
		MaxAppendBytes: 1 << 20,
		ChunkBytes:     3,
		Rand:           rand.New(rand.NewPCG(uint64(id), 0)),
	}, State{HardState: hs, Snapshot: Snapshot{LastIncludedIndex: 1, Configuration: c}, Entries: entries}, 0)
}

// drain handles every output and returns the messages in the order they left.
func drain(r *Raft) (sent []Message, committed []Entry) {
	for {
		out, ok := r.Output()
		if !ok {
			return sent, committed
		}
		sent = append(sent, out.Appends...)
		if out.MustPersist {
			r.Persisted()
		}
		sent = append(sent, out.Messages...)
		committed = append(committed, out.Committed...)
	}
}

// elect makes r the leader of the next term with a vote from member 2.
func elect(t *testing.T, r *Raft) {
	t.Helper()
	now := r.now + longSilence
	r.Tick(now)
	drain(r)
	r.Step(now, Message{From: 2, To: r.ID, Term: r.hardState.CurrentTerm + 1, Body: PreVoteReply{VoteGranted: true}})
	drain(r)
	r.Step(now, Message{From: 2, To: r.ID, Term: r.hardState.CurrentTerm, Body: RequestVoteReply{VoteGranted: true}})
	if r.role != Leader {
		t.Fatalf("role = %v after a quorum of votes, want leader", r.role)
	}
	drain(r)
}

// propose appends a command to the log of a leader.
func propose(t *testing.T, r *Raft, command string) (index, term uint64) {
	t.Helper()
	index, term, err := r.Propose([]byte(command))
	if err != nil {
		t.Fatal(err)
	}
	return index, term
}

func bodies[B Body](messages []Message) []B {
	var found []B
	for _, m := range messages {
		if b, ok := m.Body.(B); ok {
			found = append(found, b)
		}
	}
	return found
}

func command(index, term uint64, data string) Entry {
	return Entry{Index: index, Term: term, Data: []byte(data)}
}

func TestVoteIsHeldBackUntilItIsDurable(t *testing.T) {
	r := newMember(1, 3, HardState{})
	r.Step(0, Message{From: 2, To: 1, Term: 5, Body: RequestVote{LastLogIndex: 1}})
	out, _ := r.Output()
	if want := (HardState{CurrentTerm: 5, VotedFor: 2}); !out.MustPersist || out.HardState != want {
		t.Errorf("output persists %v (%t), want %v", out.HardState, out.MustPersist, want)
	}
	if len(out.Appends) != 0 {
		t.Errorf("%d messages may leave before the sync, want none", len(out.Appends))
	}
	if votes := bodies[RequestVoteReply](out.Messages); len(votes) != 1 || !votes[0].VoteGranted {
		t.Errorf("votes after the sync = %v, want one granted", votes)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 5, VotedFor: 2})
	for _, tc := range []struct {
		from    MemberID
		granted bool
	}{{3, false}, {2, true}} {
		r.Step(0, Message{From: tc.from, To: 1, Term: 5, Body: RequestVote{LastLogIndex: 1}})
		sent, _ := drain(r)
		if got := bodies[RequestVoteReply](sent)[0].VoteGranted; got != tc.granted {
			t.Errorf("vote for %d granted = %t, want %t", tc.from, got, tc.granted)
		}
	}
}

func TestVotesInTwoTermsKeepTheirTerms(t *testing.T) {
	r := newMember(1, 3, HardState{})
	r.Step(0, Message{From: 2, To: 1, Term: 5, Body: RequestVote{LastLogIndex: 1}})
	r.Step(0, Message{From: 3, To: 1, Term: 6, Body: RequestVote{LastLogIndex: 1}})
	sent, _ := drain(r)
	want := []Message{
		{From: 1, To: 2, Term: 5, Body: RequestVoteReply{VoteGranted: true}},
		{From: 1, To: 3, Term: 6, Body: RequestVoteReply{VoteGranted: true}},
	}
	if diff := cmp.Diff(want, sent); diff != "" {
		t.Errorf("replies (-want +got):\n%s", diff)
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	for _, tc := range []struct {
		name        string
		index, term uint64
		granted     bool
	}{
		{"older term, longer log", 9, 2, false},
		{"same term, shorter log", 2, 3, false},
		{"same log", 3, 3, true},
		{"newer term, shorter log", 2, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newMember(1, 3, HardState{CurrentTerm: 3}, command(2, 2, "a"), command(3, 3, "b"))
			r.Step(0, Message{From: 2, To: 1, Term: 5, Body: RequestVote{LastLogIndex: tc.index, LastLogTerm: tc.term}})
			sent, _ := drain(r)
			if got := bodies[RequestVoteReply](sent)[0].VoteGranted; got != tc.granted {
				t.Errorf("granted = %t, want %t", got, tc.granted)
			}
			r.Step(0, Message{From: 2, To: 1, Term: 6, Body: PreVote{LastLogIndex: tc.index, LastLogTerm: tc.term}})
			sent, _ = drain(r)
			if got := bodies[PreVoteReply](sent)[0].VoteGranted; got != tc.granted {
				t.Errorf("pre-vote granted = %t, want %t", got, tc.granted)
			}
		})
	}
}

func TestCandidateCountsItsOwnVoteOnlyWhenDurable(t *testing.T) {
	r := newMember(1, 1, HardState{})
	r.Tick(longSilence)
	if r.role != Candidate {
		t.Fatalf("role = %v, want candidate", r.role)
	}
	out, _ := r.Output()
	if r.role != Candidate || !out.MustPersist {
		t.Fatalf("role = %v before the sync, want candidate with a vote to persist", r.role)
	}
	r.Persisted()
	if r.role != Leader {
		t.Errorf("role = %v after the sync, want leader", r.role)
	}
}

func TestPreVoteChangesNoTerm(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 3})
	r.Tick(longSilence)
	sent, _ := drain(r)
	if got := len(bodies[PreVote](sent)); got != 2 || r.hardState.CurrentTerm != 3 {
		t.Errorf("sent %d pre-votes in term %d, want 2 in term 3", got, r.hardState.CurrentTerm)
	}

	other := newMember(2, 3, HardState{CurrentTerm: 3})
	other.Step(0, sent[0])
	if other.hardState.CurrentTerm != 3 {
		t.Errorf("receiver moved to term %d, want 3", other.hardState.CurrentTerm)
	}
}

func TestMemberWithLeaderRefusesCandidates(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 3})
	r.Step(0, Message{From: 2, To: 1, Term: 3, Body: AppendEntries{PrevLogIndex: 1}})
	drain(r)

	r.Step(electionTimeout/2, Message{From: 3, To: 1, Term: 4, Body: PreVote{LastLogIndex: 1}})
	r.Step(electionTimeout/2, Message{From: 3, To: 1, Term: 9, Body: RequestVote{LastLogIndex: 1}})
	sent, _ := drain(r)
	want := []Message{{From: 1, To: 3, Term: 3, Body: PreVoteReply{}}}
	if diff := cmp.Diff(want, sent); diff != "" {
		t.Errorf("answers while the leader is alive (-want +got):\n%s", diff)
	}

	r.Step(electionTimeout, Message{From: 3, To: 1, Term: 9, Body: RequestVote{LastLogIndex: 1}})
	sent, _ = drain(r)
	if votes := bodies[RequestVoteReply](sent); len(votes) != 1 || !votes[0].VoteGranted {
		t.Errorf("votes after the leader fell silent = %v, want one granted", votes)
	}
}

func TestLeaderWithoutQuorumStepsDown(t *testing.T) {
	r := newMember(1, 3, HardState{})
	elect(t, r)
	start := r.now
	// A follower that rejects entries follows this leader too.
	r.Step(start+electionTimeout/2, Message{From: 3, To: 1, Term: 1, Body: AppendEntriesReply{PrevLogIndex: 2, ConflictIndex: 2}})
	r.Tick(start + electionTimeout)
	if r.role != Leader {
		t.Fatalf("role = %v although a quorum answered recently, want leader", r.role)
	}
	r.Tick(start + electionTimeout*3/2)
	if r.role != Follower || r.hardState.VotedFor != 1 {
		t.Errorf("role = %v, votedFor = %d; want follower that keeps its vote", r.role, r.hardState.VotedFor)
	}
}

// Figure 8: an entry of an earlier term on a majority may still be overwritten.
func TestReplyOfAnOldTermCountsForNothing(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 1}, command(2, 1, "a"))
	r.Tick(longSilence)
	r.Step(longSilence, Message{From: 2, To: 1, Term: 2, Body: PreVoteReply{VoteGranted: true}})
	drain(r)
	r.Step(longSilence, Message{From: 2, To: 1, Term: 1, Body: RequestVoteReply{VoteGranted: true}})
	if r.role != Candidate {
		t.Fatalf("role = %v after a vote of term 1, want candidate of term 2", r.role)
	}
	r.Step(longSilence, Message{From: 2, To: 1, Term: 2, Body: RequestVoteReply{VoteGranted: true}})
	drain(r)
	r.Step(longSilence, Message{From: 2, To: 1, Term: 1, Body: AppendEntriesReply{Success: true, MatchIndex: 3}})
	if r.role != Leader || r.commitIndex != 1 {
		t.Errorf("role = %v, commitIndex = %d after a success of term 1; want leader, 1", r.role, r.commitIndex)
	}
}

// A member waits a full timeout after it has helped a candidate or heard from a
// leader, even from one whose entries do not fit yet.
func TestElectionTimerStartsAgain(t *testing.T) {
	for _, body := range []Body{RequestVote{LastLogIndex: 1}, AppendEntries{PrevLogIndex: 7, PrevLogTerm: 1}} {
		r := newMember(1, 3, HardState{})
		now := r.electionDeadline - 1
		r.Step(now, Message{From: 2, To: 1, Term: 1, Body: body})
		if r.electionDeadline < now+electionTimeout {
			t.Errorf("after %T the election starts in %v, want at least %v", body, r.electionDeadline-now, electionTimeout)
		}
	}
}

func TestElectionTimeoutsDiffer(t *testing.T) {
	r := newMember(1, 3, HardState{})
	first := r.electionDeadline
	r.resetElectionDeadline()
	if r.electionDeadline == first {
		t.Errorf("two timeouts of %v in a row: members would campaign together forever", first)
	}
}

func TestHeartbeatResumesSendingAfterLoss(t *testing.T) {
	r := newMember(1, 3, HardState{})
	r.MaxAppendBytes = 1
	elect(t, r)
	for range 3 * maxUnanswered {
		propose(t, r, "x")
	}
	sent, _ := drain(r)
	if got := len(bodies[AppendEntries](sent)); got > 2*maxUnanswered {
		t.Fatalf("%d messages to 2 silent followers, want at most %d each", got, maxUnanswered)
	}
	r.Tick(r.heartbeatDeadline)
	sent, _ = drain(r)
	if got := len(bodies[AppendEntries](sent)); got <= 2 {
		t.Errorf("%d messages after a heartbeat, want new entries too", got)
	}
}

func TestOldTermEntryIsNotCommittedByCounting(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 3}, command(2, 2, "old"))
	elect(t, r) // appends the no-op of term 4 at index 3
	r.Step(r.now, Message{From: 2, To: 1, Term: 4, Body: AppendEntriesReply{Success: true, MatchIndex: 2, PrevLogIndex: 1}})
	if r.commitIndex != 1 {
		t.Fatalf("commitIndex = %d with only an old entry on a majority, want 1", r.commitIndex)
	}
	r.Step(r.now, Message{From: 2, To: 1, Term: 4, Body: AppendEntriesReply{Success: true, MatchIndex: 3, PrevLogIndex: 2}})
	if r.commitIndex != 3 {
		t.Errorf("commitIndex = %d with an entry of this term on a majority, want 3", r.commitIndex)
	}
}

func TestLeaderCountsItsOwnCopyOnlyWhenDurable(t *testing.T) {
	r := newMember(1, 3, HardState{})
	elect(t, r)
	index, term := propose(t, r, "x")
	r.Output()
	r.Step(r.now, Message{From: 2, To: 1, Term: term, Body: AppendEntriesReply{Success: true, MatchIndex: index}})
	if r.commitIndex >= index {
		t.Fatalf("committed entry %d with one durable copy of three", index)
	}
	r.Persisted()
	if r.commitIndex != index {
		t.Errorf("commitIndex = %d with two durable copies, want %d", r.commitIndex, index)
	}
}

func TestOldDuplicateRemovesNothing(t *testing.T) {
	entries := []Entry{command(2, 1, "a"), command(3, 1, "b"), command(4, 1, "c")}
	r := newMember(1, 3, HardState{CurrentTerm: 1})
	r.Step(0, Message{From: 2, To: 1, Term: 1, Body: AppendEntries{PrevLogIndex: 1, Entries: entries, LeaderCommit: 2}})
	drain(r)

	// Entry 3 is not committed, so only its term shows that it is no conflict.
	r.Step(0, Message{From: 2, To: 1, Term: 1, Body: AppendEntries{PrevLogIndex: 1, Entries: entries[:2], LeaderCommit: 1}})
	out, _ := r.Output()
	if out.MustPersist || r.log.last().Index != 4 || r.commitIndex != 2 {
		t.Errorf("after a duplicate: persists = %t, last = %d, commitIndex = %d; want false, 4, 2",
			out.MustPersist, r.log.last().Index, r.commitIndex)
	}
}

func TestCommitIndexStaysWithinVerifiedPrefix(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 3}, command(2, 1, "a"), command(3, 2, "divergent"))
	r.Step(0, Message{From: 2, To: 1, Term: 3, Body: AppendEntries{PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 3}})
	if r.commitIndex != 2 {
		t.Errorf("commitIndex = %d, want 2: entry 3 was not verified", r.commitIndex)
	}
	sent, _ := drain(r)
	if got := bodies[AppendEntriesReply](sent)[0].MatchIndex; got != 2 {
		t.Errorf("follower confirms entries up to %d, want 2: entry 3 was not verified", got)
	}
}

func TestDelayedSuccessDoesNotLowerMatchIndex(t *testing.T) {
	r := newMember(1, 3, HardState{})
	elect(t, r)
	propose(t, r, "x")
	drain(r)
	for _, match := range []uint64{3, 2} {
		r.Step(r.now, Message{From: 2, To: 1, Term: 1, Body: AppendEntriesReply{Success: true, MatchIndex: match}})
	}
	if got := r.matchIndex(2); got != 3 {
		t.Errorf("matchIndex = %d after a delayed reply, want 3", got)
	}
}

func TestShortLogIsReportedAtOnce(t *testing.T) {
	r := newMember(1, 3, HardState{CurrentTerm: 1}, command(2, 1, "a"))
	r.Step(0, Message{From: 2, To: 1, Term: 1, Body: AppendEntries{PrevLogIndex: 900, PrevLogTerm: 1}})
	sent, _ := drain(r)
	if got := bodies[AppendEntriesReply](sent)[0].ConflictIndex; got != 3 {
		t.Errorf("ConflictIndex = %d, want 3, the first missing entry", got)
	}
}

func TestFollowerConvergesToTheLeadersLog(t *testing.T) {
	leaderLog := []Entry{command(2, 1, "a"), command(3, 4, "b"), command(4, 4, "c"), command(5, 6, "d")}
	for _, tc := range []struct {
		name string
		log  []Entry
	}{
		{"empty", nil},
		{"missing the end", leaderLog[:2]},
		{"extra entries of one term", []Entry{command(2, 1, "a"), command(3, 2, "x"), command(4, 2, "y"), command(5, 2, "z"), command(6, 2, "w")}},
		{"extra entries of a term the leader knows", []Entry{command(2, 1, "a"), command(3, 4, "b"), command(4, 4, "c"), command(5, 4, "x"), command(6, 5, "y")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader := newMember(1, 3, HardState{CurrentTerm: 6}, leaderLog...)
			follower := newMember(3, 3, HardState{CurrentTerm: 6}, tc.log...)
			elect(t, leader)
			leader.now += leader.Timing.HeartbeatInterval
			leader.Tick(leader.now)
			for range 10 {
				sent, _ := drain(leader)
				for _, m := range sent {
					follower.Step(leader.now, m)
				}
				sent, _ = drain(follower)
				for _, m := range sent {
					leader.Step(leader.now, m)
				}
			}
			if diff := cmp.Diff(leader.log.entries, follower.log.entries); diff != "" {
				t.Errorf("logs differ (-leader +follower):\n%s", diff)
			}
		})
	}
}

// The refusal of an old message can arrive after its receiver was elected in the very
// term that the refusal carries. It must not look like a conflict in the log.
func TestLateRefusalDoesNotMoveTheNewLeader(t *testing.T) {
	other := newMember(3, 3, HardState{CurrentTerm: 1})
	other.Step(0, Message{From: 1, To: 3, Term: 0, Body: AppendEntries{PrevLogIndex: 1}})
	refusal, _ := drain(other)

	r := newMember(1, 3, HardState{})
	elect(t, r)
	before := *r.followers[3]
	r.Step(r.now, refusal[0])
	if refusal[0].Term != r.hardState.CurrentTerm || r.followers[3].nextIndex != before.nextIndex {
		t.Errorf("refusal of term %d moved nextIndex from %d to %d", refusal[0].Term, before.nextIndex, r.followers[3].nextIndex)
	}
}

func TestTruncationRestoresTheConfiguration(t *testing.T) {
	newer := Configuration{Members: []Member{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4, Address: "d:1", Learner: true}}}
	r := newMember(1, 3, HardState{CurrentTerm: 1}, Entry{Index: 2, Term: 1, Kind: EntryConfiguration, Data: newer.Encode()})
	if diff := cmp.Diff(newer, r.Configuration()); diff != "" {
		t.Fatalf("configuration after append (-want +got):\n%s", diff)
	}
	r.Step(0, Message{From: 2, To: 1, Term: 2, Body: AppendEntries{PrevLogIndex: 1, Entries: []Entry{command(2, 2, "x")}}})
	if got := len(r.Configuration().Members); got != 3 {
		t.Errorf("%d members after truncation, want 3", got)
	}
}

func TestQuorumIgnoresLearners(t *testing.T) {
	c := Configuration{Members: []Member{{ID: 1}, {ID: 2}, {ID: 3, Learner: true}, {ID: 4, Learner: true}}}
	for _, tc := range []struct {
		have []MemberID
		want bool
	}{{[]MemberID{1, 2}, true}, {[]MemberID{1, 3, 4}, false}, {nil, false}} {
		if got := c.HasQuorum(func(id MemberID) bool { return slices.Contains(tc.have, id) }); got != tc.want {
			t.Errorf("HasQuorum(%v) = %t, want %t", tc.have, got, tc.want)
		}
	}
	if (Configuration{}).HasQuorum(func(MemberID) bool { return true }) {
		t.Error("an empty configuration has a quorum")
	}
}

// The follower refuses all three entries that the leader sends at once. Its first answer
// tells where to go on. The others know less and must not undo that.
func TestRejectionsThatArriveTogetherMoveTheLeaderBack(t *testing.T) {
	leader := newMember(1, 2, HardState{CurrentTerm: 2}, command(2, 2, "a"), command(3, 2, "b"), command(4, 2, "c"), command(5, 2, "d"))
	leader.MaxAppendBytes = 0 // One entry per message.
	follower := newMember(2, 2, HardState{CurrentTerm: 1}, command(2, 1, "x"), command(3, 1, "y"))
	leader.Tick(longSilence)
	for range 20 {
		for _, r := range []*Raft{leader, follower} {
			to := map[*Raft]*Raft{leader: follower, follower: leader}[r]
			sent, _ := drain(r)
			for _, m := range sent {
				to.Step(longSilence, m)
			}
		}
	}
	if leader.role != Leader || leader.commitIndex != 6 {
		t.Errorf("the %v has committed %d of 6 entries, the follower ends with %v", leader.role, leader.commitIndex, follower.log.last())
	}
}

func TestOrdinaryElectionRespectsTheLeader(t *testing.T) {
	r := newMember(1, 3, HardState{})
	r.Tick(longSilence)
	drain(r)
	r.Step(r.now, Message{From: 2, To: 1, Term: 1, Body: PreVoteReply{VoteGranted: true}})
	sent, _ := drain(r)
	requests := bodies[RequestVote](sent)
	if len(requests) != 2 || requests[0].LeadershipTransfer {
		t.Errorf("requests = %+v, want two that are no leadership transfer", requests)
	}
}
