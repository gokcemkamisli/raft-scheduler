package raft

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Options configure a member.
type Options struct {
	ID     MemberID
	Timing Timing
	// MaxAppendBytes bounds the entries in one AppendEntries. One entry is always
	// sent, however large it is.
	MaxAppendBytes int
	// Rand draws election timeouts.
	Rand *rand.Rand
}

// Raft is one member. Its methods must not be called concurrently.
type Raft struct {
	Options

	// Persistent state (Figure 2).
	hardState HardState
	log       *raftLog

	// Volatile state (Figure 2). lastApplied is the last entry handed out for
	// application. Neither index ever decreases.
	commitIndex uint64
	lastApplied uint64

	role   Role
	leader MemberID // of the current term, if known

	now              time.Duration
	electionDeadline time.Duration
	leaderContact    time.Duration // when the current leader was last heard

	votes map[MemberID]bool // granted to this member as (pre-)candidate

	// Leader only.
	followers         map[MemberID]*follower
	heartbeatDeadline time.Duration

	// handedOut is what the last Output asked to persist, durable what is known
	// to be on disk.
	handedOut, durable durableState

	out Output
}

type durableState struct {
	HardState
	lastIndex uint64
}

// New returns a member that continues from the state recovered from its disk. All
// of that state must be durable.
func New(o Options, s State, now time.Duration) *Raft {
	r := &Raft{
		Options:     o,
		hardState:   s.HardState,
		log:         newLog(s),
		commitIndex: s.Snapshot.LastIncludedIndex,
		lastApplied: s.Snapshot.LastIncludedIndex,
		now:         now,
	}
	r.durable = durableState{r.hardState, r.log.last().Index}
	r.handedOut = r.durable
	r.resetElectionDeadline()
	return r
}

// Status returns the volatile state.
func (r *Raft) Status() Status {
	return Status{
		Role:        r.role,
		CurrentTerm: r.hardState.CurrentTerm,
		Leader:      r.leader,
		CommitIndex: r.commitIndex,
		LastIndex:   r.log.last().Index,
	}
}

// Entry returns the log entry at index, if the log still holds it.
func (r *Raft) Entry(index uint64) (Entry, bool) { return r.log.at(index) }

// Configuration returns the latest configuration in the log.
func (r *Raft) Configuration() Configuration { return r.log.configuration() }

// Propose appends a command to the leader's log and returns its position. The
// command is chosen once an entry with this index and term is committed. Propose
// returns false if this member is not the leader.
func (r *Raft) Propose(command []byte) (index, term uint64, ok bool) {
	if r.role != Leader {
		return 0, 0, false
	}
	e := r.appendAsLeader(EntryCommand, command)
	return e.Index, e.Term, true
}

// Output returns what has to be done now, or false if there is nothing.
func (r *Raft) Output() (Output, bool) {
	if r.role == Leader {
		r.sendNewEntries()
	}
	out := r.out
	r.out = Output{}

	last := r.log.last().Index
	if r.log.unsaved <= last {
		out.Entries = r.log.between(r.log.unsaved, last, maxInt)
		r.log.unsaved = last + 1
	}
	if len(out.Entries) > 0 || r.hardState != r.durable.HardState {
		out.MustPersist = true
		out.HardState = r.hardState
		r.handedOut = durableState{r.hardState, last}
	}
	if r.lastApplied < r.commitIndex {
		out.Committed = r.log.between(r.lastApplied+1, r.commitIndex, maxInt)
		r.lastApplied = r.commitIndex
	}
	return out, out.MustPersist || len(out.Appends)+len(out.Messages)+len(out.Committed) > 0
}

const maxInt = int(^uint(0) >> 1)

// Persisted reports that everything the last Output asked to persist is durable.
// Only now does the member count its own vote and its own copy of an entry.
func (r *Raft) Persisted() {
	r.durable = r.handedOut
	switch {
	case r.role == Candidate && r.durable.HardState == r.hardState:
		r.receiveVote(r.ID)
	case r.role == Leader:
		r.advanceCommitIndex()
	}
}

// Tick tells the member the current time. It must be called at least a few times
// per heartbeat interval, after the messages that have already arrived.
func (r *Raft) Tick(now time.Duration) {
	r.now = now
	switch {
	case r.role == Leader && !r.log.configuration().HasQuorum(r.heardRecently):
		// Check-quorum (thesis §6.2): a leader that cannot commit makes way.
		r.becomeFollower(r.hardState.CurrentTerm, 0)
	case r.role == Leader && now >= r.heartbeatDeadline:
		r.sendHeartbeats()
	case r.role != Leader && now >= r.electionDeadline:
		r.startPreVote()
	}
}

// Step processes a message that arrived at the given time.
func (r *Raft) Step(now time.Duration, m Message) {
	if m.To != r.ID {
		return
	}
	r.now = now
	if m.Term > r.hardState.CurrentTerm && !r.ignoresTermOf(m) {
		r.becomeFollower(m.Term, 0)
	}

	current := m.Term == r.hardState.CurrentTerm
	switch b := m.Body.(type) {
	case PreVote:
		r.handlePreVote(m, b)
	case RequestVote:
		r.handleRequestVote(m, b)
	case AppendEntries:
		r.handleAppendEntries(m, b)
	case PreVoteReply:
		if b.VoteGranted && r.role == PreCandidate && m.Term == r.hardState.CurrentTerm+1 {
			r.receiveVote(m.From)
		}
	case RequestVoteReply:
		if b.VoteGranted && r.role == Candidate && current {
			r.receiveVote(m.From)
		}
	case AppendEntriesReply:
		if r.role == Leader && current {
			r.handleAppendEntriesReply(m.From, b)
		}
	case StaleTerm: // Only its term matters.
	default:
		panic(fmt.Sprintf("raft: unknown message %T", b))
	}
}

// ignoresTermOf reports whether a message with a higher term leaves the current
// term alone: a pre-vote is only a question, a granted pre-vote only repeats it,
// and a member that hears from a leader does not let a candidate disturb it
// (thesis §4.2.3).
func (r *Raft) ignoresTermOf(m Message) bool {
	switch b := m.Body.(type) {
	case PreVote:
		return true
	case PreVoteReply:
		return b.VoteGranted
	case RequestVote:
		return r.hasLeader()
	case RequestVoteReply, AppendEntries, AppendEntriesReply, StaleTerm:
		return false
	default:
		panic(fmt.Sprintf("raft: unknown message %T", b))
	}
}

func (r *Raft) becomeFollower(term uint64, leader MemberID) {
	if term > r.hardState.CurrentTerm {
		r.hardState = HardState{CurrentTerm: term}
	}
	if r.role == Leader {
		r.resetElectionDeadline()
	}
	r.role = Follower
	r.leader = leader
	r.votes = nil
	r.followers = nil
}

func (r *Raft) resetElectionDeadline() {
	t := r.Timing.ElectionTimeout
	r.electionDeadline = r.now + t + time.Duration(r.Rand.Int64N(int64(t)))
}

// send queues a message that must wait until the current state is durable.
func (r *Raft) send(to MemberID, term uint64, b Body) {
	r.out.Messages = append(r.out.Messages, Message{From: r.ID, To: to, Term: term, Body: b})
}
