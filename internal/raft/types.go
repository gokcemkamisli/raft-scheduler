// Package raft implements the Raft consensus algorithm as a pure state machine.
//
// A Raft value takes messages, proposals and the passage of time as input and
// returns, through Output, what its owner has to do. It starts no goroutines and
// does not touch the clock, the network or the disk.
//
// Names and section numbers follow the extended Raft paper.
package raft

import "time"

// MemberID identifies a member for its whole life. Zero means "no member".
type MemberID uint64

// EntryKind tells who interprets the data of an entry.
type EntryKind uint8

const (
	// EntryCommand carries a command for the replicated state machine.
	EntryCommand EntryKind = iota
	// EntryNoOp is appended by a new leader so that it can commit the entries
	// of earlier terms (§5.4.2, §8).
	EntryNoOp
	// EntryConfiguration carries an encoded Configuration.
	EntryConfiguration
)

// Entry is one position of the replicated log.
type Entry struct {
	Index uint64
	Term  uint64
	Kind  EntryKind
	Data  []byte
}

// HardState is the part of the state that must survive a crash, besides the log
// (Figure 2).
type HardState struct {
	CurrentTerm uint64
	VotedFor    MemberID
}

// Snapshot replaces a prefix of the log (§7).
type Snapshot struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Configuration     Configuration // in effect at LastIncludedIndex
	State             []byte        // of the state machine
}

// State is what a member recovers from its disk.
type State struct {
	HardState HardState
	Snapshot  Snapshot
	// Entries continue the snapshot. They may start before its end, but not after it.
	Entries []Entry
}

// Message is sent from one member to another. Term is the sender's current term,
// except for a pre-vote and its granted reply, which carry the term that the
// candidate would campaign in.
//
// A message never changes after it was created, even if it waits for the disk
// while the sender moves on to another term.
type Message struct {
	From MemberID
	To   MemberID
	Term uint64
	Body Body
}

// Body is one of the message types below.
//
//sumtype:decl
type Body interface{ isBody() }

// PreVote asks whether the sender could win an election (thesis §9.6).
type PreVote struct {
	LastLogIndex uint64
	LastLogTerm  uint64
}

// PreVoteReply answers PreVote. A granted reply repeats the term of the request.
type PreVoteReply struct {
	VoteGranted bool
}

// RequestVote asks for a vote (§5.2).
type RequestVote struct {
	LastLogIndex uint64
	LastLogTerm  uint64
	// LeadershipTransfer means that the leader itself wants to be replaced, so that it is
	// no reason to refuse.
	LeadershipTransfer bool
}

// RequestVoteReply answers RequestVote.
type RequestVoteReply struct {
	VoteGranted bool
}

// AppendEntries replicates entries and serves as heartbeat (§5.3).
type AppendEntries struct {
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
	Round        uint64 // see Raft.Read
}

// AppendEntriesReply answers AppendEntries. MatchIndex is set on success, the
// conflict fields on failure.
type AppendEntriesReply struct {
	Success      bool
	MatchIndex   uint64
	PrevLogIndex uint64
	// ConflictTerm is the follower's term at PrevLogIndex, or 0 if its log is
	// too short. ConflictIndex is the first index the follower has of that term,
	// or the index after its last entry.
	ConflictTerm  uint64
	ConflictIndex uint64
	Round         uint64 // of the message that is answered
}

// InstallSnapshot carries a part of the leader's snapshot to a follower that needs
// entries the leader no longer has (§7). It serves as heartbeat too.
type InstallSnapshot struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Configuration     Configuration
	Offset            int
	Data              []byte
	Done              bool // Data is the last part.
	Round             uint64
}

// InstallSnapshotReply asks for the part at NextOffset. A follower that has everything
// up to LastIncludedIndex answers with a successful AppendEntriesReply instead.
type InstallSnapshotReply struct {
	LastIncludedIndex uint64
	Offset            int // of the part that is answered
	NextOffset        int
	Round             uint64
}

// StaleTerm refuses an AppendEntries or InstallSnapshot of an older term. It is not a failed
// AppendEntriesReply, because it says nothing about the log: it carries the term of
// the member that refuses, and by the time it arrives the receiver may lead that term.
type StaleTerm struct{}

// TimeoutNow asks the leader's chosen successor to campaign at once (thesis §3.10).
type TimeoutNow struct{}

func (StaleTerm) isBody()            {}
func (TimeoutNow) isBody()           {}
func (PreVote) isBody()              {}
func (PreVoteReply) isBody()         {}
func (RequestVote) isBody()          {}
func (RequestVoteReply) isBody()     {}
func (AppendEntries) isBody()        {}
func (AppendEntriesReply) isBody()   {}
func (InstallSnapshot) isBody()      {}
func (InstallSnapshotReply) isBody() {}

// Output is what the owner of a Raft value has to do. The fields are listed in
// the order in which they must be handled. Handling them in another order breaks
// Raft; docs/design.md, section 3.1, says why.
type Output struct {
	// Appends holds the AppendEntries and InstallSnapshot messages of a leader. They may
	// be sent at once: the leader's term is already durable, and followers may write the
	// entries while the leader does.
	Appends []Message

	// If MustPersist is set, Snapshot, HardState and Entries must be made durable, and
	// then Persisted must be called. A Snapshot that is not nil replaces the whole log.
	// After that, Entries replace everything from the first one's index on.
	MustPersist bool
	Snapshot    *Snapshot
	HardState   HardState
	Entries     []Entry

	// Messages promise something about durable state. They must not be sent
	// before the sync has returned.
	Messages []Message

	// Committed entries must be applied in order, after the state of Snapshot has
	// replaced that of the state machine.
	Committed []Entry

	// Reads may be answered now, after Committed has been applied.
	Reads []ReadID
}

// ReadID names a read that Raft.Read has accepted.
type ReadID uint64

// Role is the role of a member in its current term.
type Role uint8

// The roles of §5.1. A PreCandidate is a follower that asks for pre-votes.
const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Status is a snapshot of the volatile state, for observers.
type Status struct {
	Role        Role
	CurrentTerm uint64
	Leader      MemberID // heard from recently, or 0
	BaseIndex   uint64   // The log holds the entries after it.
	CommitIndex uint64
	LastApplied uint64
	LastIndex   uint64
}

// Timing holds the timing parameters. They affect progress, never safety.
type Timing struct {
	// ElectionTimeout is the shortest time without a leader after which a member
	// campaigns. The actual timeout is drawn from [ElectionTimeout,
	// 2*ElectionTimeout) each time.
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
}
