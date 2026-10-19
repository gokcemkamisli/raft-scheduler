// Package raft implements Raft as a pure state machine: it starts no goroutines and touches no
// clock, network or disk. Names and section numbers follow the extended Raft paper.
package raft

import "time"

// MemberID identifies a member for its whole life. Zero means "no member".
type MemberID uint64

type EntryKind uint8

const (
	EntryCommand EntryKind = iota
	// EntryNoOp lets a new leader commit the entries of earlier terms (§5.4.2, §8).
	EntryNoOp
	EntryConfiguration
)

type Entry struct {
	Index uint64
	Term  uint64
	Kind  EntryKind
	Data  []byte
}

// HardState must survive a crash, like the log (Figure 2).
type HardState struct {
	CurrentTerm uint64
	VotedFor    MemberID
}

type Snapshot struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Configuration     Configuration // in effect at LastIncludedIndex
	State             []byte        // of the state machine
}

type State struct {
	HardState HardState
	Snapshot  Snapshot
	// Entries may start before the end of the snapshot, but not after it.
	Entries []Entry
}

// Message carries the sender's term, but a pre-vote and its granted reply the term that the
// candidate would campaign in. It never changes, even if it waits for the disk while the
// sender moves on to another term.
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

type PreVote struct {
	LastLogIndex uint64
	LastLogTerm  uint64
}

type PreVoteReply struct {
	VoteGranted bool
}

type RequestVote struct {
	LastLogIndex uint64
	LastLogTerm  uint64
	// LeadershipTransfer means that the leader itself wants to be replaced.
	LeadershipTransfer bool
}

type RequestVoteReply struct {
	VoteGranted bool
}

type AppendEntries struct {
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
	Round        uint64 // see Raft.Read
}

type AppendEntriesReply struct {
	Success      bool
	MatchIndex   uint64
	PrevLogIndex uint64
	// ConflictTerm is the follower's term at PrevLogIndex, or 0 if its log is too short.
	// ConflictIndex is the first index of that term, or the index after the last entry.
	ConflictTerm  uint64
	ConflictIndex uint64
	Round         uint64 // of the message that is answered
}

type InstallSnapshot struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Configuration     Configuration
	Offset            int
	Data              []byte
	Done              bool // Data is the last part.
	Round             uint64
}

// InstallSnapshotReply asks for the part at NextOffset. If the follower has everything, it
// sends a successful AppendEntriesReply instead.
type InstallSnapshotReply struct {
	LastIncludedIndex uint64
	Offset            int // of the part that is answered
	NextOffset        int
	Round             uint64
}

// StaleTerm refuses a message of an older term. It says nothing about the log, unlike a failed
// AppendEntriesReply, and the receiver may lead its term when it arrives.
type StaleTerm struct{}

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

// Output must be handled in the order of its fields (docs/design.md, section 3.1).
type Output struct {
	// Appends may be sent before the sync: the leader's term is already durable.
	Appends []Message

	// If MustPersist is set, these must be made durable before the call to Persisted. The
	// Snapshot replaces the whole log, then Entries replace everything from the first one's
	// index on.
	MustPersist bool
	Snapshot    *Snapshot
	HardState   HardState
	Entries     []Entry

	// Messages must not be sent before the sync has returned.
	Messages []Message

	Committed []Entry

	// Reads may be answered after Committed has been applied.
	Reads []ReadID
}

type ReadID uint64

type Role uint8

// A PreCandidate is a follower that asks for pre-votes.
const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

type Status struct {
	Role        Role
	CurrentTerm uint64
	Leader      MemberID // heard from recently, or 0
	BaseIndex   uint64   // The log holds the entries after it.
	CommitIndex uint64
	LastApplied uint64
	LastIndex   uint64
}

// Timing affects progress, never safety.
type Timing struct {
	// ElectionTimeout is the minimum. The actual timeout is drawn from [ElectionTimeout,
	// 2*ElectionTimeout).
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
}
