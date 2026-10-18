package raft

import (
	"fmt"
	"slices"
	"time"
)

// maxUnanswered bounds the AppendEntries sent to one follower without an answer. A
// heartbeat starts the count again, because the messages may be lost.
const maxUnanswered = 16

// maxHeldBack bounds the entries that a leader keeps for followers slower than the load.
const maxHeldBack = 1 << 16

// follower is what the leader knows about another member.
type follower struct {
	nextIndex  uint64
	matchIndex uint64
	lastHeard  time.Duration
	unanswered int
	round      uint64    // the highest one it has answered
	transfer   *transfer // of a snapshot, if one has begun
}

// transfer goes on with its snapshot even if the leader has a newer one by now. One part
// at a time is on its way.
type transfer struct {
	Snapshot
	offset int // of that part
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.leader = r.ID
	r.votes = nil
	r.termStart = r.appendAsLeader(EntryNoOp, nil).Index
	r.trackFollowers()
	r.heartbeatDeadline = r.now + r.Timing.HeartbeatInterval
}

func (r *Raft) appendAsLeader(kind EntryKind, data []byte) Entry {
	e := Entry{Index: r.log.last().Index + 1, Term: r.hardState.CurrentTerm, Kind: kind, Data: data}
	r.log.append(e)
	return e
}

func (r *Raft) heardRecently(id MemberID) bool {
	return id == r.ID || r.now < r.followers[id].lastHeard+r.Timing.ElectionTimeout
}

// sendNewEntries sends every follower the entries it has not been sent.
func (r *Raft) sendNewEntries() {
	for _, m := range r.log.configuration().Members {
		f := r.followers[m.ID]
		for m.ID != r.ID && f.nextIndex <= r.log.last().Index && f.unanswered < r.allowedUnanswered(f) {
			r.sendNext(m.ID)
		}
	}
}

func (r *Raft) allowedUnanswered(f *follower) int {
	if r.needsSnapshot(f) {
		return 1
	}
	return maxUnanswered
}

// needsSnapshot reports whether the log no longer holds the entries, or the term of the
// entry before them, that the follower needs next.
func (r *Raft) needsSnapshot(f *follower) bool { return f.nextIndex <= r.log.base() }

// passedByFollowers returns the last index that no answering follower needs any more: each
// has it, or gets it with the snapshot on its way. If the leader forgot later entries,
// the follower would need another snapshot after this one, and so on while the load lasts.
func (r *Raft) passedByFollowers() uint64 {
	passed := r.lastApplied
	for _, m := range r.log.configuration().Members {
		if m.ID == r.ID || !r.heardRecently(m.ID) {
			continue
		}
		f := r.followers[m.ID]
		has := f.matchIndex
		if f.transfer != nil {
			has = max(has, f.transfer.LastIncludedIndex)
		}
		passed = min(passed, has)
	}
	return max(passed, r.lastApplied-min(r.lastApplied, maxHeldBack))
}

// sendHeartbeats sends every follower one message, an empty AppendEntries if there
// is nothing new. If an earlier message was lost, the consistency check fails and
// the follower's answer moves nextIndex back.
func (r *Raft) sendHeartbeats() {
	r.heartbeatDeadline = r.now + r.Timing.HeartbeatInterval
	for _, m := range r.log.configuration().Members {
		f := r.followers[m.ID]
		switch {
		case m.ID == r.ID:
		case f.transfer != nil && r.needsSnapshot(f):
			// The part on its way may be lost or just slow. An empty one asks which.
			r.sendPart(m.ID, 0)
		default:
			f.unanswered = 0
			r.sendNext(m.ID)
		}
	}
}

// sendNext sends a follower the next entries or the next part of a snapshot.
func (r *Raft) sendNext(to MemberID) {
	f := r.followers[to]
	f.unanswered++
	if !r.needsSnapshot(f) {
		r.sendAppendEntries(to)
		return
	}
	if f.transfer == nil {
		f.transfer = &transfer{Snapshot: r.snapshot}
	}
	r.sendPart(to, r.ChunkBytes)
}

// sendPart sends up to size bytes from the current position of the transfer.
func (r *Raft) sendPart(to MemberID, size int) {
	t := r.followers[to].transfer
	end := min(t.offset+size, len(t.State))
	r.out.Appends = append(r.out.Appends, Message{
		From: r.ID, To: to, Term: r.hardState.CurrentTerm,
		Body: InstallSnapshot{
			LastIncludedIndex: t.LastIncludedIndex, LastIncludedTerm: t.LastIncludedTerm, Configuration: t.Configuration,
			Offset: t.offset, Data: t.State[t.offset:end:end], Done: end == len(t.State), Round: r.round,
		},
	})
}

func (r *Raft) sendAppendEntries(to MemberID) {
	f := r.followers[to]
	prev, _ := r.log.at(f.nextIndex - 1)
	entries := r.log.from(f.nextIndex, r.MaxAppendBytes)
	f.nextIndex += uint64(len(entries))
	r.out.Appends = append(r.out.Appends, Message{
		From: r.ID, To: to, Term: r.hardState.CurrentTerm,
		Body: AppendEntries{PrevLogIndex: prev.Index, PrevLogTerm: prev.Term, Entries: entries, LeaderCommit: r.commitIndex, Round: r.round},
	})
}

// followSender makes the member a follower of the leader that has sent m. It returns
// false if m is from a deposed one.
func (r *Raft) followSender(m Message) bool {
	if m.Term < r.hardState.CurrentTerm {
		r.send(m.From, r.hardState.CurrentTerm, StaleTerm{})
		return false
	}
	if r.role == Leader {
		panic(fmt.Sprintf("raft: members %d and %d both lead term %d", r.ID, m.From, m.Term))
	}
	r.becomeFollower(m.Term, m.From)
	r.leaderContact = r.now
	r.resetElectionDeadline()
	return true
}

func (r *Raft) handleAppendEntries(m Message, b AppendEntries) {
	if !r.followSender(m) {
		return
	}
	// Committed entries are the same everywhere, so they need no check, and the log
	// may no longer hold them.
	if prev, ok := r.log.at(b.PrevLogIndex); b.PrevLogIndex > r.commitIndex && (!ok || prev.Term != b.PrevLogTerm) {
		reply := AppendEntriesReply{PrevLogIndex: b.PrevLogIndex, ConflictIndex: r.log.last().Index + 1, Round: b.Round}
		if ok {
			reply.ConflictTerm = prev.Term
			reply.ConflictIndex = r.log.firstOfTerm(prev.Index)
		}
		r.send(m.From, m.Term, reply)
		return
	}

	r.appendMissing(b.Entries)
	verified := b.PrevLogIndex + uint64(len(b.Entries))
	r.commitIndex = max(r.commitIndex, min(b.LeaderCommit, verified))
	r.send(m.From, m.Term, AppendEntriesReply{Success: true, MatchIndex: verified, PrevLogIndex: b.PrevLogIndex, Round: b.Round})
}

// appendMissing adds the entries the log does not have. Only an entry that
// conflicts removes what follows it: a delayed duplicate must not (§5.3).
func (r *Raft) appendMissing(entries []Entry) {
	for _, e := range entries {
		if e.Index <= r.commitIndex {
			continue
		}
		if have, ok := r.log.at(e.Index); ok {
			if have.Term == e.Term {
				continue
			}
			r.log.truncate(e.Index)
		}
		r.log.append(e)
	}
}

// answeredBy notes that a follower has answered a message of the given round. It returns
// nil if the member is not in the configuration.
func (r *Raft) answeredBy(id MemberID, round uint64) *follower {
	f := r.followers[id]
	if f != nil {
		f.lastHeard = r.now
		f.round = max(f.round, round)
	}
	return f
}

func (r *Raft) handleAppendEntriesReply(from MemberID, b AppendEntriesReply) {
	f := r.answeredBy(from, b.Round)
	if f == nil {
		return
	}
	f.unanswered = max(0, f.unanswered-1)
	if b.Success {
		f.matchIndex = max(f.matchIndex, b.MatchIndex)
		f.nextIndex = max(f.nextIndex, f.matchIndex+1)
		if f.transfer != nil && f.matchIndex >= f.transfer.LastIncludedIndex {
			f.transfer = nil
		}
		r.advanceCommitIndex()
		return
	}
	if b.PrevLogIndex <= f.matchIndex {
		return // Older than a success that has already arrived.
	}
	next := b.ConflictIndex
	if last := r.log.lastOfTerm(b.ConflictTerm); b.ConflictTerm > 0 && last > 0 {
		next = last + 1
	}
	// The follower refuses everything that was sent behind the conflict too, and those
	// answers know less about it. So nextIndex never moves forward here, or the leader
	// would send the same entries again and again.
	f.nextIndex = max(f.matchIndex+1, min(f.nextIndex, next, b.PrevLogIndex))
}

func (r *Raft) handleInstallSnapshot(m Message, b InstallSnapshot) {
	if !r.followSender(m) {
		return
	}
	// A member that has everything must not go back to the snapshot, however late the
	// message is: it may have acknowledged entries after it. The answer is the same as to
	// entries up to that index, and so is what follows from it.
	have, ok := r.log.at(b.LastIncludedIndex)
	if b.LastIncludedIndex <= r.commitIndex || ok && have.Term == b.LastIncludedTerm {
		r.commitIndex = max(r.commitIndex, b.LastIncludedIndex)
		r.incoming = nil
		r.send(m.From, m.Term, AppendEntriesReply{Success: true, MatchIndex: b.LastIncludedIndex, PrevLogIndex: b.LastIncludedIndex, Round: b.Round})
		return
	}

	// The end of the new snapshot may be lower: another leader may have an older one.
	s := r.incoming
	if s == nil || s.LastIncludedIndex != b.LastIncludedIndex || s.LastIncludedTerm != b.LastIncludedTerm {
		s = &Snapshot{LastIncludedIndex: b.LastIncludedIndex, LastIncludedTerm: b.LastIncludedTerm, Configuration: b.Configuration}
		r.incoming = s
	}
	if b.Offset == len(s.State) {
		s.State = append(s.State, b.Data...)
		if b.Done {
			r.install(*s)
			r.send(m.From, m.Term, AppendEntriesReply{Success: true, MatchIndex: s.LastIncludedIndex, PrevLogIndex: s.LastIncludedIndex, Round: b.Round})
			return
		}
	}
	r.send(m.From, m.Term, InstallSnapshotReply{LastIncludedIndex: s.LastIncludedIndex, Offset: b.Offset, NextOffset: len(s.State), Round: b.Round})
}

// install replaces the whole log. It held no committed entry after the end of the
// snapshot: then it would have held the entry at the end, too.
func (r *Raft) install(s Snapshot) {
	r.incoming = nil
	r.snapshot = s
	r.log = newLog(State{Snapshot: s})
	r.commitIndex, r.lastApplied = s.LastIncludedIndex, s.LastIncludedIndex
	r.out.Snapshot = &s
}

func (r *Raft) handleInstallSnapshotReply(from MemberID, b InstallSnapshotReply) {
	f := r.answeredBy(from, b.Round)
	if f == nil {
		return
	}
	// Only an answer to the part on its way counts. If each one led to another part, every
	// copy of a message would live on until the end of the transfer.
	if t := f.transfer; t != nil && t.LastIncludedIndex == b.LastIncludedIndex && t.offset == b.Offset {
		t.offset = b.NextOffset
		f.unanswered = 0
	}
}

// advanceCommitIndex commits the highest entry that a quorum has made durable, if
// it is from the current term. Entries of earlier terms are committed only
// through a later one (§5.4.2, Figure 8).
func (r *Raft) advanceCommitIndex() {
	members := r.log.configuration().Members
	matched := make([]uint64, len(members))
	for i, m := range members {
		matched[i] = r.matchIndex(m.ID)
	}
	slices.Sort(matched)
	for _, index := range slices.Backward(matched) {
		if index <= r.commitIndex {
			return
		}
		hasEntry := func(id MemberID) bool { return r.matchIndex(id) >= index }
		e, _ := r.log.at(index)
		if e.Term == r.hardState.CurrentTerm && r.log.configuration().HasQuorum(hasEntry) {
			r.commitIndex = index
			if r.log.configurationIndex() <= index && !r.log.configuration().IsVoter(r.ID) {
				// It has led until its own removal was committed (thesis §4.2.2).
				r.becomeFollower(r.hardState.CurrentTerm, 0)
			}
			return
		}
	}
}

// matchIndex returns the last index that is known to be durable on a member.
func (r *Raft) matchIndex(id MemberID) uint64 {
	if id == r.ID {
		return r.durable.lastIndex
	}
	return r.followers[id].matchIndex
}
