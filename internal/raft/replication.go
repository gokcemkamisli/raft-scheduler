package raft

import (
	"fmt"
	"slices"
	"time"
)

// maxUnanswered bounds the AppendEntries on their way to a follower until the next heartbeat.
const maxUnanswered = 16

// maxHeldBack bounds the bytes that a leader keeps for slow followers.
const maxHeldBack = 128 << 20

type follower struct {
	nextIndex  uint64
	matchIndex uint64
	lastHeard  time.Duration // counts from the election, or from when it was added
	answered   bool
	unanswered int
	round      uint64    // the highest one it has answered
	transfer   *transfer // of a snapshot, if one has begun
}

// transfer goes on with its snapshot even if there is a newer one, one part at a time.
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
	r.atHeartbeat = [2]uint64{r.termStart, r.termStart}
}

func (r *Raft) appendAsLeader(kind EntryKind, data []byte) Entry {
	e := Entry{Index: r.log.last().Index + 1, Term: r.hardState.CurrentTerm, Kind: kind, Data: data}
	r.log.append(e)
	return e
}

func (r *Raft) heardRecently(id MemberID) bool {
	return id == r.ID || r.now < r.followers[id].lastHeard+r.Timing.ElectionTimeout
}

// answers does not trust a member that has been silent since the election.
func (r *Raft) answers(id MemberID) bool {
	return r.heardRecently(id) && (id == r.ID || r.followers[id].answered)
}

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

func (r *Raft) needsSnapshot(f *follower) bool { return f.nextIndex <= r.log.base() }

// passedByFollowers returns the last index that no answering follower needs. If the leader
// forgot later entries, a follower would need one snapshot after another under load.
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
	return max(passed, r.log.baseFor(r.lastApplied, maxHeldBack))
}

// sendHeartbeats also finds lost messages: the consistency check fails and nextIndex goes
// back.
func (r *Raft) sendHeartbeats() {
	r.heartbeatDeadline = r.now + r.Timing.HeartbeatInterval
	r.atHeartbeat = [2]uint64{r.atHeartbeat[1], r.log.last().Index}
	for _, m := range r.log.configuration().Members {
		f := r.followers[m.ID]
		switch {
		case m.ID == r.ID:
		case f.transfer != nil && r.needsSnapshot(f):
			// The part may be lost or just slow. An empty one asks which.
			r.sendPart(m.ID, 0)
		default:
			f.unanswered = 0
			r.sendNext(m.ID)
		}
	}
}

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

// followSender returns false if m is from a deposed leader.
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
	// Committed entries are the same everywhere, and the log may no longer hold them.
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

// appendMissing removes entries only on a conflict: a delayed duplicate must not (§5.3).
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

func (r *Raft) answeredBy(id MemberID, round uint64) *follower {
	f := r.followers[id]
	if f != nil {
		f.lastHeard, f.answered = r.now, true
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
	// The follower also refuses what was sent behind the conflict, and those answers know
	// less. If nextIndex went forward here, the leader would send the same entries again and
	// again.
	f.nextIndex = max(f.matchIndex+1, min(f.nextIndex, next, b.PrevLogIndex))
}

func (r *Raft) handleInstallSnapshot(m Message, b InstallSnapshot) {
	if !r.followSender(m) {
		return
	}
	// A member that has everything must not go back to the snapshot: it may have acknowledged
	// entries after it.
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

// install replaces the whole log. It held no committed entry after the snapshot, or it would
// have held the entry at its end too.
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
	// Only the part on its way counts, or every copy of a message would live on until the
	// transfer ends.
	if t := f.transfer; t != nil && t.LastIncludedIndex == b.LastIncludedIndex && t.offset == b.Offset {
		t.offset = b.NextOffset
		f.unanswered = 0
	}
}

// advanceCommitIndex commits entries of earlier terms only through one of its own (§5.4.2,
// Figure 8).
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

func (r *Raft) matchIndex(id MemberID) uint64 {
	if id == r.ID {
		return r.durable.lastIndex
	}
	return r.followers[id].matchIndex
}
