package raft

import (
	"fmt"
	"slices"
	"time"
)

// maxUnanswered bounds the AppendEntries sent to one follower without an answer. A
// heartbeat starts the count again, because the messages may be lost.
const maxUnanswered = 16

// follower is what the leader knows about another member.
type follower struct {
	nextIndex  uint64
	matchIndex uint64
	lastHeard  time.Duration
	unanswered int
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.leader = r.ID
	r.votes = nil
	r.followers = map[MemberID]*follower{}
	for _, m := range r.log.configuration().Members {
		if m.ID != r.ID {
			r.followers[m.ID] = &follower{nextIndex: r.log.last().Index + 1, lastHeard: r.now}
		}
	}
	r.appendAsLeader(EntryNoOp, nil)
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
		for m.ID != r.ID && f.nextIndex <= r.log.last().Index && f.unanswered < maxUnanswered {
			r.sendAppendEntries(m.ID)
			f.unanswered++
		}
	}
}

// sendHeartbeats sends every follower one AppendEntries, empty if there is
// nothing new. If an earlier message was lost, the consistency check fails and
// the follower's answer moves nextIndex back.
func (r *Raft) sendHeartbeats() {
	r.heartbeatDeadline = r.now + r.Timing.HeartbeatInterval
	for _, m := range r.log.configuration().Members {
		if m.ID != r.ID {
			r.followers[m.ID].unanswered = 0
			r.sendAppendEntries(m.ID)
		}
	}
}

func (r *Raft) sendAppendEntries(to MemberID) {
	f := r.followers[to]
	prev, ok := r.log.at(f.nextIndex - 1)
	if !ok {
		panic(fmt.Sprintf("raft: member %d needs entry %d, log starts after %d", to, f.nextIndex-1, r.log.base()))
	}
	entries := r.log.from(f.nextIndex, r.MaxAppendBytes)
	f.nextIndex += uint64(len(entries))
	r.out.Appends = append(r.out.Appends, Message{
		From: r.ID, To: to, Term: r.hardState.CurrentTerm,
		Body: AppendEntries{PrevLogIndex: prev.Index, PrevLogTerm: prev.Term, Entries: entries, LeaderCommit: r.commitIndex},
	})
}

func (r *Raft) handleAppendEntries(m Message, b AppendEntries) {
	if m.Term < r.hardState.CurrentTerm {
		r.send(m.From, r.hardState.CurrentTerm, StaleTerm{})
		return
	}
	if r.role == Leader {
		panic(fmt.Sprintf("raft: members %d and %d both lead term %d", r.ID, m.From, m.Term))
	}
	r.becomeFollower(m.Term, m.From)
	r.leaderContact = r.now
	r.resetElectionDeadline()

	// Committed entries are the same everywhere, so they need no check, and the log
	// may no longer hold them.
	if prev, ok := r.log.at(b.PrevLogIndex); b.PrevLogIndex > r.commitIndex && (!ok || prev.Term != b.PrevLogTerm) {
		reply := AppendEntriesReply{PrevLogIndex: b.PrevLogIndex, ConflictIndex: r.log.last().Index + 1}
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
	r.send(m.From, m.Term, AppendEntriesReply{Success: true, MatchIndex: verified, PrevLogIndex: b.PrevLogIndex})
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

func (r *Raft) handleAppendEntriesReply(from MemberID, b AppendEntriesReply) {
	f := r.followers[from]
	if f == nil {
		return
	}
	f.lastHeard = r.now
	f.unanswered = max(0, f.unanswered-1)
	if b.Success {
		f.matchIndex = max(f.matchIndex, b.MatchIndex)
		f.nextIndex = max(f.nextIndex, f.matchIndex+1)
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
	// The conflict lies at or before PrevLogIndex, so nextIndex moves back.
	f.nextIndex = max(f.matchIndex+1, min(next, b.PrevLogIndex))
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
