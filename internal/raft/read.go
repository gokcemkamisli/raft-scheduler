package raft

// read waits until the member has proved that it was still the leader after the read
// arrived, and has applied everything that was committed by then (thesis §6.4).
type read struct {
	id    ReadID
	index uint64
	round uint64
}

// Read asks for a linearizable read of the state machine. The read may be answered when
// its ID is in Output.Reads. If the member loses its leadership before that, the ID never
// appears. Read returns false if this member is not the leader.
//
// The proof is a round: messages to the followers carry its number, and they repeat it. An
// answer to an earlier round proves nothing, because another member may have been elected
// since. Reads that arrive before the next Output share a round.
func (r *Raft) Read() (ReadID, bool) {
	if r.role != Leader {
		return 0, false
	}
	if !r.roundIsNew() {
		r.round++
	}
	r.lastID++
	// Before the no-op is committed, the member may not know what earlier leaders have
	// committed. All of that lies before the no-op.
	r.reads = append(r.reads, read{r.lastID, max(r.commitIndex, r.termStart), r.round})
	return r.lastID, true
}

// roundIsNew reports whether no message with the current round has left this member yet.
func (r *Raft) roundIsNew() bool { return r.round > r.roundSent }

// sendRound sends a new round to the followers. If it gets lost, the next heartbeat
// carries it again.
func (r *Raft) sendRound() {
	if !r.roundIsNew() {
		return
	}
	r.roundSent = r.round
	for _, m := range r.log.configuration().Members {
		if m.ID != r.ID && r.followers[m.ID].unanswered < r.allowedUnanswered(r.followers[m.ID]) {
			r.sendNext(m.ID)
		}
	}
}

// confirmedReads removes and returns the reads that may be answered.
func (r *Raft) confirmedReads() (ids []ReadID) {
	for len(r.reads) > 0 {
		next := r.reads[0]
		answered := func(id MemberID) bool { return id == r.ID || r.followers[id].round >= next.round }
		if next.index > r.lastApplied || !r.log.configuration().HasQuorum(answered) {
			break
		}
		ids = append(ids, next.id)
		r.reads = r.reads[1:]
	}
	return ids
}
