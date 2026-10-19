package raft

type read struct {
	id    ReadID
	index uint64
	round uint64
}

// Read asks for a linearizable read (thesis §6.4). Its ID appears in Output.Reads, or never if
// the member is deposed. The followers must repeat the number of a round that began after the
// read: older answers prove nothing, because another member may have been elected since.
func (r *Raft) Read() (ReadID, error) {
	if r.role != Leader {
		return 0, ErrNotLeader
	}
	if !r.roundIsNew() {
		r.round++
	}
	r.lastID++
	// Only the no-op shows what earlier leaders have committed. All of that lies before it.
	r.reads = append(r.reads, read{r.lastID, max(r.commitIndex, r.termStart), r.round})
	return r.lastID, nil
}

func (r *Raft) roundIsNew() bool { return r.round > r.roundSent }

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
