package raft

// hasLeader reports whether the member is the leader or heard from it within the
// minimum election timeout.
func (r *Raft) hasLeader() bool {
	return r.role == Leader ||
		r.leader != 0 && r.now < r.leaderContact+r.Timing.ElectionTimeout
}

// upToDate reports whether a log that ends with the given entry is at least as up
// to date as this member's (§5.4.1).
func (r *Raft) upToDate(lastLogIndex, lastLogTerm uint64) bool {
	last := r.log.last()
	return lastLogTerm > last.Term || lastLogTerm == last.Term && lastLogIndex >= last.Index
}

func (r *Raft) startPreVote() {
	r.resetElectionDeadline()
	if !r.mayCampaign() {
		return
	}
	r.role = PreCandidate
	r.leader = 0
	r.votes = map[MemberID]bool{}
	last := r.log.last()
	r.sendToVoters(r.hardState.CurrentTerm+1, PreVote{LastLogIndex: last.Index, LastLogTerm: last.Term})
	// Nothing durable depends on a pre-vote, so the own one counts at once.
	r.receiveVote(r.ID)
}

func (r *Raft) startElection(leadershipTransfer bool) {
	r.resetElectionDeadline()
	r.role = Candidate
	r.leader = 0
	r.votes = map[MemberID]bool{}
	r.hardState = HardState{CurrentTerm: r.hardState.CurrentTerm + 1, VotedFor: r.ID}
	last := r.log.last()
	r.sendToVoters(r.hardState.CurrentTerm, RequestVote{LastLogIndex: last.Index, LastLogTerm: last.Term, LeadershipTransfer: leadershipTransfer})
	// The own vote counts when it is durable; see Persisted.
}

func (r *Raft) sendToVoters(term uint64, b Body) {
	for _, m := range r.log.configuration().Members {
		if m.ID != r.ID && !m.Learner {
			r.send(m.ID, term, b)
		}
	}
}

func (r *Raft) receiveVote(from MemberID) {
	r.votes[from] = true
	if !r.log.configuration().HasQuorum(func(id MemberID) bool { return r.votes[id] }) {
		return
	}
	if r.role == PreCandidate {
		r.startElection(false)
	} else {
		r.becomeLeader()
	}
}

func (r *Raft) handlePreVote(m Message, b PreVote) {
	if m.Term > r.hardState.CurrentTerm && !r.hasLeader() && r.upToDate(b.LastLogIndex, b.LastLogTerm) {
		r.send(m.From, m.Term, PreVoteReply{VoteGranted: true})
		return
	}
	r.send(m.From, r.hardState.CurrentTerm, PreVoteReply{})
}

func (r *Raft) handleRequestVote(m Message, b RequestVote) {
	if m.Term > r.hardState.CurrentTerm {
		return // Step kept the term, because there is a leader and this is no transfer.
	}
	granted := m.Term == r.hardState.CurrentTerm &&
		(r.hardState.VotedFor == 0 || r.hardState.VotedFor == m.From) &&
		r.upToDate(b.LastLogIndex, b.LastLogTerm)
	if granted {
		r.hardState.VotedFor = m.From
		r.resetElectionDeadline()
	}
	r.send(m.From, r.hardState.CurrentTerm, RequestVoteReply{VoteGranted: granted})
}
