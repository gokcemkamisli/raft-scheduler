package raft

import (
	"errors"
	"time"
)

var ErrNoSuccessor = errors.New("no other voter answers")

// successor gets TimeoutNow once. If it is lost, Tick ends the transfer at the deadline.
type successor struct {
	id       MemberID // 0 if there is none
	deadline time.Duration
	told     bool
}

// TransferLeadership chooses the voter with the longest log (thesis §3.10). Until it is
// deposed, or an election timeout has passed, the member refuses proposals and changes.
func (r *Raft) TransferLeadership() error {
	if r.role != Leader {
		return ErrNotLeader
	}
	if r.successor.id != 0 {
		return nil // Repeated calls must not put off the moment at which it goes on.
	}
	var best MemberID
	for _, m := range r.log.configuration().Members {
		if m.ID == r.ID || m.Learner || !r.heardRecently(m.ID) {
			continue
		}
		if best == 0 || r.followers[m.ID].matchIndex > r.followers[best].matchIndex {
			best = m.ID
		}
	}
	if best == 0 {
		return ErrNoSuccessor
	}
	r.successor = successor{id: best, deadline: r.now + r.Timing.ElectionTimeout}
	return nil
}

// tellSuccessor waits until the successor has the whole log, or it could not win.
func (r *Raft) tellSuccessor() {
	s := &r.successor
	if s.id != 0 && !s.told && r.followers[s.id].matchIndex == r.log.last().Index {
		s.told = true
		r.send(s.id, r.hardState.CurrentTerm, TimeoutNow{})
	}
}
