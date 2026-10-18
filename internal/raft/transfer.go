package raft

import (
	"errors"
	"time"
)

// ErrNoSuccessor means that no other voter has answered recently.
var ErrNoSuccessor = errors.New("no other voter answers")

// successor is the voter that a leader hands its leadership to. It stays a member, because
// the leader refuses changes meanwhile. TimeoutNow is sent once. If it is lost, Tick ends
// the transfer at the deadline.
type successor struct {
	id       MemberID // 0 if there is none
	deadline time.Duration
	told     bool
}

// TransferLeadership makes the voter with the longest log the next leader (thesis §3.10).
// This member refuses proposals and changes with ErrNotLeader until it is deposed. If that
// has not happened within an election timeout, it goes on as before. The error is ErrNotLeader, ErrNoSuccessor or nil.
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

// tellSuccessor lets the successor campaign once it has the whole log. Without the last
// entries it could not win.
func (r *Raft) tellSuccessor() {
	s := &r.successor
	if s.id != 0 && !s.told && r.followers[s.id].matchIndex == r.log.last().Index {
		s.told = true
		r.send(s.id, r.hardState.CurrentTerm, TimeoutNow{})
	}
}
