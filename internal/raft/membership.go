package raft

import (
	"errors"
	"slices"
)

var (
	// ErrNotReady means that the change has to wait: for an earlier one, for a commit of the
	// new leader, for a learner that is behind, or for voters that do not answer.
	ErrNotReady         = errors.New("not ready for this change of the members, try again later")
	ErrImpossibleChange = errors.New("the change does not fit the current members")
)

// maxPromotionLag bounds what a new voter may lack, because a quorum may depend on it at once.
const maxPromotionLag = 100

type ChangeKind uint8

const (
	AddLearner ChangeKind = iota + 1
	Promote
	Remove
)

// Change affects at most one voter, so quorums before and after it overlap (thesis §4.1).
type Change struct {
	Kind    ChangeKind
	ID      MemberID
	Address string // for AddLearner
}

// ProposeChange takes effect at once, but may be lost until it is committed.
func (r *Raft) ProposeChange(c Change) (index, term uint64, err error) {
	if r.role != Leader || r.successor.id != 0 {
		return 0, 0, ErrNotLeader
	}
	// Two leaders must not change the same configuration in different ways. An entry of this
	// term proves that no change of an earlier leader is still to come.
	if r.log.configurationIndex() > r.commitIndex || r.commitIndex < r.termStart {
		return 0, 0, ErrNotReady
	}
	next, err := r.after(c)
	if err != nil {
		return 0, 0, err
	}
	e := r.appendAsLeader(EntryConfiguration, next.Encode())
	r.trackFollowers()
	return e.Index, e.Term, nil
}

func (r *Raft) after(c Change) (Configuration, error) {
	members := slices.Clone(r.log.configuration().Members)
	i := slices.IndexFunc(members, func(m Member) bool { return m.ID == c.ID })
	switch {
	case c.Kind == AddLearner && i < 0 && c.ID != 0:
		members = append(members, Member{ID: c.ID, Address: c.Address, Learner: true})
	case c.Kind == Promote && i >= 0 && members[i].Learner:
		if !r.caughtUp(c.ID) {
			return Configuration{}, ErrNotReady
		}
		members[i].Learner = false
	case c.Kind == Remove && i >= 0:
		members = slices.Delete(members, i, i+1)
	default:
		return Configuration{}, ErrImpossibleChange
	}
	next := Configuration{Members: members}
	if !slices.ContainsFunc(members, func(m Member) bool { return !m.Learner }) {
		return Configuration{}, ErrImpossibleChange // Nobody could ever commit it.
	}
	// Otherwise the rest might never commit the change, nor elect a leader again.
	if c.Kind != AddLearner && !next.HasQuorum(r.heardRecently) {
		return Configuration{}, ErrNotReady
	}
	return next, nil
}

// caughtUp requires the entry that added the learner: before that it may belong to no cluster
// and drop requests for its vote.
func (r *Raft) caughtUp(id MemberID) bool {
	matchIndex := r.followers[id].matchIndex
	return r.heardRecently(id) && matchIndex >= r.log.configurationIndex() && matchIndex+maxPromotionLag >= r.log.last().Index
}

// trackFollowers must run right after an entry was appended: a new follower is sent it at
// once.
func (r *Raft) trackFollowers() {
	followers := map[MemberID]*follower{}
	for _, m := range r.log.configuration().Members {
		switch f := r.followers[m.ID]; {
		case m.ID == r.ID:
		case f != nil:
			followers[m.ID] = f
		default:
			followers[m.ID] = &follower{nextIndex: r.log.last().Index, lastHeard: r.now}
		}
	}
	r.followers = followers
}

// mayCampaign accepts a member that is being removed, because it can be the only one with the
// newest entry. It must not ask for the last committed configuration: after a restart that may
// be an old one without this member.
func (r *Raft) mayCampaign() bool {
	return r.log.configuration().IsVoter(r.ID) ||
		r.log.configurationIndex() > r.commitIndex && r.log.previousConfiguration().IsVoter(r.ID)
}
