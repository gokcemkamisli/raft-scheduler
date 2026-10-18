package raft

import (
	"errors"
	"slices"
)

var (
	// ErrNotReady means that a change of the members has to wait: for an earlier change, for
	// the first commit of a new leader, for a learner that is behind, or for voters that do
	// not answer.
	ErrNotReady = errors.New("not ready for this change of the members, try again later")
	// ErrImpossibleChange means that the change does not fit the current members.
	ErrImpossibleChange = errors.New("the change does not fit the current members")
)

// maxPromotionLag is how many entries a learner may lack when it becomes a voter. A quorum
// may depend on it from then on.
const maxPromotionLag = 100

// ChangeKind is what a Change does.
type ChangeKind uint8

const (
	// AddLearner adds a member that receives the log but does not vote.
	AddLearner ChangeKind = iota + 1
	// Promote makes a learner a voter.
	Promote
	// Remove removes a voter or a learner.
	Remove
)

// Change is one step to another configuration. It affects at most one voter, so any
// quorums before and after it have a member in common (thesis §4.1).
type Change struct {
	Kind    ChangeKind
	ID      MemberID
	Address string // for AddLearner
}

// ProposeChange appends the configuration after a change to the leader's log and returns
// its position. It takes effect at once, but may be lost until it is committed. The error
// is ErrNotLeader, ErrNotReady, ErrImpossibleChange or nil.
func (r *Raft) ProposeChange(c Change) (index, term uint64, err error) {
	if r.role != Leader || r.successor.id != 0 {
		return 0, 0, ErrNotLeader
	}
	// Two leaders must not go on from the same configuration with different changes, or
	// both could find a quorum. So the last change has to be committed, and an entry of
	// this term too: it proves that no change of an earlier leader is still to come.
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

// after returns the configuration after a change.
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
	// With another voter gone, those that are left might never commit the change, and never
	// elect a leader again. Adding a learner leaves the quorum as it is.
	if c.Kind != AddLearner && !next.HasQuorum(r.heardRecently) {
		return Configuration{}, ErrNotReady
	}
	return next, nil
}

// caughtUp reports whether a learner can become a voter. It must have the latest
// configuration, and with it the entry that added it: before that it may belong to no
// cluster yet, and such a member drops requests for its vote.
func (r *Raft) caughtUp(id MemberID) bool {
	matchIndex := r.followers[id].matchIndex
	return r.heardRecently(id) && matchIndex >= r.log.configurationIndex() && matchIndex+maxPromotionLag >= r.log.last().Index
}

// trackFollowers makes followers match the latest configuration. It is called right after
// an entry was appended. A new follower is sent that entry at once, and its answer tells
// what it lacks.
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

// mayCampaign reports whether the member is a voter. While the last change may still be
// lost, being one before it is enough: a member that is being removed can be the only one
// that has the newest entry, and then nobody else can win. It still needs a quorum of the
// latest configuration, in which its own vote does not count.
//
// This must not ask for the last configuration that is known to be committed. After a
// restart, that may be an old one without this member.
func (r *Raft) mayCampaign() bool {
	return r.log.configuration().IsVoter(r.ID) ||
		r.log.configurationIndex() > r.commitIndex && r.log.previousConfiguration().IsVoter(r.ID)
}
