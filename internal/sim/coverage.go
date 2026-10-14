package sim

// Situation is something a run should get into. The faults of a plan can wait for
// one, and a campaign counts how often each occurs.
type Situation string

// Crash points. A run counts one only if a member crashes there.
const (
	AppendSentNotSynced  Situation = "leader has sent entries it has not synced"
	HalfWritten          Situation = "batch written in part"
	WrittenNotSynced     Situation = "batch written, not synced"
	VoteSyncedNotSent    Situation = "vote synced, not sent"
	EntriesSyncedNotSent Situation = "entries synced, answer not sent"
	Recovering           Situation = "recovering the log"
)

var crashPoints = []Situation{AppendSentNotSynced, HalfWritten, WrittenNotSynced, VoteSyncedNotSent, EntriesSyncedNotSent, Recovering}

// Situations that count whenever they occur.
const (
	LeaderElected       Situation = "a leader is elected, its entries are on a majority"
	LeaderAtRisk        Situation = "a leader is elected with an old entry on a minority"
	TornBatch           Situation = "a torn batch is discarded"
	OldTermOnMajority   Situation = "Figure 8: a later leader brings an old entry to a majority, but none of its own"
	OldTermOverwritten  Situation = "Figure 8: such an entry is overwritten"
	ConflictOverwritten Situation = "a follower replaces conflicting entries"
	TwoLeaders          Situation = "two leaders in different terms"
	SplitVote           Situation = "several candidates, no leader in the term"
	VotesInTwoTerms     Situation = "one turn grants votes in two terms"
	QuorumLost          Situation = "a leader without a quorum steps down"
	OutcomeUnknown      Situation = "a deposed leader has waiting proposals"
	PreVoteRefused      Situation = "a pre-vote is refused because of a live leader"
	OldTermMessage      Situation = "a message of an old term arrives"
	EntriesRejected     Situation = "a follower rejects entries that do not fit its log"
)

// Situations returns every situation a campaign must reach.
func Situations() []Situation {
	return append([]Situation{
		LeaderElected, LeaderAtRisk, TornBatch, OldTermOnMajority, OldTermOverwritten, ConflictOverwritten, TwoLeaders,
		SplitVote, VotesInTwoTerms, QuorumLost, OutcomeUnknown, PreVoteRefused, OldTermMessage, EntriesRejected,
	}, crashPoints...)
}
