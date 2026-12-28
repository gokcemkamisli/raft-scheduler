package sim

type Situation string

// These count only if a member crashes there.
const (
	AppendSentNotSynced  Situation = "leader has sent entries it has not synced"
	HalfWritten          Situation = "batch written in part"
	WrittenNotSynced     Situation = "batch written, not synced"
	VoteSyncedNotSent    Situation = "vote synced, not sent"
	EntriesSyncedNotSent Situation = "entries synced, answer not sent"
	SegmentNotDurable    Situation = "new segment synced, its name not"
	SaveNotSynced        Situation = "saving: part written, not synced"
	SaveNotRenamed       Situation = "saving: snapshot synced, not renamed"
	InstallNotSynced     Situation = "installing: part written, not synced"
	InstallNotRenamed    Situation = "installing: snapshot synced, not renamed"
	SnapshotNotDurable   Situation = "snapshot renamed, directory not synced"
	SegmentNotRemoved    Situation = "snapshot in place, old segments not removed"
	// Recovery replaces the snapshot and the last segment by copies.
	CopyNotSynced  Situation = "recovery: copy written, not synced"
	CopyNotRenamed Situation = "recovery: copy synced, not renamed"
	CopyNotDurable Situation = "recovery: copy renamed, directory not synced"
)

var crashPoints = []Situation{AppendSentNotSynced, HalfWritten, WrittenNotSynced, VoteSyncedNotSent, EntriesSyncedNotSent, SegmentNotDurable,
	SaveNotSynced, SaveNotRenamed, InstallNotSynced, InstallNotRenamed, SnapshotNotDurable, SegmentNotRemoved,
	CopyNotSynced, CopyNotRenamed, CopyNotDurable}

const (
	LeaderElected       Situation = "a leader is elected, no old entry is on a minority"
	LeaderAtRisk        Situation = "a leader is elected with an old entry on a minority"
	TornBatch           Situation = "a torn batch is discarded"
	OldTermOnMajority   Situation = "Figure 8: a later leader brings an old entry to a majority, but none of its own"
	OldTermOverwritten  Situation = "Figure 8: such an entry is overwritten"
	ConflictOverwritten Situation = "a follower replaces conflicting entries"
	TwoLeaders          Situation = "two leaders in different terms"
	SplitVote           Situation = "several candidates, no leader in the term"
	VotesInTwoTerms     Situation = "one turn grants votes in two terms"
	QuorumLost          Situation = "a leader without a quorum steps down"
	OutcomeUnknown      Situation = "a deposed leader leaves a proposal open"
	PreVoteRefused      Situation = "a pre-vote is refused while a leader is alive"
	OldTermMessage      Situation = "a message of an old term arrives"
	EntriesRejected     Situation = "a follower rejects entries that do not fit its log"
	AllDown             Situation = "all members are down"
	SnapshotInstalled   Situation = "a follower installs a snapshot"
	OldSnapshot         Situation = "a snapshot arrives that ends before the log begins"
	ReadAnswered        Situation = "a read is answered"
	ReadRefused         Situation = "a deposed leader leaves a read open"
	RetryAnswered       Situation = "a repeated command gets its first result"
	LateCopyRefused     Situation = "a copy of a command arrives after a later command"
	DiskFailed          Situation = "a member stops because its disk failed"
	PowerLossAfterError Situation = "power loss after an earlier disk failure"
	DamageFound         Situation = "a member finds damage and stops for good"

	ChangeProposed     Situation = "a leader begins a change of the members"
	RemovalProposed    Situation = "a leader begins to remove a voter"
	ChangeInherited    Situation = "a leader is elected with an uncommitted change of the members"
	ChangeOverwritten  Situation = "an uncommitted change of the members is overwritten"
	RemovedMemberLeads Situation = "a member wins an election although its log ends its membership"
	LeaderRemoved      Situation = "a leader steps down because its removal is committed"
	TransferBegun      Situation = "a leader hands over its leadership"
	SuccessorElected   Situation = "a chosen successor is elected"
	LateTimeoutNow     Situation = "a successor is told to campaign after its leader is gone"

	TaskRetried                Situation = "a task gets another attempt"
	LeaseRanOut                Situation = "a lease expires"
	AttemptRanOut              Situation = "an attempt takes too long, although its lease is renewed"
	ExpiredTooLate             Situation = "an expiry comes after the lease was renewed"
	RenewedTooLate             Situation = "a renewal comes after the lease has ended"
	CompletedAfterReassignment Situation = "a completion comes after its task was given to another worker"
	CompletedAfterCancel       Situation = "a completion comes after its workflow was cancelled"
	ClaimRepeated              Situation = "a repeated claim gets the lease it already has"
	ClaimFoundNothing          Situation = "a claim finds nothing when it is applied"
	PolledAgain                Situation = "a claim waits in vain"
	RefusedForSpace            Situation = "a workflow is refused for lack of space"
	RefusalRepeated            Situation = "a copy of a refused submission is refused again"
	KeyFound                   Situation = "a submission finds the workflow that has its key"
	KeyRefused                 Situation = "a key is refused because its workflow has other tasks"
	Upgraded                   Situation = "the state machine gets a new version"
	SessionTimedOut            Situation = "an idle session ends"
	TooManySessions            Situation = "a session is refused because there are too many"
	WorkflowRemoved            Situation = "a finished workflow is removed"
)

func Situations() []Situation {
	return append([]Situation{
		LeaderElected, LeaderAtRisk, TornBatch, OldTermOnMajority, OldTermOverwritten, ConflictOverwritten, TwoLeaders,
		SplitVote, VotesInTwoTerms, QuorumLost, OutcomeUnknown, PreVoteRefused, OldTermMessage, EntriesRejected, AllDown,
		SnapshotInstalled, OldSnapshot, ReadAnswered, ReadRefused, RetryAnswered, LateCopyRefused, DiskFailed, PowerLossAfterError, DamageFound,
		ChangeProposed, RemovalProposed, ChangeInherited, ChangeOverwritten, RemovedMemberLeads, LeaderRemoved, TransferBegun, SuccessorElected, LateTimeoutNow,
		TaskRetried, LeaseRanOut, AttemptRanOut, ExpiredTooLate, RenewedTooLate, CompletedAfterReassignment, CompletedAfterCancel,
		ClaimRepeated, ClaimFoundNothing, PolledAgain, RefusedForSpace, RefusalRepeated, KeyFound, KeyRefused, Upgraded, SessionTimedOut, TooManySessions, WorkflowRemoved,
	}, crashPoints...)
}
