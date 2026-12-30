# Design

Paper references (§) are to the extended Raft paper, "In Search of an
Understandable Consensus Algorithm". "Thesis" is Ongaro's dissertation,
"Consensus: Bridging Theory and Practice".

## Overview

**The main idea.** Raft and the scheduler are pure state machines. They take an input
and return what has to be done: write this, send that, apply this entry. One small
piece of code, the replica, does it in one fixed order. Clock, network and disk sit
below the replica and can be replaced. So a whole cluster runs in one goroutine from
one seed, on the code that ships, and can be crashed between any two effects.

**One command, from client to result.** A worker reports that its task is done:

1. The worker library sends `CompleteTask(task, token)` with its session and `seq` to
   the leader.
2. The leader appends it to its log and sends it to the followers, while it writes
   and syncs its own copy.
3. Each follower writes, syncs, and only then answers.
4. Once a majority has it on disk, the entry is committed. Every member applies it.
5. The session check drops it if it is a duplicate. The scheduler compares the token
   with the active lease and records the result, or answers `StaleLease`.
6. The leader answers the worker. If the leader died before that, the worker sends the
   same `seq` to the next leader and gets the stored result.

**Where to read what.**

| Question | Section |
|----------|---------|
| What is promised, and against which faults? | 1, 2 |
| In which order do effects run, and why? | 3.1, 4.3, 5.1 |
| Elections, reads, membership | 4 |
| Torn writes, damage, failed syncs, snapshots | 6 |
| Leases, timers, retries, fencing | 7 |
| How is it tested? | 8 |
| gRPC, Kubernetes, measurements | 9, 10 |

## 1. What this is

A scheduler for workflows. A workflow is a directed acyclic graph of tasks.
Clients submit workflows, workers claim tasks, run them and report the result.
The scheduler is a deterministic state machine replicated by a Raft
implementation written for this repository.

One Raft group holds everything. State fits in memory on every member.

### 1.1 Guarantees

These hold under every fault in section 2, for any timing and any clock.

| ID | Guarantee |
|----|-----------|
| G1 | An acknowledged command is never lost, and all members apply the same commands in the same order. |
| G2 | Submit, cancel, get, renew, complete, and every claim that returns a lease are linearizable. An empty claim is not an operation; it says nothing about the state (section 7.3). |
| G3 | A task may run more than once. The scheduler accepts a completion only from the lease that is active when the completion is applied, so it never accepts a stale worker's completion. |
| G4 | Fencing tokens are unique, and each new lease has a larger token than every lease before it. |
| G5 | A command sent in a session is executed at most once. A retry returns the result of that execution, across failover and snapshot restore, until the session applies a later command or ends. After that the retry is refused. The result of a claim is its workflow, task and token (section 7.4). |
| G6 | A member that finds damage it cannot attribute to a crash stops. It does not guess. |

### 1.2 Progress

Progress is conditional. The cluster elects a leader and commits commands while

- a majority of voters can all exchange messages with each other in both
  directions, and each of them can sync its disk, and
- message delay plus processing plus one sync stays well below the election
  timeout, and the election timeout stays well below the time between failures
  (§5.6), and
- clocks advance at roughly the same rate. Their absolute values do not matter.

A workflow finishes if, in addition,

- for each of its task types, worker slots that have a session keep polling, get
  their turn, and run long enough to complete an attempt within its lease and
  timeout, and
- for each wait the workflow depends on, such as its backoff or the lease of a dead
  worker, some leader stays in office long enough to measure the whole wait and then
  commit and apply its end. Each new leader measures from the start (section 7.2).

"Exchange messages" means all messages. A link that keeps delivering heartbeats but
always loses larger messages can keep an ineffective leader in office. Over TCP a lost
packet stalls everything behind it, so such a link looks dead, not selective.

"Mutually connected majority" is stronger than "a quorum can be reached from
somewhere". Section 4.4 shows a partition where the difference matters.

### 1.3 Non-goals

- Exactly-once execution of task code. No scheduler can promise it.
- Byzantine members. Whoever has the certificate of a member (section 9.3) is trusted.
- Permissions within the scheduler: every client may see and cancel every workflow.
- State larger than memory, sharding, multiple Raft groups.
- Reads from followers.
- Going back to an older build once the cluster uses what a newer one added
  (section 9.2).
- Recovery after a majority of disks is lost (section 6.6).
- Cron schedules, priorities, workflow-level timeouts.
- Discovery: clients and workers get a list of addresses and do not learn new ones.

## 2. Failure model

**Processes** crash at any instruction and may restart. They may pause for any
time.

**Network** messages are lost, delayed, duplicated and reordered. Links fail in
one or both directions. Messages are not corrupted; TCP and gRPC framing are
trusted for that.

**Clocks** run at different rates and may be paused. No guarantee depends on
them. Timers read the monotonic clock.

**Disks**:

| Event | What the design assumes |
|-------|--------------------------|
| Process crash | Written data stays in the page cache, whether or not it was synced. |
| Power loss | Every 512-byte sector written since the last successful sync independently holds its old or its new content. File size may be old, new or between. |
| Failed `fsync` | Data written since the last successful sync is in an unknown state. It may be readable from the page cache and still be missing from the disk. A later sync that succeeds proves nothing about it. |
| Create, rename, unlink | Durable only after the directory is synced. Before that, any subset may survive power loss. After a failed directory sync the state of these operations is unknown, and a later sync proves nothing about them. |
| Damage | A synced sector later returns a read error, or different content that is not all zeros and does not match its checksum. |

Three disk faults are **outside** the model, because one disk cannot reveal them:

- Damage that produces a matching CRC-32C. For random damage the chance is about
  one in four billion per sector. The guarantees are stated without it.

- A synced write that later vanishes and leaves the old content. If the last
  synced batch vanishes as a whole, the log is a valid shorter log.
- A device that reports a sync it did not perform.

The boundary is deliberate and section 6.3 depends on it: damage never turns a
synced sector into zeros.

## 3. Structure

```
 clients, workers, peers
          |
   gRPC / sim network
          |
  +-------v-----------------------------------------------+
  | replica    one goroutine: drains input, orders effects |
  |   |              |                 |                   |
  |  raft          sched             store                 |
  |  pure          pure              log + snapshot files  |
  +-----------------------------------|--------------------+
                                      |
                                 FS interface
                              os files / sim disk
```

| Package | Role | Pure | May import |
|---------|------|------|------------|
| `internal/raft` | Raft: elections, replication, configurations, reads | yes | |
| `internal/session` | Runs each client command at most once; wraps a state machine | yes | |
| `internal/sched` | Workflows and leases | yes | |
| `internal/timer` | Measures the waits of a state machine on the leader's clock | yes | |
| `internal/store` | Log segments and the snapshot file, over an `FS` | no | `internal/raft` |
| `internal/replica` | Executes effects in the one legal order; shared by production and simulation | no | `internal/raft` `internal/store` |
| `internal/service` | Serves clients and workers: commands, waiting claims, timers; shared by production and simulation | no | `internal/raft` `internal/replica` `internal/session` `internal/sched` `internal/timer` |
| `internal/sim` | Simulated clock, network, disk, clients, workers; fault plans; oracle | no | `internal/raft` `internal/store` `internal/replica` `internal/service` `internal/session` `internal/sched` |
| `internal/pb/raft/v1` | Generated from `proto/` | no | |
| `internal/pb/scheduler/v1` | Generated from `proto/` | no | |
| `internal/certs` | Makes and checks TLS certificates; tells members from clients | no | |
| `internal/server` | gRPC, metrics, process lifecycle | no | `internal/certs` `internal/rpc` `internal/pb/raft/v1` `internal/pb/scheduler/v1` `internal/raft` `internal/store` `internal/replica` `internal/service` `internal/session` `internal/sched` |
| `internal/fencedstore` | The small outside resource of section 7.5 | no | |
| `internal/arch` | Tests that check this table | no | |
| `internal/rpc` | Finds the leader, repeats requests, numbers the commands of a session | no | `internal/pb/scheduler/v1` |
| `client` | Public library: submits, cancels and reads workflows | no | `internal/certs` `internal/pb/scheduler/v1` `internal/rpc` |
| `worker` | Public library: runs handlers under leases | no | `internal/certs` `internal/pb/scheduler/v1` `internal/rpc` |
| `cmd/sim` | Runs simulations | no | `internal/sim` |
| `cmd/schedd` | The server | no | `internal/server` `internal/session` `internal/sched` |
| `cmd/demo` | Runs a cluster on local Kubernetes and breaks it | no | |
| `cmd/demoworker` | The worker of the demo | no | `worker` |
| `cmd/schedctl` | The command line client | no | `client` `internal/certs` `internal/pb/scheduler/v1` `internal/rpc` |

`internal/arch` reads this table and fails if a package imports something else from
this repository, or is missing here. For pure packages it also allows only a short
list of standard packages, and rejects clock and global random functions, goroutines,
channels, and ranging over a map. A map is read in the order of its sorted keys. The
check has no exception for loops whose order does not matter: sorting there costs less
than an argument why it is safe.

`golangci-lint` checks that switches over message, command and state types name every
case, that no error is ignored, and that each suppression names its rule and reason.

Three interfaces are expected, each with two real implementations: `FS` (OS,
simulated), `Transport` (gRPC, simulated) and `StateMachine` (the sessions around the
scheduler, and the same observed by the oracle).

### 3.1 The replica loop

All state of a member belongs to one goroutine. Each turn it

1. takes every input that is waiting and steps the pure core with each. Requests of
   clients are bounded in bytes (section 9), and those of a leader by the messages it
   sends without an answer (section 4.9),
2. executes the accumulated effects in the order below, as one pass,
3. runs another pass while the core has new effects,
4. does at most one bounded piece of snapshot saving (section 6.5).

If claims can be proposed after that, the service runs steps 2 to 4 once more.

Effects that arise during a pass, for example from `Persisted`, belong to the next
pass.

| Stage | Effect | Why here |
|-------|--------|----------|
| 1 | Send `AppendEntries` as leader | The leader's term is already durable (section 5.1). Followers may write in parallel with the leader (thesis §10.2.1). |
| 2 | If the term, vote or log changed: write one batch, sync it, report `Persisted` to the core. A complete snapshot from the leader is installed first; entries that follow it come after. | One sync covers all inputs of the turn. This is group commit. |
| 3 | Send every other message | These messages promise something about durable state. |
| 4 | Apply committed entries, answer waiting requests | |

The core replaces its log at once when the last part of a snapshot arrives. So an
`AppendEntries` right behind it, in the same turn, already continues the snapshot, and the
effects come out in one consistent `Output`.

*Rejected: a turn of its own for every part, with the parts written to a file as they
arrive.* The follower needs the whole state in memory anyway to restore it. Keeping the
parts there removes a file, its recovery and the ordering rule. The price is that a restart
begins the transfer again.

A message is complete when the core creates it: receiver, term and decision never
change while it waits for stage 3. A granted vote for term T that left with the
member's newer term T+1 would be a second vote in T+1.

The core returns one `Output` struct with a field per stage, not a list. Merging
the outputs of many inputs is then trivial, and there is no way to express a
wrong order.

`Persisted` means that everything the last `Output` asked for is durable: `currentTerm`,
`votedFor` and the entries. The core remembers what that was, so a caller cannot name
the wrong index. The leader counts itself towards a quorum only up to that point, and a
candidate counts its own vote only after it. A single-voter cluster needs no special case.

**A blocking sync stalls the member.** This is accepted. A leader whose disk
stalls longer than the election timeout is replaced, which is what a user wants.

*Rejected: asynchronous storage with a completion per write.* It hides short disk
stalls and can raise throughput. It also makes "which message waits for which
write" a graph that must be right at every call site. If measurements
show that the sync dominates, this decision is the first to revisit.

*Rejected: a goroutine per concern (apply, snapshot, send).* The simulator would
then test a different interleaving model from the one that ships.

### 3.2 Why simulating a turn atomically is sound

The simulator runs a whole turn at one instant of virtual time and may crash it
at any call to `FS` or `Transport`. No other member can observe the difference
between a slow turn and a fast turn followed by slow messages, because members
share nothing but messages, and message delay is unbounded. Slow turns still
matter for timing, so the simulator also has a stall fault that delays a
member's next turn.

## 4. Raft

### 4.1 State

Durable (Figure 2): `currentTerm`, `votedFor`, `log[]`, plus the snapshot and
the member's identity. Volatile: `commitIndex`, `lastApplied`, and on leaders
`nextIndex[]`, `matchIndex[]`. After a restart `commitIndex` starts at the
snapshot's last index and is learned again from the leader.

The entries after the snapshot, and a bounded tail of entries before it (section
4.9), are also held in memory. Log files are read only during recovery.

### 4.2 Messages

Messages are one-way. A reply is a message like any other, so loss and
reordering need no extra concept. Every message carries `clusterID`, `from`,
`to` and `term`. A member drops a message whose `to` is not its own ID, which
matters when a new member takes over an old address. It also drops a message with
another `clusterID`. A member that has not joined a cluster has no `clusterID`. It
accepts only `AppendEntries` and `InstallSnapshot`, from any cluster, and is bound for
good to the one that the first of them comes from. The core knows nothing of this: the
server checks the ID before it passes a message on, and keeps both IDs in a file of its own.
A message also carries the address of its sender, because a member without a configuration
could not answer otherwise.

| Message | Main fields |
|---------|-------------|
| `PreVote`, `PreVoteReply` | `lastLogIndex`, `lastLogTerm`; `voteGranted` |
| `RequestVote`, `RequestVoteReply` | the same, plus `leadershipTransfer` |
| `AppendEntries` | `prevLogIndex`, `prevLogTerm`, `entries[]`, `leaderCommit`, `round` |
| `AppendEntriesReply` | `success`, `matchIndex`, `prevLogIndex`, `conflictIndex`, `conflictTerm`, `round` |
| `StaleTerm` | none. Refuses an `AppendEntries` or `InstallSnapshot` of an older term. |
| `InstallSnapshot` | `lastIncludedIndex`, `lastIncludedTerm`, `configuration` at that index, `offset`, `data`, `done`, `round` |
| `InstallSnapshotReply` | `lastIncludedIndex`, `offset` of the part that is answered, `nextOffset`, `round`. After the last part the follower answers with a successful `AppendEntriesReply` at `lastIncludedIndex` instead. |
| `TimeoutNow` | none |

**Conflicts.** A follower skips entries it already has with the same index and
term, and hands only the first differing entry and what follows to the log. This
matters: writing an entry removes everything after it (section 6.1), and an old
duplicate must not remove committed entries. `matchIndex` in a success is
`prevLogIndex + len(entries)`, never the follower's last index. Everything up to
the follower's `commitIndex` counts as matching, so a `prevLogIndex` in the
compacted part is not a conflict. Messages of an older term are refused before any of
this.

After a success the follower sets

    commitIndex = max(commitIndex, min(leaderCommit, prevLogIndex + len(entries)))

The second bound is the prefix this message has verified. `commitIndex` and
`lastApplied` never decrease while a process runs. An old duplicate that lowered
`commitIndex` would also disarm the snapshot check in section 6.5.

An older term is refused with `StaleTerm`, not with a failed `AppendEntriesReply`. A
refusal carries the refuser's term. If it arrives late, its receiver may lead that very
term, and would take the refusal for a conflict in the log.

A rejection names `conflictTerm`, the follower's term at `prevLogIndex`, and
`conflictIndex`, the first index of that term in its log. If the log is too short,
`conflictTerm` is 0 and `conflictIndex` is the last index plus one. The leader
continues after its own last entry of `conflictTerm` if it has one, otherwise at
`conflictIndex`, and never below `matchIndex + 1`.

There is no separate heartbeat. A heartbeat is an `AppendEntries` that starts at
`nextIndex` and may be empty. If an earlier message was lost, the consistency
check fails and `nextIndex` moves back, so loss is repaired within one heartbeat
interval and no "probe" or "replicate" mode is needed. A rejection is ignored
when its `prevLogIndex` is not above `matchIndex`, because it is then older than
something the leader already knows.

### 4.3 What must be durable before a message is sent

| Message | Durable first | If skipped |
|---------|---------------|------------|
| `PreVote`, `PreVoteReply` | nothing | - |
| `RequestVote` | `currentTerm`, and `votedFor` = self | The candidate restarts and votes for another candidate in the same term. |
| `RequestVoteReply`, granted | `currentTerm`, `votedFor` | Two leaders in one term. |
| `AppendEntries` | `currentTerm`, `votedFor`. Not the entries. | - |
| `AppendEntriesReply`, success | all entries up to `matchIndex` | A committed entry is lost. |
| `AppendEntriesReply` after a snapshot | the installed snapshot | A committed entry is lost. |
| any reply that carries a newer term | `currentTerm` | Harmless as far as we know. The same stage covers it, so no exception is made. |

A reply may leave after a later input in the same turn has replaced the state it
describes, for example a success for entries that a newer leader then truncated.
This is safe. The replacing input had a higher term, the higher term is durable
in the same batch, and no crash can expose the state in between. The result is
the same as if the member had synced twice and its reply had been slow.

The simulator checks this table from outside the core: at each send it reads
what the simulated disk is certain to return after power loss and compares. The
check accepts a message of an older term if a higher `currentTerm` is durable,
which is the case above.

### 4.4 Elections

- **Pre-vote** (thesis §9.6). A member first asks whether it could win. It is
  refused by anyone who heard from a leader within the minimum election timeout,
  or whose log is more up to date. The message carries `currentTerm + 1`, but
  receiving it changes no one's term. `currentTerm` grows only after a majority
  says yes. A refusal carries the refuser's own term, and the asker adopts it if it
  is higher.
- **Leader stickiness** (thesis §4.2.3). `RequestVote` of a higher term is ignored under the same
  recent-leader rule, unless it is marked as a leadership transfer. The mark lifts
  this rule only. The log must still be up to date, and there is still one vote per
  term.
- **Stepping down** in the same term keeps `votedFor`. Only a higher term clears it.
- **Check-quorum** (thesis §6.2). A leader that has not heard from a quorum for
  the minimum election timeout steps down. Any reply in its term counts, also a
  rejection.
- **Election timer.** Reset by an `AppendEntries` or `InstallSnapshot` from the
  leader of the current term, whether or not the consistency check succeeds, and
  by granting a `RequestVote`.

Defaults: heartbeat 100 ms, election timeout uniform in [1 s, 2 s).

What remains possible under partial and one-way partitions:

| Situation | Effect |
|-----------|--------|
| Member sends but does not receive | It keeps asking for pre-votes and is refused. No disruption. |
| Leader sends but does not receive | Its heartbeats suppress elections until check-quorum makes it step down. Unavailable for up to about one check-quorum period plus one election. |
| Member returns with a higher term | The leader learns the term from a reply and steps down once. One extra election. |
| Two followers see each other but only one sees the leader | The one that sees the leader refuses. No disruption. |
| Only one member reaches a majority, and its log is behind | **No leader until the partition changes.** Others with newer logs refuse it, and none of them reaches a majority. |

The last row is why section 1.2 asks for a mutually connected majority. Omni-Paxos
(EuroSys 2023) treats it with a different election rule. Raft's rule that the
leader's log must be up to date is what we keep instead.

### 4.5 Commitment

`commitIndex` advances to N when a quorum has `matchIndex >= N` **and**
`log[N].term == currentTerm` (§5.4.2, Figure 8). A new leader appends a no-op so
that this happens without waiting for a client.

### 4.6 Reads

A read is linearizable without a log entry (thesis §6.4):

1. The leader must have committed an entry in its current term. Otherwise the
   read waits for the no-op.
2. The read records `readIndex = commitIndex`.
3. The leader needs proof that it was still leader **after** the read arrived.
   It keeps a counter `round`, increments it for the read, and sends it in every
   `AppendEntries` and `InstallSnapshot`. Followers echo it. The read is
   confirmed when a quorum has echoed its round or a later one in this term.
4. The read is answered once `lastApplied >= readIndex`.

An echo of an older round never confirms a read, which is the bug this counter
exists to prevent. Reads that arrive in the same turn share a round. Only the
leader serves reads.

*Rejected: leader leases for reads.* Faster, but correct only with bounded clock
drift, and section 1.1 promises guarantees without clocks.

### 4.7 Membership

A configuration is a set of members, each with an ID, an address and a role
(voter or learner). It is stored in the log as an entry and takes effect when it
is appended, not when it is committed (§6). `raft` keeps the history of
configurations since the snapshot, so truncating the log restores the earlier one.
Quorums are always computed from a configuration; there is no constant.

**Single-server changes.** One change adds a learner, promotes a learner, or
removes a member, so consecutive configurations differ by at most one voter and
any two of their majorities intersect.

The published algorithm has a bug across terms, found by Ongaro in 2015: a new
leader that has not committed anything in its term may start a change from an old
configuration while a different change from an earlier term survives elsewhere,
and the two can have disjoint majorities. The fix is to refuse a change until

- an entry of the current term is committed, and
- the latest configuration in the log is committed.

The simulator is tested with the unfixed version (section 8.5).

*Rejected: joint consensus.* It moves between arbitrary configurations in one
step. It needs two quorums in every counting rule and one more state. Replacing
one member at a time does not need it. The cost is that a replacement passes
through a configuration with an even number of voters.

**Learners** receive the log and do not count in any quorum. The leader refuses
to promote a learner that has not answered within an election timeout, that lacks an entry
from before the last two heartbeats, or that lacks the one that added it. A bound in entries
would refuse every learner under load, because hundreds are always on their way. The last
condition proves that the learner has installed a snapshot and belongs to the
cluster. Otherwise the cluster could need the vote of a member that still ignores
`RequestVote`. These checks protect progress, not safety.

**Changes need voters that answer.** A promotion or removal is refused unless a quorum of the
new configuration has answered the leader in this term and within an election timeout. Otherwise
the leader could depend on a dead member. The change would never commit, and nobody could be
elected any more.

**Votes do not depend on the receiver's own configuration.** A member that does
not know yet that it was promoted must still answer `RequestVote`. A member
campaigns if it is a voter in its latest configuration, or if that one is not known
to be committed and it is a voter in the one before. It counts votes under its latest
configuration only.

The second case is needed: a member that is being removed can be the only live one
that holds the newest entry, and the others refuse to elect anyone with an older log.
The rule names the configuration *before* the latest and not "the latest known to be
committed". After a restart `commitIndex` falls back to the snapshot, whose
configuration may be older still and may not have this member as a voter, and then
nobody could win. The one before is always committed, because a change is refused
until its predecessor is.

**A leader that removes itself** keeps leading without counting itself, and steps
down when the entry commits (thesis §4.2.2).

### 4.8 Identity and bootstrap

A member ID is a random 64-bit number created with an empty data directory and
stored in it. `schedctl` asks the process at the given address for its ID. It is
**not** derived from the pod name: a StatefulSet pod returns
with the same name after its volume is replaced, and an old ID on an empty disk
would be a voter that has forgotten its votes.

A process with a new data directory belongs to no cluster and only waits. There
are two ways out:

- `schedctl bootstrap <address>` turns exactly one empty member into a
  one-voter cluster. It writes a genesis snapshot at index 1 with that
  configuration and the encoded state of an empty service, because this snapshot may
  be the one that the next member receives. It is refused if the member already belongs
  to a cluster.
- `schedctl member add <address>` asks a running cluster to add the process as a
  learner. Its log is empty, so nothing at index 1 can match, and the leader
  sends a snapshot. The snapshot carries the configuration, and each message the cluster ID.

Every cluster of any size grows from one voter through the ordinary
membership path. Replacing a lost disk uses the same path.

*Rejected: a static list of initial members.* A wiped member would find itself in
that list, start with an empty log under its old identity, and could vote twice.

### 4.9 Leadership transfer and slow followers

To transfer, the leader picks the voter with the longest log among those that answer. The
caller does not name one, so it cannot name a wrong one. The leader stops accepting
proposals, waits until the successor's `matchIndex` has reached its last index, and sends
`TimeoutNow` once. The successor starts an election at once, without pre-vote. If no
higher term appears within one election timeout, the leader resumes. A late or repeated
`TimeoutNow` from the same term costs at most one election.

A follower is caught up from the in-memory log when the entries are there and by snapshot
otherwise. Compaction keeps up to 16 MiB of entries with indices below the snapshot's last
index, so that a short outage does not cause a snapshot transfer. They stay in memory
only: on the disk they would take many times that. The bound counts bytes, not entries: a
submission of 1 MiB is in the log even if it was refused for lack of space. The number of
unanswered messages per follower is bounded.

## 5. From proposal to answer

A request on the leader is encoded as a log entry. The replica remembers
`(index, term)` for it. When index is applied:

- same term: the waiting request gets the state machine's result;
- different term: that entry was overwritten and will never be applied. The
  request gets `Unknown`, like every request whose fate the member cannot tell.

Losing leadership answers all waiting requests with `Unknown`. A follower answers
`NotLeader`.

Requests are validated before they are proposed. `Apply` is nevertheless total:
any byte string gives a result, never a panic. A command that panicked would
crash every member, again after each restart.

### 5.1 Why stage 1 may run before the sync

`AppendEntries` in term T requires that the sender's vote for itself in T is
durable. A member becomes leader only after counting a quorum that includes votes
it requested, or its own. Requests leave in stage 3 after the sync, and its own
vote counts only after `Persisted`. So no leader of term T exists before T is
durable on it.

## 6. Storage

Two kinds of file in one directory:

- `snapshot`: the root. It says who this member is and where its log starts.
- `log-<batch number>`: segments. Each holds consecutive batches.

### 6.1 Sector format

Both kinds use one format. A **batch** is what one turn writes and syncs. It is
split into 512-byte sectors and padded to a multiple of 4096 bytes.

```
 0        4            12          16           20                       512
 | crc32c | batch number | sector no | sectors   | data ...                 |
```

The checksum covers the rest of the sector. Batch numbers start at 1 and increase
by one across segments, so a sector is never all zeros. Padding sectors have the
same header and checksum and carry zeros as data; `sectors` includes them. Padding
means a page with synced data is never written again. A small command
takes 4096 bytes on the disk because of it. The data of a batch starts with its length.

A log batch contains `currentTerm`, `votedFor` and zero or more entries. Every
batch repeats the term and vote, so the last batch alone gives the hard state. An
entry whose index already exists replaces it and everything after it. Conflict
truncation is therefore an append, and files are never modified in place.

### 6.2 Writing

One batch: write, sync. A new segment is created when the current one is full:
create, write the first batch, sync the file, sync the directory. Nothing in a
batch is acknowledged before the last of these steps returns.

Any error from write, sync, rename or directory sync stops the process. The
operation is never retried in place, because a second `fsync` can succeed after
the kernel dropped the data (Rebello et al., "Can Applications Recover from fsync
Failures?", ATC 2020). A full disk is treated the same way.

### 6.3 Recovery: torn write or damage

Each sector read back is

- **valid**: the checksum matches and the numbers fit its position,
- **missing**: all zeros, or the file ends before or inside the sector, or
- **damaged**: anything else, including a read error.

Under section 2, a crash leaves unsynced sectors valid or missing, never damaged.
A synced sector is valid or damaged, never missing. That gives the rule:

| Finding | Meaning | Action |
|---------|---------|--------|
| All sectors of a batch valid | complete | keep |
| Any sector damaged, anywhere | not caused by a crash | **stop** |
| Sectors missing, and any later batch or segment exists | the batch had been synced, because the next write starts only after the sync returned | **stop** |
| Sectors missing in the last batch, none damaged, nothing after it | the sync never returned, so nothing in the batch was acknowledged | discard the batch |
| Batch numbers have a gap at or after the log start | a file is gone | **stop** |

The check is per sector because one checksum per batch cannot separate the second
row from the fourth. Alagappan et al. (FAST 2018) show that in general a crash and
a corruption of the last entry cannot always be told apart. We do not contradict
that. The rule is exact only because section 2 excludes damage that looks like an
unwritten sector. Where the content fits neither pattern, the member stops.

An empty last segment is the fourth row with nothing to discard. Temporary files
are deleted unread.

A complete last batch may never have been synced. Keeping it is safe: it contains
entries a leader really sent and a vote this member really decided.

### 6.4 Rejoining after a crash or a failed sync

After a process crash or a failed sync, the last batch may be readable from the
page cache and absent from the disk. Trusting it would let the member acknowledge
data that a power loss then removes.

So recovery does not trust the last segment or the snapshot. It copies each into a
new temporary file (of the segment only the valid batches), syncs it, renames it
over the original, and then syncs the directory. Only then may the member send its
first message or delete anything. The copy also removes a torn tail.

The snapshot needs this because of its rename. If the directory sync of an
installation failed, the new snapshot is visible, but a power loss may bring the old
one back, together with a log written on top of the new one. The cost is one
snapshot-sized write per start, at most about 70 MiB. If any step fails, the process stops again. Earlier segments need no
copy: the next segment was created only after their last sync succeeded.

*Rejected: calling `fsync` on the old file.* After a failure the pages may be
marked clean, and the call would succeed without writing.

### 6.5 Snapshots

The snapshot file is a sequence of batches in the sector format. The first ones
hold the encoded state in chunks. The last one is the **trailer**:

- `logStart`
- Raft: `lastIncludedIndex`, `lastIncludedTerm`, the configuration at that index

The state contains sessions with their stored results, workflows, tasks, leases
with their tokens, ready queues and limits. A file without a valid trailer is not
a snapshot. Offsets in `InstallSnapshot` refer to the state only. The receiver
writes its own trailer: the member part is its own, the Raft part comes from the
message, never from local knowledge. A member that kept its old
configuration would later count votes in a cluster that no longer exists.

`logStart` is the number of the first batch in the oldest segment that recovery
needs: the one that holds the first entry after the snapshot, or the current one if there
is none. It is fixed when a save begins. The current segment is never deleted,
even if it holds no entries, because it may hold the newest vote. Older segments are
garbage, even if a crash brings some of them back. `currentTerm` and `votedFor` are not in
the snapshot: they are in every batch, and every segment starts with one. If a crash took
the first batch of a new segment, recovery writes an empty batch in its place.
Recovery replays all batches from `logStart` in order, including replaced entries.

**Saving.** A save begins when the log on the disk has grown by 64 MiB since the last one. The
size on the disk counts, because small commands take far more room there than in memory. The
state is encoded in memory at one applied index. Each turn then
writes one chunk to `snapshot.tmp` and syncs it, so the loop keeps running. After
the trailer: rename over `snapshot`, sync the directory, and only then delete old
segments. An installation abandons a save in progress.

**Installing.** A snapshot whose `lastIncludedIndex` is **not above `commitIndex`**
is ignored and answered as already installed. This is checked for every part,
because `commitIndex` may pass the snapshot during the transfer. Without this rule a
delayed duplicate destroys data: a member that installed snapshot 50, then
acknowledged entries up to 200 and compacted up to 140, no longer has entry 50 to
compare with, would take the duplicate for news, and would return to index 50.

If the log has an entry with the snapshot's last index and term, the snapshot adds
nothing either. `commitIndex` moves up to it and the reply is the same. The entry cannot
be hidden by compaction, because compaction stays below `commitIndex`.

Otherwise the parts are collected in memory. A part at any other offset than the expected
one is dropped, and the reply repeats the expected offset. A part of another snapshot
starts the collection again. Equal index and term mean an equal state, so a new leader
may continue where the old one stopped. The leader keeps to the snapshot it began with,
even if it has a newer one by now.

A leader does not forget entries that an answering follower lacks and will not get with
the snapshot on its way. Otherwise the follower needs the next snapshot as soon as it has
installed this one, and under load that never ends. The entries stay in memory only, and at
most 128 MiB of them, so a follower that is slower than the load cannot fill the leader.

One part at a time is on its way, and only an answer to that part leads to the next one.
If every answer did, each duplicate would live on until the end of the transfer, and
a slow link would carry nothing but copies. A heartbeat during a transfer is an empty part:
its answer tells whether the last one was lost or is just slow.

After the last part:

1. Start a new segment whose first batch has the current term and vote and no entries.
   Sync file and directory.
2. Write the snapshot to `incoming.tmp`, with `logStart` pointing to that segment, sync,
   rename over `snapshot`, sync the directory. **This rename is the switch.** Before it,
   recovery sees the old state plus an empty batch. After it, recovery sees the new state
   and an empty log.
3. Delete old segments. The reply leaves in stage 3, the state machine is restored in
   stage 4.

The whole old log may go: if it had contained committed entries beyond the snapshot, it
would have had the entry at its end, too.

**New directory.** Write the first segment with an empty batch under a temporary name and rename
it, then write `snapshot`.
A directory without `snapshot` is initialized again only if it holds nothing, or
one segment with nothing but a whole, empty batch of term 0. A
missing `snapshot` next to anything else means damage: stop.

*Rejected: keeping several snapshots.* With one root there is no question which
one is current, and a damaged root is a stopped member either way.

### 6.6 When a member stops for damage

The operator removes the old member and adds a new one:

1. `schedctl member remove <old ID>`
2. Delete the volume. The process starts with an empty directory and a new ID.
3. `schedctl member add <address>`. It joins as a learner.
4. `schedctl member promote <new ID>` once it has caught up.

`schedctl member replace` runs these steps. In between, the cluster has one voter
less and tolerates fewer failures.

Every step is a log entry and needs a working quorum. **If a majority of voters
is damaged at the same time, the cluster stops and this procedure cannot repair
it.** Acknowledged data may then exist only on the damaged disks. The choices are
to bring back enough intact disks, for example from a volume that was detached
and not lost, or to start a new cluster and submit the work again. There is no
"force" command: a cluster rebuilt from a minority can lose acknowledged
workflows, and it can issue fencing tokens lower than ones that outside resources
have already seen.

*Rejected: protocol-aware recovery* (Alagappan et al., FAST 2018). The damaged
member stays in the cluster, reports which entries are faulty and gets them back
from others, with an extra rule so that a leader does not discard an entry that
may be committed. It heals without an operator and survives damage spread over
several members. It also changes the election and replication rules, which are the
parts whose correctness this project wants to demonstrate most clearly. Raft as
published plus a member that stops is a smaller claim that can be shown fully.

## 7. Scheduler

### 7.1 State and commands

State depends only on the log. All IDs are log indices: a session ID, a workflow
ID and a fencing token are the index of the entry that created them. Indices are
unique, only grow, and survive every snapshot, so there is no counter to forget.

```
workflow:  Running -> Succeeded | Failed | Cancelled
task:      Blocked -> Ready -> Leased -> Succeeded
                        ^        |----> Failed
                        |        v
                        +---- Backoff        any unfinished -> Cancelled
```

| Command | Effect |
|---------|--------|
| `OpenSession(kind)`, `CloseSession` | Creates or ends a session of a client or worker. |
| `SubmitWorkflow(key)` | Creates a workflow, or finds the one that has the key (section 7.4). Rejects anything over the limits. A task can depend only on tasks before it in the list, so a cycle cannot be written down. |
| `CancelWorkflow` | Ends a running workflow, revokes its leases. |
| `ClaimTask(types)` | Leases the oldest ready task of one of the types. Token = index of this entry. |
| `RenewLease(token)` | If the lease is active, increments its `renewal`. |
| `CompleteTask(token, outcome)` | If the lease is active, records success or failure. Otherwise `StaleLease`. |
| `TimerFired(key)` | Section 7.2. Proposed by the leader only. |
| `Upgrade(version)` | Section 9.2. |

A failure, an expired lease and an attempt timeout each use up one attempt. While
attempts remain, the task waits in `Backoff` for `base * 2^(n-1)`, capped, and
becomes ready again. After the last attempt the task fails, the workflow fails,
and its unfinished tasks are cancelled.

A token alone names a lease, because no other lease ever has the same one. A command that
also named the task could name the wrong one.

A claim returns the payload and the results of the direct dependencies, so a task
can receive a reference to data that an earlier task produced.

#### Limits

Payloads and results pass through the log and stay in memory on every member.
They are therefore small and bounded. Large data lives outside, and the payload
carries a reference.

| Limit | Default |
|-------|---------|
| Payload of one task | 16 KiB |
| `maxResultBytes` of one task, chosen at submission | 1 KiB, at most 16 KiB |
| Tasks in a workflow | 256 |
| Dependencies of a task | 32 |
| Attempts of a task | 1,000 |
| Name of a task type; types in one claim | 100 bytes; 32 |
| Key of a workflow | 100 bytes |
| One command | 1 MiB |
| **All workflows together** | 64 MiB |
| Sessions: clients, worker slots | 5,000 and 5,000 |
| The stored result of a session | 128 bytes |

Limits per item are not enough. 10,000 workflows of 5 MiB each (1 MiB submitted,
256 results of 16 KiB) would be about 49 GiB. So the state has a byte budget.

**The budget is replicated state.** `Apply` decides with it, so a command line flag
that differs between two members would make them diverge. The limits that can be
configured, and the durations, are fixed at bootstrap and stored in the snapshot. The others
are constants of the code.

**Space is reserved at submission.** A workflow is charged for its encoded size, a
fixed overhead for itself and per task, and `maxResultBytes` for every task, but at least
256 bytes. If that does not fit, `SubmitWorkflow` returns `OverCapacity`. A completion therefore always fits and
finished work never waits for space. When a task ends, its reservation shrinks to
the real size; when retention removes the workflow, the rest is released. The size
is computed from the encoded fields, not from Go memory, so it is the same on every
member.

A result larger than the task's `maxResultBytes` is recorded as a failed attempt
that is not retried. The task ends, instead of being refused and running forever.
Error messages are cut to the reserved size, which is at least 256 bytes: a task that returns
nothing must still say why it failed.

**Sessions have their own budget,** a fixed amount each, reserved when they open.
If they shared the workflow budget, a full scheduler could refuse the workers that
would empty it. Workers and clients have separate counts for the same reason.
`CloseSession` lets a short-lived client give its place back.

The default total is 64 MiB of workflows and a few MiB of sessions. Encoding 62 MiB of workflows
in one turn takes 11 to 30 ms, far less than an election timeout.

*Rejected: refuse a completion that does not fit.* The worker would have to retry
until something else finishes, and if every workflow waits for space, none does.

### 7.2 Time

The replicated state contains durations but no clock readings. Everything that
waits is an **armed timer** in the state, named by a key that includes the version
of what it watches:

| Timer | Key | When it fires |
|-------|-----|---------------|
| Lease | token, **renewal** | lease expires, attempt used up |
| Attempt timeout | token | the same, however often the lease was renewed |
| Backoff | task, attempt | task becomes ready |
| Session | session, **activity** | session and stored results are removed |
| Retention | workflow | finished workflow is removed |

The leader measures each duration on its own monotonic clock, from the turn after the one
that applied the entry, and then proposes `TimerFired(key)`. The
state machine applies it only if **exactly that key** is still armed. A renewal
changes the key, so an expiry that raced with it does nothing.

Armed timers are not stored separately. They are a function of the state: a leased
task has a lease timer and an attempt timer, a waiting task a backoff timer, a
cancelled task none. Leaving a state therefore disarms all its timers at once. If
lease and attempt timeout are both proposed, the second one finds nothing, and one
attempt is not counted twice.

The leader proposes a timer again every second while it stays armed, because a proposal is
refused during a leadership transfer that may fail. A second copy finds nothing armed.

Whichever comes first in the log wins. One rule covers all five timers.

**When the leader changes,** the new leader starts every armed timer from zero.
So

- a timer never fires early because of a failover,
- a failover can extend a wait by up to its full duration, and
- a cluster that changes leaders more often than a duration may never fire that
  timer. This is a condition for progress in section 1.2, not a safety problem.

It also means that workers do not lose their leases because the cluster was busy
with an election.

*Rejected: a replicated clock,* where the leader stamps entries with its time and
expiry is computed from the stamps. A new leader whose clock is ahead would expire
every lease at once, and the state would depend on clock values.

### 7.3 Leases and workers

A worker renews at a third of the lease duration. It cancels the handler's context
when a renewal answers `StaleLease`, or when the lease duration has passed on its
own clock since it *sent* the last successful renewal.

The cancellation saves work. **It is not a safety mechanism:** a handler can
ignore it, and a paused process does not see it. Safety is the token check inside
`CompleteTask`, in the same replicated command that records the result. The
handler receives the token and is expected to pass it to every outside resource.

An accepted completion may come after the lease duration has passed, if no expiry
has been applied yet. That is correct: until the expiry is in the log no other
worker can hold the task.

After cancellation of a workflow, handlers may still be running. Their
completions are refused.

**Claims are long polls.** The leader proposes `ClaimTask` when its applied state has
a matching ready task, so idle workers do not fill the log. It also proposes when
the session has a stored result for this `seq`, or when it does not know the
session. Without the first exception, the retry of a claim whose answer was lost
would wait for another ready task although its lease already exists. The second lets
the log, not a possibly outdated leader, decide that a session has ended.

**An empty answer is a hint, not a result.** After 30 s without a proposal the
leader answers `PollAgain`. A deposed leader can give this answer from old state
while a ready task has been acknowledged elsewhere. That is allowed: `PollAgain`
means "nothing for you here yet", never "there is no ready task". It is excluded
from G2. A proposed claim that finds the queue empty when it is applied leases
nothing, stores no result, and is also answered `PollAgain`.

A worker runs a fixed number of slots. Each slot has its own session and does one
thing at a time: claim, renew while the handler runs, complete.

The slot repeats the **same `seq`** until it receives a lease. An earlier copy of
the claim may still be in the log, and using a new `seq` would leave the lease it
obtains without an owner until it expires.

*Rejected: confirm an empty answer like a read.* It costs a round per poll, and the
worker polls again whatever the answer is.

**Idle workers lose their session.** They propose nothing, so after the session
timeout their session ends. This is expected, and the worker library recovers: on
`SessionExpired` the slot opens a new session and continues with it. An attempt that
is still running, for example after a long partition, is not interrupted by this. Leases are identified by token, not by session, so renewals and
completions sent in the new session are judged by the same lease check. A
completion whose answer was lost with the old session is sent again; if it had been
accepted, the answer is now `StaleLease`, and nothing is recorded twice.

*Rejected: a keep-alive command.* An idle cluster would write to its log forever to
avoid one `OpenSession` per idle hour.

### 7.4 Retried requests

Every client command carries `(session, seq)` (thesis §6.3). `OpenSession` has neither,
and `CloseSession` needs no `seq`, because closing twice changes nothing. A session has **one command outstanding at a time** and stores only the last `seq` and
its result. `internal/session` checks this before the scheduler sees the command:

- unknown session: `SessionExpired`. Refuse.
- `seq` below the last one: a delayed duplicate of something the client has moved
  on from. Refuse.
- `seq` equal to the last one, with a stored result: return it, change nothing.
- otherwise: execute, set the last `seq`, and store the result.

An empty claim has no result. It sets the last `seq` and leaves the result open, so the
same `seq` can execute again, but every lower one is refused from then on.

A client that wants commands in parallel uses several sessions. A client may give up
on a command and send the next `seq`. The abandoned one can still take effect until
the next one is applied, never after.

*Rejected: several outstanding commands per session,* with a table of results and an
acknowledgement field. A claim can wait for hours under one `seq`. It would hold back
the acknowledgement while the renewals of other leases fill the table, and the worker
would lose healthy leases.

**A refusal by the scheduler is a result** and is stored, for example
`OverCapacity`. Otherwise this could happen: a submission is in the log twice, the
first copy is refused and the client is told so, space becomes free, and the second
copy creates the workflow.

**Some answers are not results.** `NotLeader`, `Unknown`, `Overloaded` and
`PollAgain` say nothing about whether an earlier copy was or will be executed. The
client repeats the same `seq`, or treats the outcome as unknown.

**Stored results are small.** A claim stores workflow, task and token, not the
payload and dependency results, which would add up to 528 KiB each. The server adds
them to the answer from the state, in the same turn. They do not change while the workflow exists, so
a retry gets the same answer. If the workflow has been removed, the retry gets the
same lease without its content. That lease has long ended and the worker drops it.

**How long this holds.** From the execution until the session's next command is
applied, or until the session ends: by `CloseSession`, or because it has applied no
command for the session timeout (default 1 h, measured by a
single leader without interruption). After that a retry is refused and never
executed, because session IDs are log indices and are not reused.

If a client's session ends while the outcome of a command is unknown, the library
returns `ErrOutcomeUnknown`. It does not send the command again in a new session,
because that could submit a workflow twice, unless it has a key. Only the worker library continues
automatically, for the reasons in section 7.3. Repeating `OpenSession` can leave an
unused session behind, which expires.

*Rejected: a random request ID with a time-limited table.* It is simpler for the
client, but a retry after the limit looks like a new request and runs twice.

**A key outlives the session.** A client that crashes forgets its session, and its successor
cannot ask what became of the last submission. So a submission can carry a key, such as the
number of an order. While a workflow with that key exists, a submission of the same tasks
returns its ID, whatever its state, and one of other tasks is refused with `KeyTaken`, because
it must be a mistake. The key is a field of the workflow and there is no table that could disagree
with it. Both are deleted together, `Retention` after the end, and then the key is free again.
Retention must therefore be longer than a client may need to come back.

### 7.5 Fencing outside resources

A token protects an outside resource only if the resource checks it. The resource
remembers the highest token it has seen and refuses lower ones. This leaves a
window that no scheduler can close:

- new worker writes first, old worker second: the old write is refused;
- old worker writes first, although its lease has already expired and the task has
  been reassigned: **the write is accepted**, because the resource has not seen the
  newer token.

In the second case the new holder's write comes later and wins, so the final state
belongs to the newest writer. But the resource did accept a write from a worker
without a lease. The tests of `internal/fencedstore` show both orders.

## 8. Testing

Each rule of the core has a table test, decoders and `Apply` are fuzzed, and `cmd/schedd` tests real
processes under `kill -9`. This section is about the simulator, which finds what nobody thought of.

A run is a cluster with clients and workers inside one goroutine, with an event queue ordered by
virtual time. Replica, Raft, scheduler and store are the shipping code. gRPC and the public
libraries are **not** covered, because they use goroutines and real time. Simulated clients behave
worse than real ones: they retry late, ignore cancellation and report after their lease has ended.

### 8.1 Plans

A run is a function of the build and a **plan**, a list of faults that is generated from
`(seed, profile)` before the run starts. A fault has a time ("drop B to C from 3.2 s to 5.0 s") or
a trigger ("cut power the second time a leader is between stage 1 and stage 2"). A failure prints
the command that repeats it, and delta debugging removes the faults that it does not need.

Three rules were learned from bugs that the simulator had missed:

- Message delays come from a hash of seed, link and message number, not from one random stream.
  Removing a fault then leaves the rest of the run mostly unchanged, which shrinking needs.
- In a third of the runs every message takes the same time. Only then are messages that were sent
  together handled in one turn, where the answers of one turn once undid each other.
- A cut link loses what is on its way, and a few messages are late by seconds, several elections
  after they were sent. Otherwise the entry that only one member has, which Figure 8 needs, never
  exists.

### 8.2 The simulated disk

It keeps what a process reads now and what is certain to survive. Power loss picks old or new for
each unsynced sector, and a subset of the unsynced directory operations. After a failed sync,
nothing that is added to the file becomes durable any more, although later syncs succeed. A failed
directory sync makes a random part of the changes durable and forgets the others.

### 8.3 Oracle and coverage

The oracle lives outside the cluster and never forgets. It checks, among others, that

- a term has one leader, elected by durable votes, whose log has every entry committed earlier,
- every message is backed by durable state (section 4.3), and every committed entry by a quorum,
- members with the same applied index have the same state,
- every answer is the one of the **ledger**, a second implementation of sessions and scheduler
  that only has to be right: it keeps no queues or totals, but looks at every workflow each time,
- no wait ends early on the fastest clock of the cluster, and
- a member stops only after a disk fault.

At the end the faults stop. Then the cluster must elect a leader, let every member catch up,
finish every workflow and complete every replacement. This finds deadlocks that no safety check
sees.

A run also counts rare situations, such as an entry of an old term on a majority, or an old
snapshot that arrives after the member has compacted past it. **A campaign fails if a situation
does not occur often enough,** just as if an invariant were broken.

### 8.4 Linearizability

Porcupine looks for an order of the operations that explains every answer a client got. Its model
knows only what clients can know. No client sees a timer, so a lease may end at any time, but once
it is known to have ended nothing may be accepted from it. Workflow IDs and tokens are log indices,
so the order must respect them too.

An operation without an answer may have run, and others may have seen its effect. The recorder
takes its result from the committed log and leaves it open until the next command of its session
is answered (section 7.4). This only adds constraints. Without an effect it is left out.

*Rejected: let the model guess what an open operation did.* The search grows with every guess.

### 8.5 Known bugs

A simulator that finds nothing may just be blind. `internal/sim/testdata/bugs` holds five bugs as
patches. A test applies each to a copy of the code, and the simulator must find it with the check
that the patch names.

| Bug | Caught by |
|-----|-----------|
| A vote is sent before it is durable | each message is backed by durable state |
| A failed sync is tried again | the same check, or the ones on recovery |
| An entry of an old term is committed by counting copies (Figure 8) | a new leader has every committed entry |
| Members are changed before a commit in the current term | the same check, or the same entry is committed everywhere |
| A task is completed after its lease has expired | only the active lease completes a task |

## 9. Real system

- **Raft transport**: one gRPC stream per direction and peer, with a bounded queue.
  When the queue is full, messages are dropped. Raft already handles loss. An entry that a
  follower cannot receive would block every later one, so all commands, type names and
  addresses have limits well below the 4 MiB of a gRPC message.
- **Names** are looked up by the operating system at each connection. The resolver of gRPC
  also asks for a TXT record, which took 10 s in Kubernetes, and may keep the address of a
  pod that has moved.
- **Data directory**: it must exist. Otherwise a volume that is not mounted would look like a
  new member, and a directory that the server creates would need a sync of its parent.
- **Client API**: unary calls. Clients try members until one is the leader. There are only
  a few members, so an answer does not say which one leads. The codes below are answers.
  Every other one, also from gRPC itself, says nothing about the request, and the caller
  repeats it unchanged.

  | Code | Meaning |
  |------|---------|
  | `InvalidArgument` | the request breaks a limit |
  | `NotFound` | no such workflow |
  | `AlreadyExists` | the key belongs to a workflow with other tasks |
  | `FailedPrecondition` | the workflow or lease has ended, or a change does not fit the members |
  | `ResourceExhausted` | no room for the workflow or session |
  | `Aborted` | the session has ended or has run a later command |
  | `PermissionDenied` | the certificate does not allow the request (section 9.3) |

- **Lists** come in pages of 1,000 workflows, because all of them would not fit into a message.
  Each page is a linearizable read, but the pages together are not one: a workflow that changes
  its state between two pages can be missing from a list of one state.
- **Back pressure**: the requests that wait for an answer are bounded, by number and by
  bytes. Beyond that, they are refused before they are proposed. A request counts until its
  entry is applied or lost, also after its caller has gone, so this bounds the uncommitted
  part of the log too. Only a claim that still waits for a task is dropped with its caller,
  because it would take a task that nobody runs.
- **A disk that hangs** stops the loop, but not the process, which still answers pings. After
  an election timeout without a turn, requests are answered `Unavailable`, so callers look for
  the next leader.
- **Shutdown**: transfer leadership, finish the turn, close the connections, exit. Skipping this is safe; it only shortens the interruption.
- **Metrics**: Prometheus text format, written with the standard library, on a port of their own
  that never uses TLS.

### 9.1 Kubernetes

A StatefulSet with one volume per pod, a headless Service with
`publishNotReadyAddresses: true` so that peers find each other before they are
ready, a readiness probe for client traffic only, and a disruption budget of
`maxUnavailable: 1`. A pod that waits to join is alive but not ready.

The readiness probe asks whether the member hears a leader, not whether it has caught up. There is
no liveness probe: a member stops by itself after an error, and a restart does not repair a slow disk.

The demo cuts a worker off with rules in the kind node that drop every packet of its pod, and first
proves that the worker reaches no member.

*Rejected: a NetworkPolicy.* Its implementation in kind accepts packets of established
connections, so a gRPC stream might survive it.

### 9.2 Upgrades

A new build may give a command another meaning, or the snapshot another content. While the members
are restarted one by one, both builds apply the same log. If they did it differently, their
states would diverge, and no part of Raft would notice.

So the state machine has a **version**, which is part of its state. A build knows every version up
to its newest one and applies each entry by the rules of the version that the state has at that
point. The command `Upgrade` changes it at one index, on all members alike. Until then a new
build does exactly what the old one does, including the bytes of its snapshots, because an old
member may have to install them. Both directions are tested: a recording of the last build with
only version 1 must give the same answers and the same snapshot, and a cluster of real processes
of that build is replaced by the current one while it runs, after one member went there and back.

| Version | Adds |
|---------|------|
| 1 | the beginning |
| 2 | Keys of workflows (section 7.4), and the version itself in the snapshot |

The operator restarts every member with the new build, then runs `schedctl upgrade`, then lets
clients use what is new. A member of version 1 ignores a key, as it does every unknown field.

**A member that does not know the version stops.** It cannot apply the next entry without
guessing, whether it finds the version in the log or in a snapshot. This alone makes the upgrade
safe. In addition, each Raft message says which version its sender knows, and the leader refuses to
upgrade while a member has not said that it knows the newest one. This check can be out of
date, if a member goes back to the old build at that moment. It only protects progress: too
many stopped members would cost the quorum.

The builds of version 1 have no such stop. One that is started again after the upgrade would
apply the log wrongly, so this must not be done.

*Rejected: upgrade as soon as every member can.* The operator could no longer go back to the old
build if the new one misbehaves. Before `schedctl upgrade`, that is an ordinary restart.

### 9.3 Certificates

One port serves members, operators, clients and workers. With TLS (1.3 only), each side of a
connection checks that the certificate of the other comes from the authority in its own directory,
and the caller also checks that it names the host it has called.

| Certificate | Extended key usage | May call |
|-------------|--------------------|----------|
| of a client | `clientAuth` | `SchedulerService` |
| of a member | `clientAuth` and `serverAuth` | everything |

A client that could send Raft messages could end every guarantee in section 1.1, and a member
receives commands from everybody. Hence the two roles. `serverAuth` tells them apart because every
TLS client already insists on it: a client's certificate cannot pose as a member either, and no
convention about names is needed. An operator uses the certificate of a member. Whoever can remove
members can end the cluster, so a third role would protect little.

- **Any certificate of the authority counts**, so it must serve this cluster only.
- **A member does not start with a certificate that the others would refuse**: one that has
  expired, is for a client, or does not name the member's own address. To the others it would look
  dead.
- **Files are read for every connection**, so a renewed certificate or a second authority in
  `ca.crt` needs no restart. A file that is replaced at that moment fails one attempt, and the
  next one follows. An open connection is not checked again: to shut out a stolen certificate,
  change the authority and restart the members.
- **Members with and without TLS cannot talk to each other.** The data does not depend on it, so a
  cluster changes over by stopping all members and starting them with the flag. *Rejected:
  accepting both for a while.* A member that still accepts plain connections has no protection,
  and nothing would show that the operator forgot to end this.

*Rejected: a port and an authority for each role*, as etcd has them. Members would need two sets
of files, and a wrong pair is easy to configure.

## 10. Measurements

The generator is open-loop: it submits at a fixed rate and measures from the time each request was
**due**, so a stalled server is not hidden by a waiting client. Failover is measured from killing
the leader to the first command that the next one accepts.

The results are in the README. The sync dominates: a command waits for the turn that is running,
for a sync on a majority, and for the sync of the turn in which the leader learns of it. The
last of these could go if committed entries were applied before the sync. That has not been tried.

## 11. Credits

Ideas, not code:

- Raft: Ongaro and Ousterhout; Ongaro's thesis for pre-vote, ReadIndex, sessions,
  transfer and single-server changes.
- etcd/raft: a core that returns output for the caller to execute; learners.
- FoundationDB: deterministic simulation of the real code, and steering runs
  towards rare situations.
- TigerBeetle: treating storage faults as part of the protocol, and stopping
  on damage.
- Alagappan et al. (FAST 2018) and Rebello et al. (ATC 2020) for the storage
  failure model.
- Kleppmann, "How to do distributed locking", for fencing tokens and their limit.
