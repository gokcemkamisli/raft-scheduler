# Design

Status: approved. "Will" and "must" mark intentions; a claim becomes a fact only
when `PLAN.md` records the command that showed it. `PLAN.md` also lists the
milestones this document refers to by number, and what is implemented so far.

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
| How is it tested? | 8, 9, 10 |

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
- Byzantine members, authentication and encryption. The ports are meant for a
  private network. Adding mTLS would not change the protocol.
- State larger than memory, sharding, multiple Raft groups.
- Reads from followers.
- Mixed versions with different state machine behaviour. A rolling restart is
  supported; an upgrade that changes how a command is applied is not.
- Recovery after a majority of disks is lost (section 6.6).
- Cron schedules, priorities, workflow-level timeouts.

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
| `internal/server` | gRPC, metrics, process lifecycle | no | `internal/rpc` `internal/pb/raft/v1` `internal/pb/scheduler/v1` `internal/raft` `internal/store` `internal/replica` `internal/service` `internal/session` `internal/sched` |
| `internal/fencedstore` | The small outside resource of section 7.5 | no | |
| `internal/arch` | Tests that check this table | no | |
| `internal/rpc` | Finds the leader, repeats requests, numbers the commands of a session | no | `internal/pb/scheduler/v1` |
| `client` | Public library: submits, cancels and reads workflows | no | `internal/pb/scheduler/v1` `internal/rpc` |
| `worker` | Public library: runs handlers under leases | no | `internal/pb/scheduler/v1` `internal/rpc` |
| `cmd/sim` | Runs simulations | no | `internal/sim` |
| `cmd/schedd` | The server | no | `internal/server` `internal/session` `internal/sched` |
| `cmd/demo` | Runs a cluster on local Kubernetes and breaks it | no | |
| `cmd/demoworker` | The worker of the demo | no | `worker` |
| `cmd/schedctl` | The command line client | no | `client` `internal/pb/scheduler/v1` `internal/rpc` |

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

1. takes every input that is waiting, up to a byte limit, and steps the pure
   core with each,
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
write" a graph that must be right at every call site. If measurements in
milestone 7 show that the sync dominates, this decision is the first to revisit.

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
- **Leader stickiness** (thesis §4.2.3). `RequestVote` is ignored under the same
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

The bug museum contains the unfixed version.

*Rejected: joint consensus.* It moves between arbitrary configurations in one
step. It needs two quorums in every counting rule and one more state. Replacing
one member at a time does not need it. The cost is that a replacement passes
through a configuration with an even number of voters.

**Learners** receive the log and do not count in any quorum. The leader refuses
to promote a learner that has not answered within an election timeout or whose
`matchIndex` is more than a small bound behind, or below the entry that added it. The
last condition proves that the learner has installed a snapshot and belongs to the
cluster. Otherwise the cluster could need the vote of a member that still ignores
`RequestVote`. These checks protect progress, not safety.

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

A follower is caught up from the in-memory log when the entries are there and by
snapshot otherwise. Compaction keeps a bounded number of entries with indices
below the snapshot's last index, so that a short outage does not cause a snapshot
transfer. The number of unanswered
messages per follower is bounded.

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
means a page with synced data is never written again. The data of a batch starts
with its length.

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
needs: the one that holds the first entry still in the log, or the current one if the
log is empty. It is fixed when a save begins. The current segment is never deleted,
even if it holds no entries, because it may hold the newest vote. Older segments are
garbage, even if a crash brings some of them back. `currentTerm` and `votedFor` are not in
the snapshot: they are in every batch, and every segment starts with one. If a crash took
the first batch of a new segment, recovery writes an empty batch in its place.
Recovery replays all batches from `logStart` in order, including replaced entries.

**Saving.** The state is encoded in memory at one applied index. Each turn then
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
most 65,536 of them, so a follower that is slower than the load cannot fill the leader.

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

**New directory.** Write the first segment with an empty batch, then `snapshot`.
A directory without `snapshot` is initialized again only if it holds nothing, or
one segment with nothing but an empty batch of term 0 or a torn first batch. A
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
| `SubmitWorkflow` | Creates a workflow. Rejects anything over the limits. A task can depend only on tasks before it in the list, so a cycle cannot be written down. |
| `CancelWorkflow` | Ends a running workflow, revokes its leases. |
| `ClaimTask(types)` | Leases the oldest ready task of one of the types. Token = index of this entry. |
| `RenewLease(token)` | If the lease is active, increments its `renewal`. |
| `CompleteTask(token, outcome)` | If the lease is active, records success or failure. Otherwise `StaleLease`. |
| `TimerFired(key)` | Section 7.2. Proposed by the leader only. |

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
fixed overhead for itself and per task, and `maxResultBytes` for every task. If that does not fit,
`SubmitWorkflow` returns `OverCapacity`. A completion therefore always fits and
finished work never waits for space. When a task ends, its reservation shrinks to
the real size; when retention removes the workflow, the rest is released. The size
is computed from the encoded fields, not from Go memory, so it is the same on every
member.

A result larger than the task's `maxResultBytes` is recorded as a failed attempt
that is not retried. The task ends, instead of being refused and running forever.
Error messages are cut to the reserved size.

**Sessions have their own budget,** a fixed amount each, reserved when they open.
If they shared the workflow budget, a full scheduler could refuse the workers that
would empty it. Workers and clients have separate counts for the same reason.
`CloseSession` lets a short-lived client give its place back.

The default total is 64 MiB of workflows and a few MiB of sessions.
Section 13 covers whether one turn can encode that.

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
because that could submit a workflow twice. Only the worker library continues
automatically, for the reasons in section 7.3. Repeating `OpenSession` can leave an
unused session behind, which expires.

*Rejected: a random request ID with a time-limited table.* It is simpler for the
client, but a retry after the limit looks like a new request and runs twice.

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
without a lease. `internal/fencedstore` will show both orders in tests.

## 8. Simulation

A run is a cluster, clients and workers inside one goroutine with an event queue
ordered by virtual time and then by insertion number. The replica, Raft, scheduler
and store are the shipping code.

What is **not** covered: the gRPC layer and the public `client` and `worker`
libraries. They use goroutines and real time. Simulated clients and workers speak
the same commands and behave worse than real ones: they retry late, ignore
cancellation and report completions after their lease ended. Milestone 5 tests the
real libraries with real processes.

### 8.1 Seeds, plans and shrinking

A run is a function of the build, the configuration and a **plan**. The plan is a
list of faults, generated from `(seed, profile)` before the run starts. Two kinds:

- timed: "from 3.2 s to 5.0 s, drop B to C";
- triggered: "the second time a leader is between stage 1 and stage 2, cut power".

Message delays come from a hash of the seed, the link and the message's number on
that link, not from a shared random stream. Removing one fault then leaves the
rest of the run mostly unchanged, which shrinking needs.

Requests of clients travel like messages: they are delayed, lost, duplicated and late.
Without that, a copy of a command never arrives after a later one.

In the `steady` profile, and in a third of the other runs, every message takes the same time,
as on a good connection. Then messages that are sent together arrive together and are handled in one turn. With only
random delays the simulator missed a leader that repeated the same entries for ever,
because the answers of one turn undid each other.

A cut link also loses what is on its way. Otherwise a new leader's first messages always
reach everyone, and the entry that only one member has, which Figure 8 needs, never
exists. A small share of the messages is late by up to four seconds, so that it arrives
several elections after it was sent. A **slow** member gets its messages later and later,
like behind a queue that fills up. If it is the leader and can no longer send, old answers
keep it from stepping down while the others elect a new leader. A **stall** delays a process while its clock runs
on, a **suspend** stops the clock too.

A failure prints one replay command. Shrinking applies delta debugging to the
plan and accepts a smaller plan only if the **same** invariant fails. The result is
a plan file that replays with one command.

### 8.2 The simulated disk

It keeps two views: what a process reads now, and per sector what could survive.
Power loss picks old or new for each unsynced sector, and a subset of unsynced
directory operations. A process crash keeps the first view. After a
failed sync of a file nothing that is written to it becomes durable any more, although
the process still reads it and later syncs succeed. A failed directory sync makes a
random part of the changes durable and forgets the others in the same way.

### 8.3 Coverage

Situations are named predicates over the trace. A run counts the ones it reaches.

| Area | Situation |
|------|-----------|
| Raft | votes in two terms granted in one turn; leader crashes between send and sync; crash with a batch written in part; between sync and reply; an entry of an old term reaches a majority before a newer one is committed (Figure 8); two leaders in different terms at once; a deposed leader with a pending read; a vote split |
| Disk | power loss at each kind of write, sync, rename, unlink; torn last batch; failed directory sync during an installation, then restart, then power loss; failed sync, then restart, then power loss |
| Snapshot | crash at each step of saving and installing; installation during a configuration change; duplicated and reordered parts; **a complete older snapshot delivered after the member compacted past it**; an old `AppendEntries` for a compacted prefix; first chunk from a leader of a new term, then a crash; save with an empty log while a vote is granted |
| Membership | leader lost with an uncommitted configuration; configuration entry truncated; leader removes itself; member restarts with its own uncommitted removal as newest entry; transfer interrupted, and its `TimeoutNow` delivered late |
| Scheduler | expiry and renewal in flight together, in both orders; attempt that takes too long although it is renewed; completion after reassignment and after a cancellation; claim retried after its answer was lost; claim that finds nothing when it is applied; claim that waits in vain; submission refused for space, and a second copy of it; idle session that ends; too many sessions; finished workflow that is removed |

Each profile weights the generator towards some of these. The campaign runner
picks the profile for each seed; a run depends only on its own seed and profile.
A milestone sets a minimum count per situation, and **a situation that is not
reached fails the campaign**, just as a broken invariant does.

### 8.4 Oracle

The oracle lives outside the cluster and never forgets. It records the first
committed entry at each index, every leader per term, and every acknowledged
client operation.

| Check | When |
|-------|------|
| At most one leader per term | on election |
| Leader never overwrites its own entries | on append |
| Same index and term implies same entry and same predecessor | on append |
| A leader has a quorum of durable votes, and a member votes once per term | on election, on sync |
| A new leader's log contains every entry committed in an earlier term. An entry of a later term may be missing: a candidate can sleep on its votes and find out late that it was elected | on election |
| The same entry is applied at each index everywhere | on apply |
| A committed entry is durable on a quorum of the configuration the leader used to commit it | on commit |
| Each message is backed by durable state (section 4.3) | on send |
| A leader uses the latest configuration in its log, and a durable snapshot has the one committed at its end. The oracle derives both from the entries, not from the member | on election, on recovery and on saving |
| A leader steps down once its own removal is committed | after each turn |
| Encoded state is equal at equal applied index | on apply, sampled |
| Every request gets the answer of the **ledger**, and leaves the workflows in the same state. The ledger is a second implementation of sessions and scheduler that only has to be right: it keeps no queues, totals or tables, but looks at every workflow each time. It covers fencing, tokens, the order of claims, the budget and running once | on apply |
| Every answer that a client gets is the result of its command, and a member answers each copy of a request once | on answer |
| No wait ends before its time on the fastest clock of the cluster | on apply |
| A member's durable snapshot and log still cover every committed entry it has acknowledged | on install and recovery |
| `commitIndex` and `lastApplied` never decrease within one process lifetime | on change |
| A member stops only if a disk fault was injected into it | on stop |

Every run ends with a healing phase. Faults stop, stopped members with damaged
disks are replaced, and the cluster must elect a leader, finish every workflow that was
submitted during the faults, and keep working until the end. Every planned replacement of a member must
be complete too. This catches deadlocks that safety checks do not see. Fault plans
damage a minority of the voters' disks. One separate profile damages a majority and
checks only that the cluster stops and breaks no safety property.

### 8.5 Trace format

JSON lines. The first line holds the build, configuration, seed, profile and plan.
Every other line is one event:

```json
{"n":4182,"t":3207115,"node":"c","kind":"send","turn":911,"data":{"type":"AppendEntries","to":"a","term":7}}
```

`n` is the event number, `t` virtual microseconds. Kinds: `input`, `send`,
`deliver`, `drop`, `create`, `write`, `sync`, `rename`, `unlink`, `syncdir`, `role`, `commit`, `apply`, `crash`,
`restart`, `fault`, `timer`, `client`, `violation`. Field order is fixed, so equal
runs are equal bytes. The determinism test runs seeds twice and compares hashes.

The replay viewer, the conformance check and the coverage counters all read this
one format.

## 9. Formal model

`model/Lease.tla`, written before `internal/sched`.

It abstracts Raft to what section 1.1 promises: a sequence of applied commands.
Proposals wait in a set. A step applies any one of them, and may do so again, because
the log can hold copies, or drops it for good. An expiry proposed by a deposed leader
can therefore still arrive. A failover needs no step of its own: it only delays timers,
and in the model a timer may fire at any moment after it is armed.

Variables: tasks with lease, token and renewal; proposals in flight; what each
worker believes; the highest token seen by one outside resource.

Properties: at most one accepted completion per lease, and at most one successful one
per task; an accepted completion holds the active lease; tokens grow; an expiry that observed an old renewal has no
effect; the resource never accepts a token lower than one it has seen. One
property is expected to **fail** and is kept to document section 7.5: "the resource
never accepts a write from a worker without a lease".

A constant removes the fencing check. TLC must then report a counterexample. The actions
note what they found in history variables, and the properties speak about those notes.
A property that repeated the condition of an action would hold whatever the action does.

**Conformance.** `model/Trace.tla` follows what simulated schedulers did. An accepted command
must be a step of the model with the same token, which is a rank among all tokens, and a refused one must not be possible in
the model at that moment. TLC stops at the first event that fits neither. The model knows
tasks but no workflows, so the simulator writes only workflows with a single task, for which
both are the same. This ties the code to the model for the runs that are checked. It is not a
proof that the code refines the model.

## 10. Test plan

| Layer | Method |
|-------|--------|
| Pure Raft and scheduler | Table tests for each rule, named after the behaviour |
| Decoders and `Apply` | Go fuzzing: no panic, no accepted damage |
| Whole cluster | Simulator campaigns with coverage minimums |
| Client view | porcupine, with a sequential model written separately |
| Museum | Each patch must be caught by the named check |
| Real disk | Kill loops against the OS file system |
| Real processes | `kill -9` of the leader under load; an idle cluster with a short session timeout, to test the real worker library |
| Kubernetes | `make demo` |

**Linearizability model.** The simulator records what each client asked for, when it first
asked, and when it had the first answer. The checker looks for an order of these operations
that explains every answer. Its model knows only what clients can know. No client sees a
timer, so a lease may end at any time, and a workflow with an unfinished task may fail at any
time. But a claim must return a token that is larger than every earlier one, for a task with
attempts left whose dependencies have succeeded, and once a lease is known to have ended
nothing may be accepted from it. Workflow IDs and tokens are log indices, so the order must
respect them too.

The model keeps the last `seq` of each session. An operation can take effect only while no
later one of its session has. A retry under the same `seq` is part of the same operation.
Answers that are not results (section 7.4) do not end an operation.

An operation without an answer may have run or not. If it has, others may have seen its
effect. The recorder then takes its result from the committed log and lets it stay open until
the end of the history. This only adds constraints: an order that satisfies them also explains
the history without that knowledge. Without an answer and without effect, it is left out.

*Rejected: let the model guess what an open operation did.* It would need a workflow with an
unknown ID for each unanswered submission, and the search grows with every guess.

### 10.1 Bug museum

| Bug | Expected to be caught by | Milestone |
|-----|--------------------------|-----------|
| Vote sent before it is durable | send check | 1 |
| Old-term entry committed by counting (Figure 8) | a new leader has every committed entry | 1 |
| Success sent before entries are durable | send check | 1 |
| Late refusal of an old term taken for a log conflict | no panic. Only until milestone 2: since then it costs a needless snapshot and breaks nothing, so a unit test guards it | 1 |
| Read confirmed by an answer to an older message | a read sees every command committed before it began | 2 |
| Late duplicate with an older `seq` is executed | a command runs once | 2 |
| Old `AppendEntries` lowers `commitIndex` | `commitIndex` never decreases | 2 |
| Session table missing from the snapshot | a command runs once; equal state | 2 |
| Failed sync tried again | send check | 2 |
| Damaged last batch taken for a torn write | a member recovers everything it has synced | 2 |
| Older snapshot installed over newer state | `commitIndex` never decreases | 2 |
| Log deleted before the snapshot is durable | a member stops only after a disk fault | 2 |
| Configuration change before a commit in the term | a new leader has every committed entry; same entry committed | 3 |
| Installed snapshot keeps the receiver's old configuration | a configuration comes from the log | 3 |
| Removed member may not campaign after a restart | a unit test guards it. It stops the cluster only if the leader that removed the member is lost for good, which 1 of 400 runs reached | 3 |
| Rejections that arrive together undo each other | the cluster recovers when faults stop | 3 |
| Completion accepted after the lease has expired | only the active lease completes a task | 4 |
| Expiry ignores the renewal | a command does what the design says | 4 |

Patches are applied to a temporary copy. A patch that no longer applies fails the
test, so the museum cannot rot unnoticed.

## 11. Real system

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
  | `FailedPrecondition` | the workflow or lease has ended, or a change does not fit the members |
  | `ResourceExhausted` | no room for the workflow or session |
  | `Aborted` | the session has ended or has run a later command |

- **Back pressure**: the requests that wait for an answer are bounded, by number and by
  bytes. Beyond that, they are refused before they are proposed. A request counts until its
  entry is applied or lost, also after its caller has gone, so this bounds the uncommitted
  part of the log too. Only a claim that still waits for a task is dropped with its caller,
  because it would take a task that nobody runs.
- **A disk that hangs** stops the loop, but not the process, which still answers pings. After
  an election timeout without a turn, requests are answered `Unavailable`, so callers look for
  the next leader.
- **Shutdown**: transfer leadership, finish the turn, close the connections, exit. Skipping this is safe; it only shortens the interruption.
- **Metrics**: Prometheus text format, written with the standard library.

### 11.1 Kubernetes

A StatefulSet with one volume per pod, a headless Service with
`publishNotReadyAddresses: true` so that peers find each other before they are
ready, a readiness probe for client traffic only, and a disruption budget of
`maxUnavailable: 1`. A pod that waits to join is alive but not ready.

The readiness probe asks whether the member hears a leader. There is no liveness probe: a
member stops by itself after an error, and a restart does not repair a slow disk.

The demo cuts a worker off with rules in the kind node that drop every packet of its pod, and first
proves that the worker reaches no member.

*Rejected: a NetworkPolicy.* Its implementation in kind accepts packets of established
connections, so a gRPC stream might survive it.

## 12. Measurements

An open-loop generator sends at a fixed rate and measures from the time each
request was **due**, so a stalled server is not hidden by a waiting client.
Failover time is measured from killing the leader to the first command accepted
by the next one, over many kills. Hardware, command and raw data are published
with every number.

## 13. Open risks

| Risk | Plan |
|------|------|
| Encoding the whole state in one turn may stall the loop | Measured in milestone 4: 62 MiB of workflows take 11 to 30 ms, far less than an election timeout. |
| 4 KiB per batch wastes space with small batches | Measure write amplification in milestone 7. |
| The model may be too large for TLC with useful bounds | Start with 1 task, 2 workers, 3 tokens. Document the size that finishes. |
| Conformance checking may be slow | Check a sample of traces per campaign. |
| Checking encoded state after every entry may slow the simulator | Sample by index, the same indices on all members. |

## 14. Credits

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
