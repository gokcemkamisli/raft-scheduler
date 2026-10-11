# Design

Status: draft for review. Nothing described here is implemented yet. "Will" and
"must" mark intentions; a claim becomes a fact only when `PLAN.md` records the
command that showed it.

Paper references (§) are to the extended Raft paper, "In Search of an
Understandable Consensus Algorithm". "Thesis" is Ongaro's dissertation,
"Consensus: Bridging Theory and Practice".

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
| G2 | Client operations on workflows are linearizable, reads included. |
| G3 | A task may run more than once. The scheduler accepts a completion only from the lease that is active when the completion is applied, so it never accepts a stale worker's completion. |
| G4 | Fencing tokens are unique, and each new lease has a larger token than every lease before it. |
| G5 | A retried request returns the result of its first execution, across failover and snapshot restore, for as long as its session lives. After that the retry is refused. It is never executed a second time. |
| G6 | A member that finds damage it cannot attribute to a crash stops. It does not guess. |

### 1.2 Progress

Progress is conditional. The cluster elects a leader and commits commands while

- a majority of voters can all exchange messages with each other in both
  directions, and each of them can sync its disk, and
- message delay plus processing plus one sync stays well below the election
  timeout, and the election timeout stays well below the time between failures
  (§5.6), and
- clocks advance at roughly the same rate. Their absolute values do not matter.

A workflow finishes if, in addition, workers that handle its task types keep
running long enough to complete an attempt within its lease and timeout.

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
| Create, rename, unlink | Durable only after the directory is synced. Before that, any subset may survive power loss. |
| Damage | A synced sector later returns different, nonzero content or a read error. |

Two disk faults are **outside** the model, because one disk cannot reveal them:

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

| Package | Role | Pure |
|---------|------|------|
| `internal/raft` | Raft: elections, replication, configurations, reads | yes |
| `internal/sched` | Sessions, workflows, leases, and the timer table | yes |
| `internal/store` | Log segments and the snapshot file, over an `FS` | no |
| `internal/replica` | Executes effects in the one legal order; shared by production and simulation | no |
| `internal/sim` | Simulated clock, network, disk, clients, workers; fault plans; oracle | - |
| `internal/server` | gRPC, metrics, process lifecycle | no |
| `client`, `worker` | Public Go libraries | no |
| `internal/fencedstore` | The small outside resource of section 7.5 | - |
| `cmd/schedd`, `cmd/schedctl` | Binaries | no |

Pure packages do not start goroutines, read clocks, use randomness they were not
given, or range over a map where the order can be observed.

Three interfaces are expected, each with two real implementations: `FS` (OS,
simulated), `Transport` (gRPC, simulated) and `StateMachine` (the scheduler, and
a register used to test Raft before the scheduler exists).

### 3.1 The replica loop

All state of a member belongs to one goroutine. Each turn it

1. takes every input that is waiting, up to a byte limit, and steps the pure
   core with each,
2. executes the accumulated effects in the order below,
3. repeats step 2 until there are no effects left.

| Stage | Effect | Why here |
|-------|--------|----------|
| 1 | Send `AppendEntries` as leader | The leader's term is already durable (section 5.1). Followers may write in parallel with the leader (thesis §10.2.1). |
| 2 | Write one batch, sync it, then report `Persisted` to the core | One sync covers all inputs of the turn. This is group commit. |
| 3 | Send every other message | These messages promise something about durable state. |
| 4 | Apply committed entries, answer waiting requests | |
| 5 | Do one bounded piece of snapshot work, if any | Section 6.5 |

The core returns one `Output` struct with a field per stage, not a list. Merging
the outputs of many inputs is then trivial, and there is no way to express a
wrong order.

`Persisted` carries the last durable index and term. The leader counts itself
towards a quorum only up to that index, and a candidate counts its own vote only
after it. A single-voter cluster needs no special case.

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

The log since the last snapshot is also held in memory. Log files are read only
during recovery.

### 4.2 Messages

Messages are one-way. A reply is a message like any other, so loss and
reordering need no extra concept. Every message carries `clusterID`, `from`,
`to` and `term`. A member drops a message whose `clusterID` or `to` is not its
own. The second check matters when a new member takes over an old address.

| Message | Main fields |
|---------|-------------|
| `PreVote`, `PreVoteReply` | `lastLogIndex`, `lastLogTerm`; `voteGranted` |
| `RequestVote`, `RequestVoteReply` | the same, plus `leadershipTransfer` |
| `AppendEntries` | `prevLogIndex`, `prevLogTerm`, `entries[]`, `leaderCommit`, `round` |
| `AppendEntriesReply` | `success`, `matchIndex`, `prevLogIndex`, `conflictIndex`, `conflictTerm`, `round` |
| `InstallSnapshot` | `lastIncludedIndex`, `lastIncludedTerm`, `offset`, `data`, `done`, `round` |
| `InstallSnapshotReply` | `lastIncludedIndex`, `nextOffset`, `round` |
| `TimeoutNow` | none |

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
| `AppendEntries` | `currentTerm`. Not the entries. | - |
| `AppendEntriesReply`, success | all entries up to `matchIndex` | A committed entry is lost. |
| `InstallSnapshotReply`, final | the installed snapshot | A committed entry is lost. |
| any reply that carries a newer term | `currentTerm` | Harmless in theory; covered by the same stage, so no exception is made. |

A reply may leave after a later input in the same turn has replaced the state it
describes, for example a success for entries that a newer leader then truncated.
This is safe. The replacing input had a higher term, the higher term is durable
in the same batch, and no crash can expose the state in between. The result is
the same as if the member had synced twice and its reply had been slow.

The simulator checks this table from outside the core: at each send it reads
what the simulated disk would return after power loss and compares.

### 4.4 Elections

- **Pre-vote** (thesis §9.6). A member first asks whether it could win. It is
  refused by anyone who heard from a leader within the minimum election timeout,
  or whose log is more up to date. `currentTerm` grows only after a majority says
  yes.
- **Leader stickiness** (thesis §4.2.3). `RequestVote` is ignored under the same
  recent-leader rule, unless it is marked as a leadership transfer.
- **Check-quorum** (thesis §6.2). A leader that has not heard from a quorum for
  one election timeout steps down.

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
`matchIndex` is more than a small bound behind. That check protects progress, not
safety.

**Votes do not depend on the receiver's own configuration.** A member that does
not know yet that it was promoted must still answer `RequestVote`. A member
campaigns if it is a voter in its latest configuration or in its latest committed
one. The second case is needed: a member that is being removed can be the only
live one that holds the newest entry.

**A leader that removes itself** keeps leading without counting itself, and steps
down when the entry commits (thesis §4.2.2).

### 4.8 Identity and bootstrap

A member ID is a random 64-bit number created with an empty data directory and
stored in it. It is **not** derived from the pod name: a StatefulSet pod returns
with the same name after its volume is replaced, and an old ID on an empty disk
would be a voter that has forgotten its votes.

A process with a new data directory belongs to no cluster and only waits. There
are two ways out:

- `schedctl bootstrap <address>` turns exactly one empty member into a
  one-voter cluster. It writes a genesis snapshot at index 1 with that
  configuration. It is refused if the member has any state.
- `schedctl member add <address>` asks a running cluster to add the process as a
  learner. Its log is empty, so nothing at index 1 can match, and the leader
  sends a snapshot. The snapshot carries the cluster ID and the configuration.

Every cluster of any size grows from one voter through the ordinary
membership path. Replacing a lost disk uses the same path.

*Rejected: a static list of initial members.* A wiped member would find itself in
that list, start with an empty log under its old identity, and could vote twice.

### 4.9 Leadership transfer and slow followers

To transfer, the leader stops accepting proposals, brings the target's
`matchIndex` up to its last index, and sends `TimeoutNow`. The target starts an
election at once, without pre-vote. If no higher term appears within one election
timeout, the leader resumes. A late or repeated `TimeoutNow` from the same term
costs at most one election.

A follower is caught up from the in-memory log when the entries are there and by
snapshot otherwise. Compaction keeps a tail of entries behind the snapshot so
that a short outage does not cause a snapshot transfer. The number of unanswered
messages per follower is bounded.

## 5. From proposal to answer

A request on the leader is encoded as a log entry. The replica remembers
`(index, term)` for it. When index is applied:

- same term: the waiting request gets the state machine's result;
- different term: the request gets `Unknown`. It may still be applied later under
  another index only if the client retries, and section 7.4 makes that safe.

Losing leadership answers all waiting requests with `Unknown`. A follower answers
`NotLeader` with the leader's address if it knows it.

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
by one across segments, so a sector is never all zeros. Padding means a page with
synced data is never written again.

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
- **missing**: all zeros, or the file ends before the sector does, or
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

A complete last batch may never have been synced. Keeping it is safe: it contains
entries a leader really sent and a vote this member really decided.

### 6.4 Rejoining after a crash or a failed sync

After a process crash or a failed sync, the last batch may be readable from the
page cache and absent from the disk. Trusting it would let the member acknowledge
data that a power loss then removes.

So recovery does not trust the last segment. It copies the valid batches into a
new temporary file, syncs it, renames it over the segment and syncs the
directory. Only then may the member send its first message. The copy also removes
a torn tail. If any step fails, the process stops again. Earlier segments need no
copy: the next segment was created only after their last sync succeeded.

*Rejected: calling `fsync` on the old file.* After a failure the pages may be
marked clean, and the call would succeed without writing.

### 6.5 Snapshots

The snapshot file contains, as one unit:

- member: `clusterID`, `memberID`, `currentTerm`, `votedFor`, `logStart`
- Raft: `lastIncludedIndex`, `lastIncludedTerm`, the configuration at that index
- state: sessions with their stored results, workflows, tasks, leases with their
  tokens, ready queues
- a checksum of the state

`logStart` is the number of the first batch in the oldest segment that recovery
needs. Older segments are garbage, even if a crash brings some of them back.

**Saving.** The state is encoded in memory at one applied index. Each turn then
writes one chunk to `snapshot.tmp` and syncs it, so the loop keeps running. After
the last chunk: rename over `snapshot`, sync the directory, and only then delete
old segments. `currentTerm` and `votedFor` in the file may be old by then; the
batches from `logStart` on are newer and win.

**Installing.** Chunks go to `incoming.tmp`, each synced, and the reply names the
next offset. On the last chunk:

1. If the local log already has an entry with the snapshot's last index and term,
   the snapshot adds nothing. Advance `commitIndex` and reply.
2. Otherwise start a new segment whose first batch has the current term and vote
   and no entries. Sync file and directory.
3. Write the member part with `logStart` pointing to that segment, sync, rename
   over `snapshot`, sync the directory. **This rename is the switch.** Before it,
   recovery sees the old state plus an empty batch. After it, recovery sees the
   new state and an empty log.
4. Restore the state machine, reply, delete old segments.

In step 3 the whole old log may go: if it had contained committed entries beyond
the snapshot, it would have matched in step 1.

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
| `OpenSession` | Creates a session. |
| `SubmitWorkflow` | Creates a workflow. Rejects cycles, unknown dependencies and anything over the limits. |
| `CancelWorkflow` | Ends a running workflow, revokes its leases. |
| `ClaimTask(types)` | Leases the oldest ready task of one of the types. Token = index of this entry. |
| `RenewLease(task, token)` | If the lease is active, increments its `renewal`. |
| `CompleteTask(task, token, outcome)` | If the lease is active, records success or failure. Otherwise `StaleLease`. |
| `TimerFired(key)` | Section 7.2. Proposed by the leader only. |

A failure, an expired lease and an attempt timeout each use up one attempt. While
attempts remain, the task waits in `Backoff` for `base * 2^(n-1)`, capped, and
becomes ready again. After the last attempt the task fails, the workflow fails,
and its unfinished tasks are cancelled.

A claim returns the payload and the results of the direct dependencies, so a task
can receive a reference to data that an earlier task produced.

Payloads and results pass through the log and stay in memory on every member.
They are therefore small and bounded. Large data lives outside, and the payload
carries a reference.

| Limit | Default |
|-------|---------|
| Payload or result of one task | 16 KiB |
| Tasks in a workflow | 256 |
| Dependencies of a task | 32 |
| One command | 1 MiB |
| Workflows held, finished ones included | 10,000 |
| Sessions | 10,000 |

Over a limit the request is refused. Nothing is evicted early to make room.

### 7.2 Time

The replicated state contains durations but no clock readings. Everything that
waits is an **armed timer** in the state, named by a key that includes the version
of what it watches:

| Timer | Key | When it fires |
|-------|-----|---------------|
| Lease | task, token, **renewal** | lease expires, attempt used up |
| Attempt timeout | task, token | the same, however often the lease was renewed |
| Backoff | task, attempt | task becomes ready |
| Session | session, **activity** | session and stored results are removed |
| Retention | workflow | finished workflow is removed |

The leader measures each duration on its own monotonic clock, from the moment it
applied the entry that armed the timer, and then proposes `TimerFired(key)`. The
state machine applies it only if **exactly that key** is still armed. A renewal
changes the key, so an expiry that raced with it does nothing. Whichever comes
first in the log wins. One rule covers all five timers.

**When the leader changes,** the new leader starts every armed timer from zero.
So

- a timer never fires early because of a failover,
- a failover can extend a wait by up to its full duration, and
- a cluster that changes leaders more often than a duration may never fire that
  timer. That delays work. It does not break a guarantee.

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

Claims are long polls. The leader proposes `ClaimTask` only when its applied state
has a matching ready task, so idle workers do not fill the log.

### 7.4 Retried requests

Every command except `OpenSession` and `TimerFired` carries `(session, seq,
firstUnacked)` (thesis §6.3).

- `seq` already has a stored result: return it, change nothing.
- `seq < firstUnacked`: a delayed duplicate of something the client has already
  finished with. Refuse.
- unknown session: `SessionExpired`. Refuse.
- otherwise: execute and store the result. Drop results below `firstUnacked`.

**How long this holds.** From the first execution until the client acknowledges
the result through `firstUnacked`, or until the session has applied no command for
the session timeout (default 1 h, measured by a single leader without
interruption). After that a retry is refused and never executed again, because
session IDs are log indices and an old one is not reused. The client then has to
read the state to learn what happened. Repeating `OpenSession` can leave an unused
session behind, which expires.

A session holds at most 64 unacknowledged results. Beyond that, new commands are
refused without being executed.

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

A failure prints one replay command. Shrinking applies delta debugging to the
plan and accepts a smaller plan only if the **same** invariant fails. The result is
a plan file that replays with one command.

### 8.2 The simulated disk

It keeps two views: what a process reads now, and per sector what could survive.
Power loss picks old or new for each unsynced sector, and a subset of unsynced
directory operations. A process crash keeps the first view. A failed sync marks
the sectors clean but not durable, so a process restart still reads them and a
later power loss removes them.

### 8.3 Coverage

Situations are named predicates over the trace. A run counts the ones it reaches.

| Area | Situation |
|------|-----------|
| Raft | leader crashes between send and sync; between sync and reply; an entry of an old term reaches a majority before a newer one is committed (Figure 8); two leaders in different terms at once; a deposed leader with a pending read; a vote split |
| Disk | power loss at each kind of write, sync, rename, unlink; torn last batch; failed sync, then restart, then power loss |
| Snapshot | crash at each step of saving and installing; installation during a configuration change; duplicated and reordered chunks |
| Membership | leader lost with an uncommitted configuration; configuration entry truncated; leader removes itself; transfer interrupted |
| Scheduler | expiry and renewal in flight together, in both orders; completion after reassignment; retry after failover; retry after snapshot restore; cancellation racing a completion; timer proposal from a deposed leader |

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
| A new leader's log contains every committed entry | on election |
| The same entry is applied at each index everywhere | on apply |
| A committed entry is durable on a quorum of its configuration | on commit |
| Each message is backed by durable state (section 4.3) | on send |
| Encoded state is equal at equal applied index | on apply, sampled |
| Every accepted completion had the active lease in an independent replay of the committed commands | on apply |
| Tokens grow | on apply |
| Every acknowledged workflow exists until its retention timer fired | on apply and at the end |

Every run ends with a healing phase. Faults stop, stopped members with damaged
disks are replaced, and the cluster must elect a leader and finish every workflow
within a bound. This catches deadlocks that safety checks do not see.

### 8.5 Trace format

JSON lines. The first line holds the build, configuration, seed, profile and plan.
Every other line is one event:

```json
{"n":4182,"t":3207115,"node":"c","kind":"send","turn":911,"data":{"type":"AppendEntries","to":"a","term":7}}
```

`n` is the event number, `t` virtual microseconds. Kinds: `input`, `send`,
`deliver`, `drop`, `write`, `sync`, `rename`, `role`, `commit`, `apply`, `crash`,
`restart`, `fault`, `timer`, `client`, `violation`. Field order is fixed, so equal
runs are equal bytes. The determinism test runs seeds twice and compares hashes.

The replay viewer, the conformance check and the coverage counters all read this
one format.

## 9. Formal model

`model/Lease.tla`, written before `internal/sched`.

It abstracts Raft to what section 1.1 promises: a sequence of applied commands.
Proposals wait in a set. A step applies any one of them, or loses it. A failover
keeps the applied state, resets the leader's timers and leaves old proposals in
the set, so an expiry proposed by a deposed leader can still arrive.

Variables: tasks with lease, token and renewal; proposals in flight; what each
worker believes; the highest token seen by one outside resource.

Properties: at most one accepted completion per task; an accepted completion holds
the active lease; tokens grow; an expiry that observed an old renewal has no
effect; the resource never accepts a token lower than one it has seen. One
property is expected to **fail** and is kept to document section 7.5: "the resource
never accepts a write from a worker without a lease".

A constant removes the fencing check. TLC must then report a counterexample.

**Conformance.** The simulator writes the applied scheduler commands with their
results as a behaviour of the model, and TLC checks that the model allows it. This
ties the code to the model for the runs that are checked. It is not a proof that
the code refines the model.

## 10. Test plan

| Layer | Method |
|-------|--------|
| Pure Raft and scheduler | Table tests for each rule, named after the behaviour |
| Decoders and `Apply` | Go fuzzing: no panic, no accepted damage |
| Whole cluster | Simulator campaigns with coverage minimums |
| Client view | porcupine, with a sequential model written separately |
| Museum | Each patch must be caught by the named check |
| Real disk | Kill loops against the OS file system |
| Real processes | `kill -9` of the leader under load |
| Kubernetes | `make demo` |

**Linearizability model.** Expiry and retry are internal events that no client
sees, so the model is nondeterministic: a claim may return a task that looks leased
if its token is larger than every earlier one, which implies that an expiry
happened. A completion with a token that a later claim replaced must never be
accepted. An operation without an answer stays open until the end of the history,
with any result allowed. A retry under the same `seq` is part of the same
operation.

### 10.1 Bug museum

| Bug | Expected to be caught by | Milestone |
|-----|--------------------------|-----------|
| Vote sent before it is durable | one leader per term; send check | 1 |
| Old-term entry committed by counting (Figure 8) | same entry applied everywhere | 1 |
| Success sent before entries are durable | committed entry durable on a quorum | 1 |
| Read confirmed by an older round | linearizability | 2 |
| Session table missing from the snapshot | state equality; linearizability | 2, 4 |
| Last batch trusted after a failed sync | committed entry durable on a quorum | 2 |
| Log deleted before the snapshot is durable | recovery fails; committed entry lost | 2 |
| Configuration change before a commit in the term | one leader per term; same entry applied | 3 |
| Token not checked on completion | independent replay | 4 |
| Expiry ignores the renewal | independent replay; model conformance | 4 |

Patches are applied to a temporary copy. A patch that no longer applies fails the
test, so the museum cannot rot unnoticed.

## 11. Real system

- **Raft transport**: one gRPC stream per direction and peer, with a bounded queue.
  When the queue is full, messages are dropped. Raft already handles loss.
- **Client API**: unary calls. Clients try members until one is the leader.
- **Back pressure**: the replica's inbox and the uncommitted part of the log are
  bounded. Beyond that, requests are refused before they are proposed.
- **Shutdown**: stop accepting requests, transfer leadership, finish the turn,
  exit. Skipping this is safe; it only shortens the interruption.
- **Metrics**: Prometheus text format, written with the standard library.

### 11.1 Kubernetes

A StatefulSet with one volume per pod, a headless Service with
`publishNotReadyAddresses: true` so that peers find each other before they are
ready, a readiness probe for client traffic only, and a disruption budget of
`maxUnavailable: 1`. A pod that waits to join is alive but not ready.

A NetworkPolicy is a doubtful tool for the demo partition. In `kube-network-policies`,
which kind's CNI uses, packets of established connections are accepted by a
connection tracking rule. A long-lived gRPC stream may therefore survive the
policy. This will be measured in milestone 6. The fallback is dropping packets in
the kind node's network namespace. Either way, the demo first proves that the
partition blocks traffic.

## 12. Measurements

An open-loop generator sends at a fixed rate and measures from the time each
request was **due**, so a stalled server is not hidden by a waiting client.
Failover time is measured from killing the leader to the first command accepted
by the next one, over many kills. Hardware, command and raw data are published
with every number.

## 13. Open risks

| Risk | Plan |
|------|------|
| Encoding a full snapshot in one turn may stall the loop too long | Measure in milestone 2 at the limits in section 7.1. Lower the limits or encode incrementally. |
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
