# raft-scheduler

[![CI](https://github.com/gokcemkamisli/raft-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/gokcemkamisli/raft-scheduler/actions/workflows/ci.yml)

A workflow scheduler that survives the loss of machines, written in Go. Clients submit graphs of
tasks, and workers run them. The state is replicated by a Raft implementation written for this
repository, so there is no database and no etcd next to it.

- **An acknowledged workflow is not lost** while a majority of the members keep their disks.
- **A worker that was presumed dead cannot overwrite newer work.** Each lease has a fencing token,
  and the scheduler accepts a result only from the active lease.
- **A repeated request runs once**, also if the leader died before it could answer.

It is for a small service that needs retries, dependencies and leases that survive a crash, but no
database to operate. [Temporal](https://temporal.io) does far more: workflows written as code, long
histories, many languages. Choose it for anything large. This project is small enough to read.

It keeps its state in memory, 64 MiB by default. Without [certificates](#secure-it), whoever reaches
a member can change the cluster. See also [Limits](#limits).

## Try it

This needs Go. Build it and start three members:

```sh
mkdir -p bin data/1 data/2 data/3
go build -o bin/ ./cmd/...
for i in 1 2 3; do
  bin/schedd -listen localhost:700$i -address localhost:700$i -data data/$i 2> data/$i.log &
done
```

The first one begins the cluster. The others join it as learners, and become voters once they
have caught up:

```sh
bin/schedctl bootstrap localhost:7001
for i in 2 3; do
  id=$(bin/schedctl -members localhost:7001 member add localhost:700$i | awk '{print $2}')
  bin/schedctl -members localhost:7001 member promote $id
done
```

Start a worker and submit a workflow of two tasks. `submit` prints the ID that `get` needs:

```sh
MEMBERS=localhost:7001,localhost:7002,localhost:7003
bin/demoworker -members $MEMBERS &
echo '[{"type": "join", "payload": "a"}, {"type": "join", "payload": "b", "dependencies": [0]}]' |
  bin/schedctl -members $MEMBERS submit -
bin/schedctl -members $MEMBERS get <id>
```

```
succeeded
TASK  TYPE  STATE      ATTEMPTS  TOKEN  RESULT
0     join  succeeded  1         14     "a"
1     join  succeeded  1         16     "a+b"
```

Now kill the first member and submit again. The last line stops the rest:

```sh
pkill -9 -f 'schedd -listen localhost:7001'
echo '[{"type": "join", "payload": "c"}]' | bin/schedctl -members $MEMBERS submit -
pkill -f 'bin/(schedd|demoworker)'
```

`make demo` needs docker, kind and kubectl. It runs five members on a local Kubernetes and checks
three things:

1. The leader is killed with `kill -9` while workflows are submitted. All of them finish.
2. A worker is cut off while it runs a task. Another one gets the task, and the late result of
   the first is refused.
3. Every member is restarted, one after the other, while workflows are submitted. All of them finish.

## Use it

A worker registers a handler for each type of task:

```go
err := worker.Run(ctx, worker.Config{
	Addresses: members,
	Slots:     4,
	Handlers: map[string]worker.Handler{
		"resize": func(ctx context.Context, t worker.Task) ([]byte, error) {
			return resize(ctx, t.Payload, t.Token) // t.Inputs has the results of the dependencies.
		},
	},
})
```

A client submits a workflow in a session, which numbers its commands:

```go
c, err := client.New(members...)
s, err := c.OpenSession(ctx)
id, err := s.Submit(ctx, []client.Task{
	{Type: "fetch", Payload: url, MaxAttempts: 3, MaxResultBytes: 1024},
	{Type: "resize", Dependencies: []int{0}, MaxAttempts: 3, MaxResultBytes: 1024},
})
w, err := c.Workflow(ctx, id)
```

If the client may crash before it learns the ID, let it choose a key, such as the number of an
order: `s.SubmitWithKey(ctx, "order 42", tasks)`. Repeated later, also by another process, this
returns the same workflow. The key is free again when the workflow is deleted.

`schedctl list failed` shows which workflows have failed, and `c.Workflows` does the same in Go.

A task fails if its result is longer than `MaxResultBytes`, which is 0 if you leave it out.

A task can run more than once, because no scheduler can tell a dead worker from a slow one. A
handler that writes somewhere should pass `t.Token` along, and that place should refuse a token
lower than one it has seen. [`internal/fencedstore`](internal/fencedstore) shows how.

## Secure it

With `-tls`, all connections are encrypted, and both sides have to show a certificate. The flag takes
a directory with `ca.crt`, `tls.crt` and `tls.key`, as in a Kubernetes secret from cert-manager.
`schedctl` can make them too:

```sh
bin/schedctl cert certs/authority certs/member localhost   # the hosts at which members are reached
bin/schedctl cert certs/authority certs/client             # no host: for clients and workers
bin/schedd -tls certs/member -listen localhost:7001 -address localhost:7001 -data data/1
bin/schedctl -tls certs/client -members localhost:7001 list
```

In Go, use `client.NewWithTLS("certs/client", members...)` and the field `TLS` of `worker.Config`.

The certificate of a client allows it to submit and run tasks. Only that of a member allows it to
take part in Raft, and to run `bootstrap`, `member`, `transfer` and `upgrade`. A renewed certificate
is used without a restart. Keep `certs/authority/ca.key` away from the members: it can make any
certificate.

## Upgrade it

Members of the old and the new build work together, so a cluster is upgraded while it runs: stop one
member, start the new build with the same data, and go on with the next one. New features wait
until every member can use them:

```sh
bin/schedctl -members $MEMBERS upgrade
```

Until then you can return to the old build in the same way.

## How it works

```
 clients, workers                       other members
        |  gRPC                              |  gRPC
 +------v------------------------------------v---------+
 | server    one goroutine takes all input             |
 |   service     waiting claims, timers                |
 |   replica     runs effects in one fixed order       |
 |     raft      elections, log, membership   (pure)   |
 |     session   runs a repeated command once (pure)   |
 |     sched     workflows, leases, tokens    (pure)   |
 |     store     log segments, snapshots, recovery     |
 +-----------------------------------------------------+
```

Raft and the scheduler are pure state machines: they take an input and return what has to be
written, sent or applied. The replica does that in one order, in which nothing is promised before
it is on disk. Clock, network and disk sit below it and can be replaced. That is how a whole
cluster can run in one goroutine from one seed, on the code that ships.

Raft comes with pre-vote, linearizable reads, snapshots, learners, changes of one member at a time
and leadership transfer. [`docs/design.md`](docs/design.md) has the exact guarantees, the failure
model, and the alternatives that were rejected.

## Performance

Three members and all clients on one laptop (Apple M5 Max, macOS 27.2, `make bench`), without TLS.
Workflows of one task arrive at a fixed rate for 8 s, whether or not earlier ones were answered.
Times count from the moment at which a submission was due, so waiting is included.

These are bursts. The benchmark deletes finished workflows after 5 s; by default they are kept for
24 hours. The 64 MiB of state hold about 160,000 small workflows, so with the default the
cluster is full after 20 s at 8,000 per second, and sustains about 2 per second over a day.
`-retention` of `schedd` sets the time when a cluster is created.

| Workflows per second | Accepted, median | Accepted, p99 | Task starts, median | Task starts, p99 |
|---:|---:|---:|---:|---:|
| 100 | 35 ms | 47 ms | 66 ms | 84 ms |
| 1,000 | 33 ms | 47 ms | 62 ms | 81 ms |
| 4,000 | 35 ms | 48 ms | 68 ms | 84 ms |
| 8,000 | 36 ms | 51 ms | 69 ms | 89 ms |

The time hardly depends on the load, because it is spent waiting for the disk. One write takes all
commands that have arrived, so more load makes the writes larger, not more frequent. A write that
really reaches this SSD takes 3.9 ms, and 9.8 ms while the other two members write to it too. I have
not measured members on separate machines, or a rate at which it breaks down.

**Failover.** After `kill -9` of the leader, the next one accepted a workflow within 1.41 s in the
median of 20 kills, and within 2.03 s in the slowest. The election timeout is 1 s and can be set lower.

## How it is tested

- **Simulation.** `make sim` runs 4,000 clusters under partitions, crashes, power loss, damaged
  sectors and changes of members. A checker outside the cluster compares every step with the
  guarantees. The campaign fails if a rare situation, such as an old entry being overwritten, did
  not occur often enough. To show that the simulator is not blind, a test puts
  [five known bugs](internal/sim/testdata/bugs) into the code, and it has to find each.
- **Real processes.** [A test](cmd/schedd/schedd_test.go) kills the leader five times with
  `kill -9` under load. It then checks that no acknowledged workflow is lost or doubled. Another
  one replaces a cluster of an older build, one process at a time.
- **Linearizability.** Porcupine checks what the simulated clients saw.

These tests do not see everything. The simulator found that a refusal from an old term could look
like a conflict in the log (`24967e8`). But reviews found bugs that it was blind to:

- Followers never caught up under load. It tolerated members that lagged a little (`04d4b72`).
- Leases ended early after a slow disk write. Time stands still during a simulated turn (`aada742`).
- Removing a live member while another one was dead could lock the cluster for good. The simulated
  operator always removes the dead one first (`6fc6d4c`).

## Limits

- Certificates know only members and clients. Every client sees and can cancel all workflows.
- To begin or end the use of TLS, all members have to stop at once. `/metrics` never uses it.
- One Raft group, and the state fits in memory. Finished workflows count until they are deleted,
  after 24 hours by default. When the state is full, new workflows are refused.
- A payload or result has at most 16 KiB, and one attempt of a task at most an hour.
- Clients and workers get a list of addresses and do not learn new ones.
- `/ready` means that a member hears a leader, not that it has caught up.
- A member stops when its disk returns damaged data, and an operator has to replace it. If a
  majority of the disks is lost, the state is lost.
- After `schedctl upgrade` there is no way back to an older build.
- It has run in tests and on local Kubernetes, never in production.

## Development

| Command | |
|---|---|
| `make test` | all tests with the race detector |
| `make sim` | the simulation campaign |
| `make bench` | the measurements above |
| `make demo` | the demo on local Kubernetes |
| `make lint` | golangci-lint, and the rules for imports between packages |

To read the code, begin with [`internal/raft/raft.go`](internal/raft/raft.go), then
[`internal/replica`](internal/replica) and
[`internal/sched/scheduler.go`](internal/sched/scheduler.go).

## License

[MIT](LICENSE)
