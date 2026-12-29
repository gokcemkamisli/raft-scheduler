package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/client"
	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	"github.com/gokcemkamisli/raft-scheduler/internal/fencedstore"
	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
	"github.com/gokcemkamisli/raft-scheduler/worker"
)

var binaries string

func TestMain(m *testing.M) {
	os.Exit(func() int {
		dir, err := os.MkdirTemp("", "schedd")
		if err != nil {
			panic(err)
		}
		defer os.RemoveAll(dir) //nolint:errcheck // the system removes it later
		flag.Parse()
		build := []string{"build", "-race", "-o", dir, ".", "../schedctl"}
		if flag.Lookup("test.bench").Value.String() != "" {
			build = slices.Delete(build, 1, 2) // The race detector would be measured too.
		}
		if out, err := exec.Command("go", build...).CombinedOutput(); err != nil {
			panic(string(out))
		}
		binaries = dir
		return m.Run()
	}())
}

// member is a process that can be killed and started again.
type member struct {
	address string
	binary  string
	args    []string
	log     *os.File
	process *exec.Cmd
	api     schedulerv1.OperatorServiceClient
}

func newMember(t testing.TB, flags ...string) *member {
	t.Helper()
	return newMemberOf(t, filepath.Join(binaries, "schedd"), flags...)
}

func newMemberOf(t testing.TB, binary string, flags ...string) *member {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := certs.Load(tlsOf(flags))
	if err != nil {
		t.Fatal(err)
	}
	connection, err := rpc.Connect(address, credentials)
	if err != nil {
		t.Fatal(err)
	}
	m := &member{
		address: address, binary: binary, log: log, api: schedulerv1.NewOperatorServiceClient(connection),
		args: append([]string{"-listen", address, "-address", address, "-data", data, "-poll", "2s"}, flags...),
	}
	m.start(t)
	t.Cleanup(func() {
		m.kill(t)
		connection.Close() //nolint:errcheck // nothing is left to send
		if data, err := os.ReadFile(log.Name()); err != nil || t.Failed() || strings.Contains(string(data), "DATA RACE") {
			t.Errorf("log of %s: %v\n%s", address, err, data)
		}
	})
	return m
}

func tlsOf(flags []string) string {
	if i := slices.Index(flags, "-tls"); i >= 0 {
		return flags[i+1]
	}
	return ""
}

func (m *member) start(t testing.TB) {
	t.Helper()
	m.process = exec.Command(m.binary, m.args...)
	m.process.Stdout, m.process.Stderr = m.log, m.log
	if err := m.process.Start(); err != nil {
		t.Fatal(err)
	}
}

func (m *member) kill(t testing.TB) {
	t.Helper()
	if err := m.process.Process.Kill(); err != nil {
		t.Error(err)
	}
	if err := m.process.Wait(); err == nil || err.Error() != "signal: killed" {
		t.Errorf("%s ended by itself: %v", m.address, err)
	}
}

func (m *member) status() *schedulerv1.GetMemberResponse {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, _ := m.api.GetMember(ctx, &schedulerv1.GetMemberRequest{}) //nolint:errcheck // nil has no leader
	return r
}

type cluster []*member

func newCluster(t testing.TB, size int, flags ...string) cluster {
	t.Helper()
	var c cluster
	for range size {
		c = append(c, newMember(t, flags...))
	}
	c.form(t)
	return c
}

func (c cluster) form(t testing.TB) {
	t.Helper()
	c.schedctl(t, "bootstrap", c[0].address)
	for _, m := range c[1:] {
		c.schedctl(t, "member", "add", m.address)
		c.schedctl(t, "member", "promote", fmt.Sprint(m.status().GetId()))
	}
}

func (c cluster) addresses() (all []string) {
	for _, m := range c {
		all = append(all, m.address)
	}
	return all
}

func (c cluster) schedctl(t testing.TB, args ...string) string {
	t.Helper()
	out, err := c.trySchedctl(args...)
	if err != nil {
		t.Fatalf("schedctl %v: %v\n%s", args, err, out)
	}
	return out
}

func (c cluster) trySchedctl(args ...string) (string, error) {
	flags := []string{"-members", strings.Join(c.addresses(), ","), "-tls", tlsOf(c[0].args)}
	command := exec.Command(filepath.Join(binaries, "schedctl"), append(flags, args...)...)
	command.Env = append(os.Environ(), "GORACE=atexit_sleep_ms=0") // It is 1 s by default.
	out, err := command.CombinedOutput()
	return string(out), err
}

// leader waits for one with a higher term than a former one.
func (c cluster) leader(t testing.TB, former uint64) (*member, uint64) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, m := range c {
			if s := m.status(); s.GetLeading() && s.GetTerm() > former {
				return m, s.GetTerm()
			}
		}
	}
	t.Fatal("no leader")
	return nil, 0
}

// load submits workflows of three tasks, each of which appends to the result of the one before.
type load struct {
	client *client.Client
	store  *fencedstore.Store

	mu           sync.Mutex
	acknowledged map[string]uint64          // workflow of each submission
	unknown      int                        // submissions without an answer
	seen         map[string]map[uint64]bool // workflows that workers have seen, by submission
	last         time.Time
	longest      time.Duration // without an acknowledgement
}

func (l *load) submit(ctx context.Context, t *testing.T, client int) {
	s, err := l.client.OpenSession(ctx)
	if err != nil {
		t.Error(err)
		return
	}
	for n := 0; ctx.Err() == nil; n++ {
		name := fmt.Sprintf("%d-%d", client, n)
		task := func(dependencies ...int) clientTask {
			return clientTask{Type: "append", Payload: []byte(name), Dependencies: dependencies, MaxAttempts: 100, MaxResultBytes: 100}
		}
		id, err := s.Submit(ctx, []clientTask{task(), task(0), task(1)})
		l.mu.Lock()
		if err == nil {
			l.acknowledged[name] = id
			l.longest = max(l.longest, time.Since(l.last))
			l.last = time.Now()
		} else if l.unknown++; ctx.Err() == nil {
			t.Errorf("submission %s: %v", name, err)
		}
		l.mu.Unlock()
		time.Sleep(rand.N(20 * time.Millisecond))
	}
}

type clientTask = client.Task

func (l *load) handle(_ context.Context, t worker.Task) ([]byte, error) {
	name := string(t.Payload)
	l.mu.Lock()
	if l.seen[name] == nil {
		l.seen[name] = map[uint64]bool{}
	}
	l.seen[name][t.Workflow] = true
	l.mu.Unlock()
	result := name
	if len(t.Inputs) > 0 {
		result = string(t.Inputs[0]) + "+" + name
	}
	time.Sleep(rand.N(10 * time.Millisecond))
	return []byte(result), l.store.Write(fmt.Sprint(t.Workflow, "/", t.Position), fencedstore.Record{Token: t.Token, Value: result})
}

func TestNothingIsLostWhenLeadersAreKilled(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, "-election-timeout", "300ms", "-heartbeat", "50ms", "-lease", "2s")
	api, err := client.New(c.addresses()...)
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close() //nolint:errcheck // every answer has arrived
	l := &load{client: api, store: fencedstore.New(), acknowledged: map[string]uint64{}, seen: map[string]map[uint64]bool{}, last: time.Now()}

	working, stopWorkers := context.WithCancel(t.Context())
	submitting, stopClients := context.WithCancel(t.Context())
	var workers, clients sync.WaitGroup
	workers.Go(func() {
		if err := worker.Run(working, worker.Config{Addresses: c.addresses(), Slots: 16, Handlers: map[string]worker.Handler{"append": l.handle}}); err != nil {
			t.Error(err)
		}
	})
	for i := range 8 {
		clients.Go(func() { l.submit(submitting, t, i) })
	}

	const kills = 5
	term := uint64(0)
	for range kills {
		leader, now := c.leader(t, term)
		term = now
		time.Sleep(500 * time.Millisecond)
		leader.kill(t)
		c.leader(t, term)
		leader.start(t)
		time.Sleep(500 * time.Millisecond)
	}
	stopClients()
	clients.Wait()

	for name, id := range l.acknowledged {
		w := finished(t, api, id)
		if w.State != client.WorkflowSucceeded {
			t.Fatalf("workflow %d is %s", id, w.State)
		}
		for i, task := range w.Tasks {
			want := strings.Repeat(name+"+", i) + name
			if got := string(task.Result); got != want {
				t.Errorf("workflow %d: task %d has the result %q, want %q", id, i, got, want)
			}
			if got := l.store.Read(fmt.Sprint(id, "/", i)); got.Value != want || got.Token != task.Token {
				t.Errorf("workflow %d: task %d has token %d and the store has %+v", id, i, task.Token, got)
			}
		}
	}
	stopWorkers()
	workers.Wait()
	for name, workflows := range l.seen {
		if id, ok := l.acknowledged[name]; len(workflows) != 1 || ok && !workflows[id] {
			t.Errorf("submission %s became the workflows %v, the client knows %d", name, workflows, id)
		}
	}
	t.Logf("%d workflows acknowledged, %d outcomes unknown, %d leaders killed, at most %v without an acknowledgement",
		len(l.acknowledged), l.unknown, kills, l.longest.Round(time.Millisecond))
}

func finished(t *testing.T, c *client.Client, id uint64) client.Workflow {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		w, err := c.Workflow(ctx, id)
		if err != nil {
			t.Fatalf("workflow %d: %v; last state %+v", id, err, w)
		}
		if w.State != client.WorkflowRunning {
			return w
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestIdleClusterForgetsSessionsButNotWorkers(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 1, "-session-timeout", "1s")
	api, err := client.New(c.addresses()...)
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close() //nolint:errcheck // every answer has arrived
	idle, err := api.OpenSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	defer workers.Wait()
	defer stop()
	workers.Go(func() {
		echo := func(_ context.Context, t worker.Task) ([]byte, error) { return t.Payload, nil }
		if err := worker.Run(ctx, worker.Config{Addresses: c.addresses(), Slots: 2, Handlers: map[string]worker.Handler{"echo": echo}}); err != nil {
			t.Error(err)
		}
	})
	time.Sleep(4 * time.Second)

	tasks := []client.Task{{Type: "echo", Payload: []byte("hello"), MaxAttempts: 1, MaxResultBytes: 10}}
	if _, err := idle.Submit(t.Context(), tasks); !errors.Is(err, client.ErrSessionEnded) || errors.Is(err, client.ErrOutcomeUnknown) {
		t.Errorf("a command of an idle session: %v", err)
	}
	s, err := api.OpenSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.Submit(t.Context(), tasks)
	if err != nil {
		t.Fatal(err)
	}
	if w := finished(t, api, id); w.State != client.WorkflowSucceeded || string(w.Tasks[0].Result) != "hello" {
		t.Errorf("the workflow ended as %+v", w)
	}
}

func TestSchedctl(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3)
	file := filepath.Join(t.TempDir(), "workflow.json")
	if err := os.WriteFile(file, []byte(`[{"type": "a", "payload": "x"}, {"type": "b", "dependencies": [0]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	id := strings.TrimSpace(c.schedctl(t, "submit", file))
	if out := c.schedctl(t, "get", id); !strings.HasPrefix(out, "running\n") || !strings.Contains(out, "ready") || !strings.Contains(out, "blocked") {
		t.Errorf("get shows\n%s", out)
	}
	c.schedctl(t, "cancel", id)
	if out := c.schedctl(t, "get", id); !strings.HasPrefix(out, "cancelled\n") {
		t.Errorf("get shows\n%s", out)
	}

	id = c.schedctl(t, "submit", file, "order 42")
	if again := c.schedctl(t, "submit", file, "order 42"); again != id {
		t.Errorf("the same key gives the workflows %s and %s", id, again)
	}
	if out := c.schedctl(t, "list", "running"); !strings.Contains(out, "order 42") || strings.Contains(out, "cancelled") {
		t.Errorf("list running shows\n%s", out)
	}
	if out := c.schedctl(t, "list"); strings.Count(out, "\n") != 3 {
		t.Errorf("list shows\n%s", out)
	}

	_, term := c.leader(t, 0)
	c.schedctl(t, "transfer")
	leader, _ := c.leader(t, term)
	lost := c[0]
	if lost == leader {
		lost = c[1]
	}
	stranger := newCluster(t, 1)[0]
	if out, err := c.trySchedctl("member", "add", stranger.address); err == nil || !strings.Contains(out, "another cluster") {
		t.Errorf("adding a member of another cluster: %v\n%s", err, out)
	}
	old := fmt.Sprint(lost.status().GetId())
	replacement := newMember(t)
	c.schedctl(t, "member", "replace", old, replacement.address)
	next := newMember(t).address
	advice := fmt.Sprintf("member add %s, member promote ", next)
	if out, err := c.trySchedctl("member", "replace", old, next); err == nil || !strings.Contains(out, advice) {
		t.Errorf("replacing a member that is gone: %v\n%s\nwant the advice %q", err, out, advice)
	}
	for _, wrong := range [][]string{
		{"member", "remove", old}, // It is gone.
		{"member", "promote", "12345"},
		{"member", "replace", fmt.Sprint(leader.status().GetId()), replacement.address},             // It is a voter already.
		{"-timeout", "2s", "member", "replace", fmt.Sprint(leader.status().GetId()), "127.0.0.1:1"}, // Nobody listens.
	} {
		if out, err := c.trySchedctl(wrong...); err == nil {
			t.Errorf("schedctl %v succeeds:\n%s", wrong, out)
		}
	}
	c.schedctl(t, "bootstrap", c[0].address) // Like a repeated request, it changes nothing.
	out := c.schedctl(t, "member", "list")
	if strings.Contains(out, old) || !strings.Contains(out, replacement.address) || strings.Count(out, "voter") != 2 || strings.Count(out, "leader") != 1 {
		t.Errorf("member list shows\n%s", out)
	}
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !condition(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still waiting: %s", what)
		}
	}
}

// letLead stops the third member for a while, because the leader chooses its successor.
func (c cluster) letLead(t *testing.T, next *member) {
	t.Helper()
	leader, _ := c.leader(t, 0)
	if leader == next {
		return
	}
	third := c[slices.IndexFunc(c, func(m *member) bool { return m != leader && m != next })]
	third.kill(t)
	eventually(t, "the new build to lead", func() bool {
		c.trySchedctl("transfer") //nolint:errcheck // The leader may still count on the third.
		return next.status().GetLeading()
	})
	third.start(t)
}

// firstBuild is the last one that knows only version 1.
const firstBuild = "github.com/gokcemkamisli/raft-scheduler/cmd/schedd@v0.0.0-20261227141242-98d17404a35a"

func TestClusterIsUpgradedWhileItRuns(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	install := exec.Command("go", "install", firstBuild)
	install.Env = append(os.Environ(), "GOBIN="+dir, "GOPRIVATE=github.com/gokcemkamisli/raft-scheduler")
	if out, err := install.CombinedOutput(); err != nil {
		t.Fatalf("installing the first build: %v\n%s", err, out)
	}
	var c cluster
	for range 3 {
		c = append(c, newMemberOf(t, filepath.Join(dir, "schedd"), "-election-timeout", "300ms", "-heartbeat", "50ms"))
	}
	c.form(t)
	file := filepath.Join(t.TempDir(), "workflow.json")
	if err := os.WriteFile(file, []byte(`[{"type": "a", "payload": "x"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	refused := func(reason string, args ...string) {
		t.Helper()
		if out, err := c.trySchedctl(args...); err == nil || !strings.Contains(out, reason) {
			t.Errorf("schedctl %v: %v\n%s\nwant %q", args, err, out, reason)
		}
	}

	var ids []string
	restart := func(m *member, binary string) {
		t.Helper()
		m.kill(t)
		m.binary = binary
		m.start(t)
		ids = append(ids, strings.TrimSpace(c.schedctl(t, "submit", file)))
	}
	oldBuild, newBuild := c[0].binary, filepath.Join(binaries, "schedd")
	restart(c[0], newBuild)
	c.letLead(t, c[0]) // The old builds must understand the new one.
	ids = append(ids, strings.TrimSpace(c.schedctl(t, "submit", file)))
	refused("a member runs an older build", "upgrade")
	restart(c[0], oldBuild)
	for _, m := range c {
		restart(m, newBuild)
	}
	refused("until it is upgraded", "submit", file, "order 42")
	eventually(t, "every member to say what it knows", func() bool {
		out, err := c.trySchedctl("upgrade")
		return err == nil && out == "the cluster runs version 2\n"
	})
	ids = append(ids, strings.TrimSpace(c.schedctl(t, "submit", file, "order 42")))

	for _, m := range c {
		m.kill(t)
	}
	for _, m := range c {
		m.start(t)
	}
	if again := strings.TrimSpace(c.schedctl(t, "submit", file, "order 42")); again != ids[len(ids)-1] {
		t.Errorf("after a restart the key finds the workflow %s, want %s", again, ids[len(ids)-1])
	}
	list := c.schedctl(t, "list")
	for _, id := range ids {
		if !strings.Contains(list, "\n"+id+" ") {
			t.Errorf("workflow %s is missing in\n%s", id, list)
		}
	}
	if n := strings.Count(list, "\n"); n != 1+len(ids) {
		t.Errorf("%d workflows, want %d", n-1, len(ids))
	}
}
