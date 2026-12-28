package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

// process is a server in this process. Its directory and address outlive it.
type process struct {
	*Server
	config Config
	stop   func()
}

func newProcess(t *testing.T, changes ...func(*Config)) *process {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &process{config: Config{
		Dir: t.TempDir(), Address: l.Addr().String(), PollTime: time.Second,
		Timing:    raft.Timing{ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond},
		Scheduler: sched.DefaultSettings(), Sessions: session.DefaultSettings(), Log: slog.New(slog.DiscardHandler),
	}}
	for _, change := range changes {
		change(&p.config)
	}
	p.run(t, l)
	return p
}

func (p *process) restart(t *testing.T) {
	t.Helper()
	p.stop()
	l, err := net.Listen("tcp", p.config.Address)
	if err != nil {
		t.Fatal(err)
	}
	p.run(t, l)
}

func (p *process) run(t *testing.T, l net.Listener) {
	t.Helper()
	s, err := New(p.config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		if err := s.Run(ctx, l); err != nil {
			t.Errorf("Run: %v", err)
		}
	}()
	p.Server = s
	p.stop = func() { cancel(); <-ended }
	t.Cleanup(func() { p.stop() })
}

// inLoop runs a function in the loop of the server and returns its result.
func inLoop[T any](p *process, f func() T) T {
	c := make(chan T, 1)
	p.inputs <- func() error { c <- f(); return nil }
	return <-c
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !condition(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still waiting: %s", what)
		}
	}
}

func (p *process) leads() bool {
	return inLoop(p, func() bool { return p.member != nil && p.member.replica.Leading() })
}

func (p *process) applied() uint64 {
	return inLoop(p, func() uint64 {
		if p.member == nil {
			return 0
		}
		return p.member.raft.Status().LastApplied
	})
}

func leaderOf(t *testing.T, processes ...*process) (leader *process) {
	t.Helper()
	eventually(t, "a leader", func() bool {
		for _, p := range processes {
			if p.leads() {
				leader = p
				return true
			}
		}
		return false
	})
	return leader
}

func (p *process) change(t *testing.T, c raft.Change) {
	t.Helper()
	eventually(t, "a change of the members", func() bool {
		result := make(chan error, 1)
		p.inputs <- func() error {
			p.member.replica.Change(c, func(err error) { result <- err })
			return nil
		}
		err := <-result
		if err != nil && !errors.Is(err, raft.ErrNotReady) {
			t.Fatal(err)
		}
		return err == nil
	})
}

func newCluster(t *testing.T, n int) (processes []*process) {
	t.Helper()
	for range n {
		processes = append(processes, newProcess(t))
	}
	first := processes[0]
	if err := inLoop(first, first.bootstrap); err != nil {
		t.Fatal(err)
	}
	leaderOf(t, first)
	for _, p := range processes[1:] {
		first.change(t, raft.Change{Kind: raft.AddLearner, ID: p.identity.Member, Address: p.config.Address})
		first.change(t, raft.Change{Kind: raft.Promote, ID: p.identity.Member})
	}
	return processes
}

func TestClusterGrowsFromOneMember(t *testing.T) {
	processes := newCluster(t, 3)
	leader := leaderOf(t, processes...)
	want := leader.applied()
	for i, p := range processes {
		eventually(t, "every member to have the whole log", func() bool { return p.applied() >= want })
		if got := inLoop(p, func() uint64 { return p.identity.Cluster }); got != uint64(processes[0].identity.Member) {
			t.Errorf("member %d belongs to cluster %d", i, got)
		}
		if err := inLoop(p, p.bootstrap); !errors.Is(err, ErrBelongsToCluster) {
			t.Errorf("member %d: a second bootstrap returns %v", i, err)
		}
	}
}

func TestStoppedLeaderHandsOver(t *testing.T) {
	processes := newCluster(t, 3)
	leader := leaderOf(t, processes...)
	term := inLoop(leader, func() uint64 { return leader.member.raft.Status().CurrentTerm })
	var others []*process
	for _, p := range processes {
		if p != leader {
			others = append(others, p)
		}
	}
	leader.stop()
	next := leaderOf(t, others...)
	if got := inLoop(next, func() uint64 { return next.member.raft.Status().CurrentTerm }); got != term+1 {
		t.Errorf("the next leader has term %d, want %d without another election", got, term+1)
	}

	leader.restart(t)
	want := next.applied()
	eventually(t, "the old leader to catch up", func() bool { return leader.applied() >= want })
}

// A message deposes the leader before the end of the turn that handles it.
func TestLossOfLeadershipIsLogged(t *testing.T) {
	var log bytes.Buffer // Only the loop may touch it.
	p, _ := newLeader(t, func(c *Config) { c.Log = slog.New(slog.NewTextHandler(&log, nil)) })
	me := p.identity.Member
	inLoop(p, func() bool {
		p.member.replica.Receive(p.now(), raft.Message{From: me + 1, To: me, Term: 99, Body: raft.StaleTerm{}})
		return true
	})
	if got := inLoop(p, log.String); !strings.Contains(got, "role=follower") {
		t.Errorf("the log does not mention it:\n%s", got)
	}
}

func TestDirectoryIsLocked(t *testing.T) {
	p := newProcess(t)
	if s, err := New(p.config); err == nil {
		t.Errorf("a second process opened the directory as %+v", s.identity)
	}
}

func TestTimingWithoutRoomForALostHeartbeatIsRefused(t *testing.T) {
	timing := raft.Timing{ElectionTimeout: time.Second, HeartbeatInterval: 600 * time.Millisecond}
	if _, err := New(Config{Dir: t.TempDir(), Timing: timing}); err == nil {
		t.Errorf("%+v was accepted", timing)
	}
}

func TestDurationsMustBePositive(t *testing.T) {
	c := newProcess(t).config
	c.Dir, c.Scheduler.LeaseDuration = t.TempDir(), -time.Second
	if _, err := New(c); err == nil {
		t.Error("a negative lease was accepted, which no member could restore")
	}
}

func TestMissingDirectoryIsNotANewMember(t *testing.T) {
	c := newProcess(t).config
	c.Dir = filepath.Join(t.TempDir(), "not mounted")
	if _, err := New(c); err == nil {
		t.Error("a missing directory was accepted")
	}
}

func TestSettingsOfTheClusterOutliveTheFlags(t *testing.T) {
	p, _ := newLeader(t)
	p.config.Scheduler.LeaseDuration = time.Hour
	p.restart(t)
	leaderOf(t, p)
	if got, want := inLoop(p, func() time.Duration { return p.member.scheduler.LeaseDuration() }), sched.DefaultSettings().LeaseDuration; got != want {
		t.Errorf("the lease lasts %v after a restart, want %v like on the other members", got, want)
	}
}

func TestOnlyALeaderBindsANewMember(t *testing.T) {
	p := newProcess(t)
	me := p.identity.Member
	step := func(m raft.Message) (cluster uint64) {
		return inLoop(p, func() uint64 {
			if err := p.step(77, "127.0.0.1:1", sched.Latest, m); err != nil {
				t.Error(err)
			}
			return p.identity.Cluster
		})
	}
	if got := step(raft.Message{From: 1, To: me, Term: 1, Body: raft.RequestVote{}}); got != 0 {
		t.Errorf("a candidate has bound the member to cluster %d", got)
	}
	if got := step(raft.Message{From: 1, To: me + 1, Term: 1, Body: raft.AppendEntries{}}); got != 0 {
		t.Errorf("a message to another member has bound this one to cluster %d", got)
	}
	if got := step(raft.Message{From: 1, To: me, Term: 1, Body: raft.AppendEntries{}}); got != 77 {
		t.Errorf("a leader has bound the member to cluster %d, want 77", got)
	}
}

func TestInterruptedBootstrapIsFinished(t *testing.T) {
	p := newProcess(t)
	if err := inLoop(p, func() error { return p.create(1, raft.Member{ID: p.identity.Member, Address: p.Address}) }); err != nil {
		t.Fatal(err)
	}
	p.restart(t)
	leaderOf(t, p)
	if p.identity.Cluster == 0 {
		t.Error("the member has no cluster ID")
	}
}

func TestMemberIgnoresOtherClusters(t *testing.T) {
	p, other := newCluster(t, 1)[0], newCluster(t, 1)[0]
	other.change(t, raft.Change{Kind: raft.AddLearner, ID: p.identity.Member, Address: p.config.Address})
	time.Sleep(200 * time.Millisecond)
	if got := inLoop(p, func() int { return len(p.member.raft.Configuration().Members) }); got != 1 || !p.leads() {
		t.Errorf("the member has a configuration of %d members", got)
	}
}
