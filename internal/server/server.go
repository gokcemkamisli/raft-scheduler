package server

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	raftv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/raft/v1"
	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/replica"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/service"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

const (
	waitingInputs  = 1024
	maxAppendBytes = 1 << 20
	chunkBytes     = 1 << 20
	segmentBytes   = 16 << 20
	compactBytes   = 64 << 20
	keepBytes      = 16 << 20
)

// ErrBelongsToCluster means that a member cannot begin a cluster of its own.
var ErrBelongsToCluster = errors.New("the member belongs to a cluster")

// Config describes one process. Only a new cluster uses Scheduler and Sessions: they are
// replicated state from then on.
type Config struct {
	Dir       string
	Address   string // where the other members reach this one
	TLS       string // directory for package certs, or "" for plain connections
	Timing    raft.Timing
	PollTime  time.Duration
	Scheduler sched.Settings
	Sessions  session.Settings
	Log       *slog.Logger
}

// Server is one process. A new one has only an identity, until it begins a cluster or hears
// from the leader of one.
type Server struct {
	Config
	credentials credentials.TransportCredentials
	identity    identity
	lock        *os.File
	started     time.Time
	inputs      chan func() error
	stopped     chan struct{}

	requests, requestBytes atomic.Int64 // that wait for an answer
	lastTurn               atomic.Int64 // when it ended, as a time.Duration since started

	// Only for the loop:
	member   *member // nil if it belongs to no cluster
	leading  bool    // after the last turn
	turns    int
	turnTime time.Duration
}

type member struct {
	*service.Service
	scheduler *sched.Scheduler
	raft      *raft.Raft
	replica   *replica.Replica
	transport *transport
	versions  map[raft.MemberID]int // the newest that each one has said it knows
	stop      context.CancelFunc
}

func (c Config) validate() error {
	if c.Timing.HeartbeatInterval < time.Millisecond || c.Timing.ElectionTimeout < 2*c.Timing.HeartbeatInterval {
		return fmt.Errorf("bad timing %+v: a follower must be able to miss a heartbeat", c.Timing)
	}
	if min(c.PollTime, c.Scheduler.LeaseDuration, c.Scheduler.Retention, c.Sessions.Timeout) <= 0 {
		return errors.New("poll time, lease, retention and session timeout must be positive")
	}
	return nil
}

// New opens the data directory and locks it against other processes. The directory must exist: a
// volume that is not mounted must not look like a new member.
func New(c Config) (*Server, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	credentials, err := certs.LoadMember(c.TLS, c.Address)
	if err != nil {
		return nil, err
	}
	s := &Server{Config: c, credentials: credentials, started: time.Now(), inputs: make(chan func() error, waitingInputs), stopped: make(chan struct{})}
	if err := os.Mkdir(string(s.state()), 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(c.Dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("another process uses %s: %w", c.Dir, err), lock.Close())
	}
	s.lock = lock
	if err := s.open(); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	return s, nil
}

func (s *Server) dir() store.Dir   { return store.Dir(s.Dir) }
func (s *Server) state() store.Dir { return store.Dir(filepath.Join(s.Dir, "state")) }

func (s *Server) now() time.Duration { return time.Since(s.started) }

func (s *Server) open() error {
	id, err := loadIdentity(s.dir())
	if err != nil {
		return err
	}
	s.identity = id
	s.Log.Info("data directory opened", "member", id.Member, "cluster", id.Cluster, "directory", s.Dir, "address", s.Address)
	err = s.start()
	if errors.Is(err, store.ErrNew) {
		return nil
	}
	return err
}

// start continues from the state on the disk.
func (s *Server) start() error {
	log, recovered, err := store.Open(s.state(), store.Options{SegmentBytes: segmentBytes, ChunkBytes: chunkBytes})
	if err != nil {
		return err
	}
	if s.identity.Cluster == 0 { // The process stopped in the middle of Bootstrap.
		if !recovered.Snapshot.Configuration.IsVoter(s.identity.Member) {
			return fmt.Errorf("%s holds the state of %v, not of member %d", s.Dir, recovered.Snapshot.Configuration.Members, s.identity.Member)
		}
		if err := s.bind(uint64(s.identity.Member)); err != nil {
			return err
		}
	}
	core := raft.New(raft.Options{
		ID: s.identity.Member, Timing: s.Timing, MaxAppendBytes: maxAppendBytes, ChunkBytes: chunkBytes,
		Rand: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}, raft.State{HardState: recovered.HardState, Snapshot: recovered.Snapshot, Entries: recovered.Entries}, s.now())
	scheduler := sched.New(s.Scheduler)
	sessions := session.New(s.Sessions, scheduler)
	sessions.Restore(recovered.Snapshot.State)
	ctx, stop := context.WithCancel(context.Background())
	m := &member{
		scheduler: scheduler, raft: core, transport: newTransport(ctx, s.identity.Cluster, s.Address, s.credentials, s.Log), stop: stop,
		versions: map[raft.MemberID]int{s.identity.Member: sched.Latest},
	}
	m.replica = replica.New(replica.Options{CompactBytes: compactBytes, KeepBytes: keepBytes}, core, log, m.transport, sessions)
	m.Service = service.New(m.replica, sessions, scheduler, s.PollTime)
	s.member = m
	s.Log.Info("member started", "member", s.identity.Member, "cluster", s.identity.Cluster,
		"term", recovered.HardState.CurrentTerm, "snapshot", recovered.Snapshot.LastIncludedIndex, "torn", recovered.Torn,
		"version", scheduler.Version(), "newest version", sched.Latest)
	return nil
}

func (s *Server) bind(cluster uint64) error {
	s.identity.Cluster = cluster
	return s.identity.save(s.dir())
}

// create stores the state in which a member begins. Only the first one of a cluster has a
// configuration.
func (s *Server) create(index uint64, members ...raft.Member) error {
	empty := session.New(s.Sessions, sched.New(s.Scheduler))
	return store.Create(s.state(), store.Options{SegmentBytes: segmentBytes, ChunkBytes: chunkBytes}, raft.Snapshot{
		LastIncludedIndex: index, Configuration: raft.Configuration{Members: members}, State: empty.Snapshot(),
	})
}

// bootstrap makes this member the only voter of a new cluster. The state comes before the
// cluster ID, so that start can finish what a crash has interrupted.
func (s *Server) bootstrap() error {
	if s.member != nil || s.identity.Cluster != 0 {
		return ErrBelongsToCluster
	}
	if err := s.create(1, raft.Member{ID: s.identity.Member, Address: s.Address}); err != nil {
		return err
	}
	return s.start()
}

// Run serves at the listener until the context ends or the disk fails.
func (s *Server) Run(ctx context.Context, l net.Listener) error {
	options := []grpc.ServerOption{
		grpc.Creds(s.credentials),
		// The poll of a worker that is cut off must end, or it would take tasks.
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: rpc.KeepaliveTime, Timeout: rpc.KeepaliveTimeout}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: rpc.KeepaliveTime / 2, PermitWithoutStream: true}),
	}
	if s.TLS == "" {
		s.Log.Warn("no TLS: whoever reaches this port can submit work and change the members")
	} else {
		options = append(options, grpc.UnaryInterceptor(authorizeCall), grpc.StreamInterceptor(authorizeStream))
	}
	g := grpc.NewServer(options...)
	raftv1.RegisterRaftServiceServer(g, receiver{receive: s.receive})
	schedulerv1.RegisterSchedulerServiceServer(g, schedulerAPI{Server: s})
	schedulerv1.RegisterOperatorServiceServer(g, operatorAPI{Server: s})
	ctx, cancel := context.WithCancelCause(ctx)
	go func() { cancel(g.Serve(l)) }()
	defer g.Stop()
	if err := s.loop(ctx); err != nil {
		return err
	}
	if err := context.Cause(ctx); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func (s *Server) loop(ctx context.Context) error {
	defer s.lock.Close() //nolint:errcheck // it holds no data
	defer close(s.stopped)
	defer func() {
		if s.member != nil {
			s.member.stop()
			s.member.transport.running.Wait()
		}
	}()
	ticker := time.NewTicker(s.Timing.HeartbeatInterval / 5)
	defer ticker.Stop()
	for {
		if err := s.turn(ctx.Done(), ticker.C); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return s.handOver(ticker.C)
		}
	}
}

// handOver shortens the time without a leader. Nothing depends on it.
func (s *Server) handOver(tick <-chan time.Time) error {
	if s.member == nil || !s.member.replica.Leading() || s.member.replica.TransferLeadership() != nil {
		return nil
	}
	for deadline := s.now() + s.Timing.ElectionTimeout; s.member.replica.Leading() && s.now() < deadline; {
		if err := s.turn(nil, tick); err != nil {
			return err
		}
	}
	s.Log.Info("leadership handed over", "succeeded", !s.member.replica.Leading())
	return nil
}

func (s *Server) turn(done <-chan struct{}, tick <-chan time.Time) error {
	defer func() { s.lastTurn.Store(int64(s.now())) }()
	select {
	case input := <-s.inputs:
		if err := input(); err != nil {
			return err
		}
	case <-tick:
	case <-done:
	}
	for range len(s.inputs) {
		if err := (<-s.inputs)(); err != nil {
			return err
		}
	}
	if s.member == nil {
		return nil
	}
	for _, m := range s.member.raft.Configuration().Members {
		s.member.transport.learn(m.ID, m.Address)
	}
	begun := s.now()
	if err := s.member.EndTurn(begun); err != nil {
		return err
	}
	s.turns++
	s.turnTime += s.now() - begun
	if st := s.member.raft.Status(); s.leading != (st.Role == raft.Leader) {
		s.leading = !s.leading
		s.Log.Info("role changed", "role", st.Role, "term", st.CurrentTerm, "commit", st.CommitIndex)
	}
	return nil
}

func (s *Server) receive(ctx context.Context, r *raftv1.SendRequest) error {
	m, err := decodeMessage(r)
	if err != nil {
		return err
	}
	select {
	case s.inputs <- func() error { return s.step(r.GetCluster(), r.GetFromAddress(), int(r.GetVersion()), m) }:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stopped:
		return context.Canceled
	}
}

func (s *Server) step(cluster uint64, address string, version int, m raft.Message) error {
	if m.To != s.identity.Member || cluster == 0 {
		return nil
	}
	if s.identity.Cluster == 0 && comesFromALeader(m) {
		if err := s.bind(cluster); err != nil {
			return err
		}
	}
	if s.identity.Cluster == 0 {
		return nil
	}
	if cluster != s.identity.Cluster {
		s.Log.Warn("message of another cluster", "from", m.From, "address", address, "cluster", cluster, "own cluster", s.identity.Cluster)
		return nil
	}
	if s.member == nil {
		if err := s.create(0); err != nil {
			return err
		}
		if err := s.start(); err != nil {
			return err
		}
	}
	s.member.transport.learn(m.From, address)
	s.member.versions[m.From] = version
	s.member.replica.Receive(s.now(), m)
	return nil
}

func comesFromALeader(m raft.Message) bool {
	switch m.Body.(type) {
	case raft.AppendEntries, raft.InstallSnapshot:
		return true
	case raft.PreVote, raft.PreVoteReply, raft.RequestVote, raft.RequestVoteReply, raft.AppendEntriesReply,
		raft.InstallSnapshotReply, raft.StaleTerm, raft.TimeoutNow:
	}
	return false
}
