// Package rpc is what the client and worker libraries share: it finds the leader and repeats
// requests until somebody answers them.
package rpc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
)

const (
	// RequestTime is how long one member may take to answer.
	RequestTime = 5 * time.Second
	// ClaimTime is longer than a member lets a claim wait.
	ClaimTime = time.Minute

	// KeepaliveTime is the shortest that gRPC allows. A partition can leave a connection that
	// swallows everything.
	KeepaliveTime    = 10 * time.Second
	KeepaliveTimeout = 2 * time.Second

	pause  = 50 * time.Millisecond
	scheme = "passthrough:///"
)

var (
	// ErrOutcomeUnknown means that the command was executed once or never.
	ErrOutcomeUnknown = errors.New("outcome unknown")
	ErrSessionEnded   = errors.New("the session has ended")
)

type Cluster struct {
	members []*grpc.ClientConn
	leader  atomic.Int64 // position of the member that answered last
}

func Dial(addresses []string, c credentials.TransportCredentials) (*Cluster, error) {
	if len(addresses) == 0 {
		return nil, errors.New("no address of a member")
	}
	cluster := &Cluster{}
	for _, a := range addresses {
		connection, err := Connect(a, c)
		if err != nil {
			return nil, errors.Join(err, cluster.Close())
		}
		cluster.members = append(cluster.members, connection)
	}
	return cluster, nil
}

// Connect is the only way in which processes of this project connect. The scheme leaves name lookups
// to the operating system: gRPC asks for more records, which takes 10 s in Kubernetes, and it may
// keep the address of a pod that has moved for 30 s.
func Connect(address string, c credentials.TransportCredentials) (*grpc.ClientConn, error) {
	return grpc.NewClient(scheme+address,
		grpc.WithTransportCredentials(c),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(math.MaxInt32)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: pause, Multiplier: 2, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second, // An attempt that began during a partition must not outlive it for long.
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: KeepaliveTime, Timeout: KeepaliveTimeout}))
}

func (c *Cluster) Close() error {
	var err error
	for _, m := range c.members {
		err = errors.Join(err, m.Close())
	}
	return err
}

// answers are explained in docs/design.md, section 9.
var answers = []codes.Code{codes.OK, codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition, codes.ResourceExhausted, codes.Aborted, codes.PermissionDenied}

func answered(err error) bool { return slices.Contains(answers, status.Code(err)) }

// Call repeats a request until a member answers it or the context ends.
func Call[T any](ctx context.Context, c *Cluster, limit time.Duration, request func(context.Context, *grpc.ClientConn) (T, error)) (T, error) {
	var value T
	err := ctx.Err()
	first := c.leader.Load()
	for n := int64(0); ctx.Err() == nil; n++ {
		member := (first + n) % int64(len(c.members))
		attempt, cancel := context.WithTimeout(ctx, limit)
		value, err = request(attempt, c.members[member])
		cancel()
		if answered(err) {
			c.leader.Store(member)
			return value, err
		}
		err = fmt.Errorf("%s: %w", strings.TrimPrefix(c.members[member].Target(), scheme), err)
		if (n+1)%int64(len(c.members)) == 0 { // Nobody leads. An election takes a moment.
			select {
			case <-ctx.Done():
			case <-time.After(pause/2 + rand.N(pause)):
			}
		}
	}
	return value, errors.Join(ctx.Err(), err)
}

// Session numbers commands, so that the cluster executes each at most once however often it is
// sent. It runs one at a time.
type Session struct {
	cluster *Cluster
	id      uint64

	running chan struct{} // holds a value while a command runs
	seq     uint64
}

func OpenSession(ctx context.Context, c *Cluster, owner schedulerv1.Owner) (*Session, error) {
	r, err := Call(ctx, c, RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.OpenSessionResponse, error) {
		return schedulerv1.NewSchedulerServiceClient(m).OpenSession(ctx, &schedulerv1.OpenSessionRequest{Owner: owner})
	})
	if err != nil {
		return nil, err
	}
	return &Session{cluster: c, id: r.GetSession(), running: make(chan struct{}, 1)}, nil
}

func (s *Session) Close(ctx context.Context) error {
	_, err := Call(ctx, s.cluster, RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.CloseSessionResponse, error) {
		return schedulerv1.NewSchedulerServiceClient(m).CloseSession(ctx, &schedulerv1.CloseSessionRequest{Session: s.id})
	})
	return err
}

// Do runs one command, which must use the given session and seq. ErrOutcomeUnknown can come
// together with ErrSessionEnded.
func Do[T any](ctx context.Context, s *Session, limit time.Duration, command func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (T, error)) (T, error) {
	select {
	case s.running <- struct{}{}:
		defer func() { <-s.running }()
	case <-ctx.Done():
		var none T
		return none, ctx.Err()
	}
	s.seq++
	attempts := 0
	value, err := Call(ctx, s.cluster, limit, func(ctx context.Context, m *grpc.ClientConn) (T, error) {
		attempts++
		return command(ctx, schedulerv1.NewSchedulerServiceClient(m), s.id, s.seq)
	})
	switch {
	case attempts == 0:
		return value, err
	case !answered(err):
		return value, errors.Join(ErrOutcomeUnknown, err)
	case status.Code(err) == codes.Aborted && attempts > 1:
		return value, errors.Join(ErrSessionEnded, ErrOutcomeUnknown)
	case status.Code(err) == codes.Aborted:
		return value, ErrSessionEnded
	}
	return value, err
}
