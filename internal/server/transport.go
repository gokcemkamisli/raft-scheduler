// Package server runs a member as a process: it connects the replica to the network, the clock
// and the disk.
package server

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	raftv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/raft/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

const (
	queuedMessages = 256
	reconnectAfter = 100 * time.Millisecond
	// connectTimeout decides how soon a member is reached again after a partition.
	connectTimeout = time.Second
	// idleTimeout ends the connection to a member that was removed. Heartbeats keep the others.
	idleTimeout = time.Minute
	// A partition can leave a connection that swallows everything. keepaliveTime is the
	// shortest that gRPC allows.
	keepaliveTime    = 10 * time.Second
	keepaliveTimeout = 2 * time.Second
)

// transport sends messages to other members. It drops them if a member is slower than the load,
// which Raft tolerates.
type transport struct {
	cluster uint64
	address string // of this member
	context context.Context
	running sync.WaitGroup
	dropped atomic.Uint64

	mu        sync.Mutex
	addresses map[raft.MemberID]string
	peers     map[raft.MemberID]*peer
}

type peer struct {
	address string
	queue   chan raft.Message
	stop    context.CancelFunc
}

func newTransport(ctx context.Context, cluster uint64, address string) *transport {
	return &transport{
		cluster: cluster, address: address, context: ctx,
		addresses: map[raft.MemberID]string{}, peers: map[raft.MemberID]*peer{},
	}
}

// learn takes the address from the configuration, or from a message of a member that this one
// has no configuration for yet.
func (t *transport) learn(id raft.MemberID, address string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.addresses[id] = address
}

// Send implements replica.Transport.
func (t *transport) Send(m raft.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	address, ok := t.addresses[m.To]
	if !ok {
		return
	}
	p := t.peers[m.To]
	if p != nil && p.address != address {
		p.stop()
		p = nil
	}
	if p == nil {
		ctx, stop := context.WithCancel(t.context)
		p = &peer{address: address, queue: make(chan raft.Message, queuedMessages), stop: stop}
		t.peers[m.To] = p
		t.running.Go(func() { t.serve(ctx, m.To, p) })
	}
	select {
	case p.queue <- m:
	default:
		t.dropped.Add(1)
	}
}

func (t *transport) serve(ctx context.Context, id raft.MemberID, p *peer) {
	defer t.forget(id, p)
	for ctx.Err() == nil {
		if err := t.stream(ctx, p); err == nil {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(reconnectAfter):
		}
	}
}

func (t *transport) forget(id raft.MemberID, p *peer) {
	p.stop()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.peers[id] == p {
		delete(t.peers, id)
	}
}

// stream sends what is queued over one connection. It returns nil once the peer is idle.
func (t *transport) stream(ctx context.Context, p *peer) error {
	connection, err := grpc.NewClient(p.address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.DefaultConfig, MinConnectTimeout: connectTimeout}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: keepaliveTime, Timeout: keepaliveTimeout}))
	if err != nil {
		return err
	}
	defer connection.Close() //nolint:errcheck // nothing is left to send
	stream, err := raftv1.NewRaftServiceClient(connection).Send(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case m := <-p.queue:
			r := encodeMessage(m)
			r.Cluster, r.FromAddress = t.cluster, t.address
			if err := stream.Send(r); err != nil {
				return err
			}
		case <-time.After(idleTimeout):
			return nil
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

// receiver is the other end of transport.
type receiver struct {
	raftv1.UnimplementedRaftServiceServer
	receive func(*raftv1.SendRequest) error
}

func (r receiver) Send(stream grpc.ClientStreamingServer[raftv1.SendRequest, raftv1.SendResponse]) error {
	for {
		request, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := r.receive(request); err != nil {
			return err
		}
	}
}
