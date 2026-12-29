// Package server runs a member as a process: it connects the replica to the network, the clock
// and the disk.
package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	raftv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/raft/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

const (
	queuedMessages = 256
	reconnectAfter = 100 * time.Millisecond
	// idleTimeout ends the attempts to reach a member that was removed. Heartbeats keep the others.
	idleTimeout = time.Minute
	// logAgainAfter keeps a dead member from filling the log.
	logAgainAfter = time.Minute
)

// transport sends messages to other members. It drops them if a member is slower than the load,
// which Raft tolerates.
type transport struct {
	cluster     uint64
	address     string // of this member
	credentials credentials.TransportCredentials
	log         *slog.Logger
	idle        time.Duration
	context     context.Context
	running     sync.WaitGroup
	dropped     atomic.Uint64

	mu        sync.Mutex
	addresses map[raft.MemberID]string
	peers     map[raft.MemberID]*peer
}

type peer struct {
	address string
	queue   chan raft.Message
	stop    context.CancelFunc
	wanted  time.Time // when Send was last called; guarded by the mutex of the transport
}

func newTransport(ctx context.Context, cluster uint64, address string, c credentials.TransportCredentials, log *slog.Logger) *transport {
	return &transport{
		cluster: cluster, address: address, credentials: c, log: log, idle: idleTimeout, context: ctx,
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
	p.wanted = time.Now()
	select {
	case p.queue <- m:
	default:
		t.dropped.Add(1)
	}
}

func (t *transport) serve(ctx context.Context, id raft.MemberID, p *peer) {
	defer t.forget(id, p)
	var logged time.Time
	for ctx.Err() == nil && !t.unwanted(p) {
		if err := t.stream(ctx, p); err != nil && ctx.Err() == nil && time.Since(logged) > logAgainAfter {
			t.log.Warn("no connection to a member", "member", id, "address", p.address, "error", err)
			logged = time.Now()
		}
		select {
		case <-ctx.Done():
		case <-time.After(reconnectAfter):
		}
	}
}

func (t *transport) unwanted(p *peer) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return time.Since(p.wanted) > t.idle
}

func (t *transport) forget(id raft.MemberID, p *peer) {
	p.stop()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.peers[id] == p {
		delete(t.peers, id)
	}
}

// stream sends what is queued over one connection, until that fails or the peer is idle.
func (t *transport) stream(ctx context.Context, p *peer) error {
	connection, err := rpc.Connect(p.address, t.credentials)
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
			r.Cluster, r.FromAddress, r.Version = t.cluster, t.address, sched.Latest
			if err := stream.Send(r); err != nil {
				return reason(stream)
			}
		case <-time.After(t.idle):
			return nil
		case <-stream.Context().Done():
			return reason(stream)
		}
	}
}

// reason is why a stream has ended. Send and the context do not know it.
func reason(stream grpc.ClientStreamingClient[raftv1.SendRequest, raftv1.SendResponse]) error {
	_, err := stream.CloseAndRecv()
	return err
}

// receiver is the other end of transport.
type receiver struct {
	raftv1.UnimplementedRaftServiceServer
	receive func(context.Context, *raftv1.SendRequest) error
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
		if err := r.receive(stream.Context(), request); err != nil {
			return err
		}
	}
}
