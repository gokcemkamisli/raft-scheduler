package server

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	raftv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/raft/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

func TestMessagesSurviveTheWire(t *testing.T) {
	bodies := []raft.Body{
		raft.PreVote{LastLogIndex: 1, LastLogTerm: 2},
		raft.PreVoteReply{VoteGranted: true},
		raft.RequestVote{LastLogIndex: 1, LastLogTerm: 2, LeadershipTransfer: true},
		raft.RequestVoteReply{VoteGranted: true},
		raft.AppendEntries{PrevLogIndex: 1, PrevLogTerm: 2, LeaderCommit: 3, Round: 4, Entries: []raft.Entry{{Index: 5, Term: 6, Kind: raft.EntryConfiguration, Data: []byte("data")}}},
		raft.AppendEntriesReply{Success: true, MatchIndex: 1, PrevLogIndex: 2, ConflictTerm: 3, ConflictIndex: 4, Round: 5},
		raft.InstallSnapshot{
			LastIncludedIndex: 1, LastIncludedTerm: 2, Offset: 3, Data: []byte("data"), Done: true, Round: 4,
			Configuration: raft.Configuration{Members: []raft.Member{{ID: 7, Address: "host:1", Learner: true}}},
		},
		raft.InstallSnapshotReply{LastIncludedIndex: 1, Offset: 2, NextOffset: 3, Round: 4},
		raft.StaleTerm{},
		raft.TimeoutNow{},
	}
	for _, b := range bodies {
		// A field that somebody adds must not be forgotten here, nor on the wire.
		for i := range reflect.TypeOf(b).NumField() {
			if reflect.ValueOf(b).Field(i).IsZero() {
				t.Errorf("%T: the test leaves %s empty", b, reflect.TypeOf(b).Field(i).Name)
			}
		}
		want := raft.Message{From: 1, To: 2, Term: 3, Body: b}
		data, err := proto.Marshal(encodeMessage(want))
		if err != nil {
			t.Fatal(err)
		}
		request := &raftv1.SendRequest{}
		if err := proto.Unmarshal(data, request); err != nil {
			t.Fatal(err)
		}
		got, err := decodeMessage(request)
		if diff := cmp.Diff(want, got); diff != "" || err != nil {
			t.Errorf("%T: error %v (-sent +received):\n%s", b, err, diff)
		}
	}
	if _, err := decodeMessage(&raftv1.SendRequest{}); err == nil {
		t.Error("a message without a body was accepted")
	}
}

// listen receives messages at an address until the test ends or stop is called.
func listen(t *testing.T, address string) (at string, received chan *raftv1.SendRequest, stop func()) {
	t.Helper()
	l, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	received = make(chan *raftv1.SendRequest, 1000)
	s := grpc.NewServer()
	raftv1.RegisterRaftServiceServer(s, receiver{receive: func(_ context.Context, r *raftv1.SendRequest) error { received <- r; return nil }})
	go s.Serve(l) //nolint:errcheck // it ends when the test stops it
	t.Cleanup(s.Stop)
	return l.Addr().String(), received, s.Stop
}

func startTransport(t *testing.T) *transport {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	tr := newTransport(ctx, 77, "sender:1", insecure.NewCredentials(), slog.New(slog.DiscardHandler))
	t.Cleanup(func() { cancel(); tr.running.Wait() })
	return tr
}

// sendUntilReceived repeats a message, as Raft does.
func sendUntilReceived(t *testing.T, tr *transport, m raft.Message, received chan *raftv1.SendRequest) *raftv1.SendRequest {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		tr.Send(m)
		select {
		case r := <-received:
			return r
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatal("no message arrives")
		}
	}
}

func TestTransportReconnects(t *testing.T) {
	at, received, stop := listen(t, "127.0.0.1:0")
	tr := startTransport(t)
	m := raft.Message{From: 1, To: 2, Term: 3, Body: raft.TimeoutNow{}}
	tr.Send(m) // It has no address yet.
	tr.learn(2, at)
	r := sendUntilReceived(t, tr, m, received)
	if r.GetCluster() != 77 || r.GetFromAddress() != "sender:1" || r.GetTerm() != 3 {
		t.Errorf("received %v", r)
	}

	stop()
	_, received, _ = listen(t, at)
	sendUntilReceived(t, tr, m, received)

	other, received, _ := listen(t, "127.0.0.1:0")
	tr.learn(2, other)
	sendUntilReceived(t, tr, m, received)
}

func TestTransportGivesUpAnIdleMember(t *testing.T) {
	alive, received, _ := listen(t, "127.0.0.1:0")
	dead, _, stop := listen(t, "127.0.0.1:0")
	stop()
	tr := startTransport(t)
	tr.idle = 200 * time.Millisecond
	var log bytes.Buffer
	tr.log = slog.New(slog.NewTextHandler(&log, nil))
	tr.learn(2, alive)
	tr.learn(3, dead)
	tr.Send(raft.Message{To: 3, Body: raft.TimeoutNow{}})
	sendUntilReceived(t, tr, raft.Message{To: 2, Body: raft.TimeoutNow{}}, received)
	eventually(t, "both to be given up", func() bool {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		return len(tr.peers) == 0
	})
	if n := strings.Count(log.String(), "no connection"); n != 1 || !strings.Contains(log.String(), dead) {
		t.Errorf("the log should name the dead member once:\n%s", &log)
	}
	sendUntilReceived(t, tr, raft.Message{To: 2, Body: raft.TimeoutNow{}}, received)
}

func TestSendNeverWaits(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0") // It accepts connections, but nobody answers.
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close() //nolint:errcheck // nothing was written
	tr := startTransport(t)
	tr.learn(2, l.Addr().String())
	done := make(chan struct{})
	go func() {
		for range 10 * queuedMessages {
			tr.Send(raft.Message{To: 2, Body: raft.TimeoutNow{}})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Send waits for a member that does not answer")
	}
}
