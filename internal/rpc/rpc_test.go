package rpc

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
)

// member answers cancellations with the given codes, the last one again and again.
type member struct {
	schedulerv1.UnimplementedSchedulerServiceServer
	mu      sync.Mutex
	answers []codes.Code
	seqs    []uint64
}

func (m *member) OpenSession(context.Context, *schedulerv1.OpenSessionRequest) (*schedulerv1.OpenSessionResponse, error) {
	return &schedulerv1.OpenSessionResponse{Session: 7}, nil
}

func (m *member) CancelWorkflow(_ context.Context, r *schedulerv1.CancelWorkflowRequest) (*schedulerv1.CancelWorkflowResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seqs = append(m.seqs, r.GetSeq())
	code := m.answers[0]
	if len(m.answers) > 1 {
		m.answers = m.answers[1:]
	}
	return &schedulerv1.CancelWorkflowResponse{}, status.Error(code, "scripted")
}

func start(t *testing.T, answers ...codes.Code) (*member, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &member{answers: answers}
	g := grpc.NewServer()
	schedulerv1.RegisterSchedulerServiceServer(g, m)
	go g.Serve(l) //nolint:errcheck // it ends when the test stops it
	t.Cleanup(g.Stop)
	return m, l.Addr().String()
}

func open(t *testing.T, addresses ...string) *Session {
	t.Helper()
	c, err := Dial(addresses, insecure.NewCredentials())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() }) //nolint:errcheck // nothing is left to send
	s, err := OpenSession(t.Context(), c, schedulerv1.Owner_OWNER_CLIENT)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func cancelWorkflow(ctx context.Context, s *Session) error {
	_, err := Do(ctx, s, RequestTime, func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (*schedulerv1.CancelWorkflowResponse, error) {
		return m.CancelWorkflow(ctx, &schedulerv1.CancelWorkflowRequest{Session: id, Seq: seq})
	})
	return err
}

func TestCommandKeepsItsNumberUntilItIsAnswered(t *testing.T) {
	first, a := start(t, codes.Unavailable, codes.Internal, codes.Unavailable)
	second, b := start(t, codes.DeadlineExceeded, codes.OK)
	s := open(t, a, b)
	for range 2 {
		if err := cancelWorkflow(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	if want := []uint64{1, 1}; !slices.Equal(first.seqs, want) {
		t.Errorf("the first member got the numbers %v, want %v", first.seqs, want)
	}
	if want := []uint64{1, 1, 2}; !slices.Equal(second.seqs, want) {
		t.Errorf("the second member got the numbers %v, want %v without a detour", second.seqs, want)
	}
}

func TestCallLeavesAMemberThatDoesNotAnswer(t *testing.T) {
	c, err := Dial([]string{"127.0.0.1:1", "127.0.0.1:2"}, insecure.NewCredentials())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck // it was never used
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	calls := 0
	_, err = Call(ctx, c, 50*time.Millisecond, func(ctx context.Context, _ *grpc.ClientConn) (int, error) {
		if calls++; calls == 1 {
			<-ctx.Done()
			return 0, status.FromContextError(ctx.Err()).Err()
		}
		return calls, nil
	})
	if err != nil || calls != 2 {
		t.Errorf("%d calls, %v", calls, err)
	}
}

func TestWaitingCommandRespectsItsDeadline(t *testing.T) {
	first, a := start(t, codes.Unavailable)
	s := open(t, a)
	busy, cancelBusy := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		cancelWorkflow(busy, s) //nolint:errcheck // it is given up
	}()
	for { // until the first command runs
		first.mu.Lock()
		n := len(first.seqs)
		first.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := cancelWorkflow(ctx, s); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("a command that was never sent: %v", err)
	}
	cancelBusy()
	<-ended
}

func TestNamesAreLeftToTheOperatingSystem(t *testing.T) {
	c, err := Connect("schedd-0.schedd:7000", insecure.NewCredentials())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close() //nolint:errcheck // it was never used
	if c.Target() != "passthrough:///schedd-0.schedd:7000" {
		t.Errorf("target %q would make gRPC look for a TXT record", c.Target())
	}
}

func TestCallPassesOverADeadMember(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	_, a := start(t, codes.OK)
	if err := cancelWorkflow(t.Context(), open(t, dead, a)); err != nil {
		t.Error(err)
	}
}

func TestErrorsSayWhatIsKnown(t *testing.T) {
	soon, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	over, cancelNow := context.WithCancel(t.Context())
	cancelNow()
	for _, test := range []struct {
		name           string
		ctx            context.Context
		answers        []codes.Code
		ended, unknown bool
		code           codes.Code
	}{
		{"refused", t.Context(), []codes.Code{codes.NotFound}, false, false, codes.NotFound},
		{"session ended at once", t.Context(), []codes.Code{codes.Aborted}, true, false, codes.Unknown},
		{"session ended after a lost answer", t.Context(), []codes.Code{codes.Unavailable, codes.Aborted}, true, true, codes.Unknown},
		{"no answer in time", soon, []codes.Code{codes.Unavailable}, false, true, codes.Unavailable},
		{"never sent", over, []codes.Code{codes.OK}, false, false, codes.Unknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, a := start(t, test.answers...)
			err := cancelWorkflow(test.ctx, open(t, a))
			if err == nil || errors.Is(err, ErrSessionEnded) != test.ended || errors.Is(err, ErrOutcomeUnknown) != test.unknown {
				t.Errorf("got %v, want session ended %v, outcome unknown %v", err, test.ended, test.unknown)
			}
			if !test.unknown && status.Code(err) != test.code {
				t.Errorf("got code %v, want %v", status.Code(err), test.code)
			}
		})
	}
}
