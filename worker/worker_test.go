package worker

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
)

const lease = 300 * time.Millisecond

// cluster has one task. It answers renewals as the test says.
type cluster struct {
	schedulerv1.UnimplementedSchedulerServiceServer
	address     string
	others      []string   // addresses of more members
	claimed     codes.Code // answers every claim after the first
	completed   codes.Code
	renew       func(*schedulerv1.RenewLeaseRequest) codes.Code
	sessions    atomic.Uint64
	leased      atomic.Bool
	claims      chan *schedulerv1.ClaimTaskRequest
	renewals    chan *schedulerv1.RenewLeaseRequest
	completions chan *schedulerv1.CompleteTaskRequest
	closed      chan uint64
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &cluster{
		address: l.Addr().String(), claimed: codes.Unavailable,
		renew:    func(*schedulerv1.RenewLeaseRequest) codes.Code { return codes.OK },
		claims:   make(chan *schedulerv1.ClaimTaskRequest, 1000),
		renewals: make(chan *schedulerv1.RenewLeaseRequest, 1000), completions: make(chan *schedulerv1.CompleteTaskRequest, 100),
		closed: make(chan uint64, 100),
	}
	g := grpc.NewServer()
	schedulerv1.RegisterSchedulerServiceServer(g, c)
	go g.Serve(l) //nolint:errcheck // it ends when the test stops it
	t.Cleanup(g.Stop)
	return c
}

func (c *cluster) OpenSession(context.Context, *schedulerv1.OpenSessionRequest) (*schedulerv1.OpenSessionResponse, error) {
	return &schedulerv1.OpenSessionResponse{Session: c.sessions.Add(1)}, nil
}

func (c *cluster) CloseSession(_ context.Context, r *schedulerv1.CloseSessionRequest) (*schedulerv1.CloseSessionResponse, error) {
	c.closed <- r.GetSession()
	return &schedulerv1.CloseSessionResponse{}, nil
}

func (c *cluster) ClaimTask(_ context.Context, r *schedulerv1.ClaimTaskRequest) (*schedulerv1.ClaimTaskResponse, error) {
	c.claims <- r
	if c.leased.Swap(true) {
		return nil, status.Error(c.claimed, "scripted")
	}
	return &schedulerv1.ClaimTaskResponse{
		Workflow: 5, Task: 1, Token: 9, Type: "a", Payload: []byte("payload"), Inputs: [][]byte{[]byte("input")},
		MaxResultBytes: 10, LeaseDuration: durationpb.New(lease),
	}, nil
}

func (c *cluster) RenewLease(_ context.Context, r *schedulerv1.RenewLeaseRequest) (*schedulerv1.RenewLeaseResponse, error) {
	c.renewals <- r
	return &schedulerv1.RenewLeaseResponse{}, status.Error(c.renew(r), "scripted")
}

func (c *cluster) CompleteTask(_ context.Context, r *schedulerv1.CompleteTaskRequest) (*schedulerv1.CompleteTaskResponse, error) {
	c.completions <- r
	return &schedulerv1.CompleteTaskResponse{}, status.Error(c.completed, "scripted")
}

// work runs one slot. The returned function stops it and returns what Run returns.
func work(t *testing.T, c *cluster, h Handler) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- Run(ctx, Config{Addresses: append([]string{c.address}, c.others...), Handlers: map[string]Handler{"b": nil, "a": h}, Slots: 1})
	}()
	stop = func() error { cancel(); return receive(t, result) }
	t.Cleanup(cancel)
	return stop
}

func receive[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("nothing arrives")
		panic("unreachable")
	}
}

func TestResultIsReported(t *testing.T) {
	for _, test := range []struct {
		name    string
		result  string
		err     error
		success bool
		want    string
	}{
		{"success", "result", nil, true, "result"},
		{"failure", "ignored", errors.New("longer than a result"), false, "longer than a result"},
		{"huge failure", "", errors.New(strings.Repeat("x", 1000)), false, strings.Repeat("x", 256)},
		{"result far over the limit", strings.Repeat("x", 1000), nil, true, strings.Repeat("x", 11)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newCluster(t)
			tasks := make(chan Task, 1)
			stop := work(t, c, func(_ context.Context, task Task) ([]byte, error) {
				tasks <- task
				return []byte(test.result), test.err
			})
			task := receive(t, tasks)
			want := Task{Workflow: 5, Position: 1, Token: 9, Type: "a", Payload: []byte("payload"), Inputs: [][]byte{[]byte("input")}, MaxResultBytes: 10}
			if diff := cmp.Diff(want, task); diff != "" {
				t.Errorf("the handler got (-want +got):\n%s", diff)
			}
			r := receive(t, c.completions)
			if r.GetToken() != 9 || r.GetSuccess() != test.success || string(r.GetResult()) != test.want {
				t.Errorf("the cluster got %v, want success %v with %q", r, test.success, test.want)
			}
			if claim := receive(t, c.claims); !slices.Equal(claim.GetTypes(), []string{"a", "b"}) {
				t.Errorf("claimed the types %v", claim.GetTypes())
			}
			if err := stop(); err != nil {
				t.Errorf("Run: %v", err)
			}
			if id := receive(t, c.closed); id != 1 {
				t.Errorf("session %d was closed", id)
			}
		})
	}
}

func TestLeaseIsRenewedWhileTheHandlerRuns(t *testing.T) {
	c := newCluster(t)
	work(t, c, func(ctx context.Context, _ Task) ([]byte, error) {
		select {
		case <-ctx.Done():
		case <-time.After(2 * lease):
		}
		return nil, ctx.Err()
	})
	if r := receive(t, c.completions); !r.GetSuccess() {
		t.Errorf("the handler ended with %q", r.GetResult())
	}
	if n := len(c.renewals); n < 3 {
		t.Errorf("%d renewals in twice the time of a lease", n)
	}
}

func TestHandlerIsCancelledWithItsLease(t *testing.T) {
	for _, test := range []struct {
		name          string
		code          codes.Code
		after, before time.Duration
	}{
		{"refused renewal", codes.FailedPrecondition, 0, lease * 9 / 10},
		{"no answer", codes.Unavailable, lease * 9 / 10, 5 * lease},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newCluster(t)
			c.renew = func(*schedulerv1.RenewLeaseRequest) codes.Code { return test.code }
			cancelled := make(chan time.Duration, 1)
			work(t, c, func(ctx context.Context, _ Task) ([]byte, error) {
				begun := time.Now()
				<-ctx.Done()
				cancelled <- time.Since(begun)
				return nil, ctx.Err()
			})
			if d := receive(t, cancelled); d < test.after || d > test.before {
				t.Errorf("cancelled after %v, want %v to %v", d, test.after, test.before)
			}
		})
	}
}

func TestHandlerSurvivesTheEndOfItsSession(t *testing.T) {
	c := newCluster(t)
	c.renew = func(r *schedulerv1.RenewLeaseRequest) codes.Code {
		if r.GetSession() == 1 {
			return codes.Aborted
		}
		return codes.OK
	}
	work(t, c, func(ctx context.Context, _ Task) ([]byte, error) {
		select {
		case <-ctx.Done():
		case <-time.After(2 * lease):
		}
		return nil, ctx.Err()
	})
	if r := receive(t, c.completions); !r.GetSuccess() || r.GetSession() != 2 {
		t.Errorf("completion %v, want a success in session 2", r)
	}
}

func TestLeaseOutlivesALeaderThatFallsSilent(t *testing.T) {
	c, next := newCluster(t), newCluster(t)
	c.others = []string{next.address}
	next.leased.Store(true)
	c.renew = func(*schedulerv1.RenewLeaseRequest) codes.Code { time.Sleep(2 * lease); return codes.OK }
	work(t, c, func(ctx context.Context, _ Task) ([]byte, error) {
		select {
		case <-ctx.Done():
		case <-time.After(2 * lease):
		}
		return nil, ctx.Err()
	})
	if r := receive(t, next.completions); !r.GetSuccess() {
		t.Errorf("the handler ended with %q", r.GetResult())
	}
}

func TestLateRenewalIsFollowedByTheNextAtOnce(t *testing.T) {
	c := newCluster(t)
	begun := time.Now()
	times := make(chan time.Time, 100)
	c.renew = func(*schedulerv1.RenewLeaseRequest) codes.Code {
		if time.Since(begun) < lease*3/4 {
			return codes.Unavailable
		}
		times <- time.Now()
		return codes.OK
	}
	work(t, c, func(ctx context.Context, _ Task) ([]byte, error) {
		select {
		case <-ctx.Done():
		case <-time.After(2 * lease):
		}
		return nil, ctx.Err()
	})
	if first, second := receive(t, times), receive(t, times); second.Sub(first) >= lease/3 {
		t.Errorf("the next renewal came %v after a late one", second.Sub(first))
	}
}

func TestStoppedWorkerFinishesItsTask(t *testing.T) {
	c := newCluster(t)
	begun := make(chan struct{})
	stop := work(t, c, func(ctx context.Context, _ Task) ([]byte, error) {
		close(begun)
		select {
		case <-ctx.Done():
		case <-time.After(2 * lease):
		}
		return nil, ctx.Err()
	})
	receive(t, begun)
	if err := stop(); err != nil {
		t.Errorf("Run: %v", err)
	}
	if r := receive(t, c.completions); !r.GetSuccess() {
		t.Errorf("the handler ended with %q", r.GetResult())
	}
}

func TestStoppedWorkerDoesNotWaitForALostCluster(t *testing.T) {
	c := newCluster(t)
	c.completed = codes.Unavailable
	stop := work(t, c, func(context.Context, Task) ([]byte, error) { return nil, nil })
	receive(t, c.completions)
	begun := time.Now()
	if err := stop(); err != nil {
		t.Errorf("Run: %v", err)
	}
	if d := time.Since(begun); d < lease {
		t.Errorf("gave up after %v, while the lease could still be valid", d)
	}
}

func TestClaimIsRepeatedUnderItsNumber(t *testing.T) {
	c := newCluster(t)
	work(t, c, func(context.Context, Task) ([]byte, error) { return nil, nil })
	receive(t, c.completions)
	want := receive(t, c.claims).GetSeq() + 2 // after the completion
	for range 3 {
		if r := receive(t, c.claims); r.GetSeq() != want {
			t.Errorf("claim with number %d, want %d", r.GetSeq(), want)
		}
	}
}

func TestTypeThatCannotBeSentIsRefused(t *testing.T) {
	err := Run(t.Context(), Config{Addresses: []string{"localhost:1"}, Slots: 1, Handlers: map[string]Handler{"caf\xe9": nil}})
	if err == nil {
		t.Error("Run returned no error")
	}
}

func TestRefusedWorkerReturnsAnError(t *testing.T) {
	c := newCluster(t)
	c.claimed = codes.InvalidArgument
	result := make(chan error, 1)
	go func() {
		result <- Run(t.Context(), Config{
			Addresses: []string{c.address}, Slots: 2,
			Handlers: map[string]Handler{"a": func(context.Context, Task) ([]byte, error) { return nil, nil }},
		})
	}()
	if err := receive(t, result); status.Code(err) != codes.InvalidArgument {
		t.Errorf("Run: %v", err)
	}
}
