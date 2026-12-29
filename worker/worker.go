// Package worker runs the tasks of a cluster.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
)

// messageBytes of an error are always kept. The cluster has the same constant.
const messageBytes = 256

// Handler runs one attempt of a task. The context ends once the lease seems lost. That only saves
// work: another worker may already run the same task. Pass the token to every resource that the
// handler writes to, and let the resource refuse a token lower than one it has seen.
type Handler func(ctx context.Context, t Task) (result []byte, err error)

type Task struct {
	Workflow       uint64
	Position       int
	Token          uint64 // higher than the token of every earlier attempt
	Type           string
	Payload        []byte
	Inputs         [][]byte // results of the dependencies, in their order
	MaxResultBytes int      // A longer result fails the task for good.
}

type Config struct {
	Addresses []string           // of some members
	TLS       string             // directory with ca.crt, tls.crt and tls.key, or "" if the members run without TLS
	Handlers  map[string]Handler // by task type
	Slots     int                // tasks at the same time
	Log       *slog.Logger       // of lost leases, or nil
}

// Run works until the context ends, then finishes the tasks that have begun. It returns an error if
// the cluster refuses to give it tasks.
func Run(ctx context.Context, c Config) error {
	if len(c.Handlers) == 0 || c.Slots < 1 {
		return errors.New("a worker needs handlers and slots")
	}
	for name := range c.Handlers {
		if !utf8.ValidString(name) {
			return fmt.Errorf("the task type %q is not UTF-8", name)
		}
	}
	if c.Log == nil {
		c.Log = slog.New(slog.DiscardHandler)
	}
	credentials, err := certs.Load(c.TLS)
	if err != nil {
		return err
	}
	cluster, err := rpc.Dial(c.Addresses, credentials)
	if err != nil {
		return err
	}
	defer cluster.Close() //nolint:errcheck // every answer has arrived
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var slots sync.WaitGroup
	for range c.Slots {
		slots.Go(func() {
			s := &slot{cluster: cluster, handlers: c.Handlers, log: c.Log}
			if err := s.run(ctx); ctx.Err() == nil {
				cancel(fmt.Errorf("claiming a task: %w", err))
			}
			s.close()
		})
	}
	slots.Wait()
	if err := context.Cause(ctx); !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

// slot does one thing at a time: claim, renew while the handler runs, complete.
type slot struct {
	cluster  *rpc.Cluster
	handlers map[string]Handler
	log      *slog.Logger
	session  *rpc.Session // nil before the first command and after the session has ended
}

func (s *slot) run(ctx context.Context) error {
	var types []string
	for t := range s.handlers {
		types = append(types, t)
	}
	slices.Sort(types)
	for {
		lease, err := do(ctx, s, rpc.ClaimTime, func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (*schedulerv1.ClaimTaskResponse, error) {
			return m.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: id, Seq: seq, Types: types})
		})
		if err != nil {
			return err
		}
		if handler, ok := s.handlers[lease.GetType()]; ok { // Else the workflow has been removed.
			s.execute(ctx, handler, lease)
		}
	}
}

func (s *slot) execute(ctx context.Context, handler Handler, l *schedulerv1.ClaimTaskResponse) {
	duration, background := l.GetLeaseDuration().AsDuration(), context.WithoutCancel(ctx)
	leased, lose := context.WithCancel(background)
	running, finish := context.WithCancel(background)
	var result []byte
	var err error
	go func() {
		defer finish()
		result, err = handler(leased, Task{
			Workflow: l.GetWorkflow(), Position: int(l.GetTask()), Token: l.GetToken(), Type: l.GetType(),
			Payload: l.GetPayload(), Inputs: l.GetInputs(), MaxResultBytes: int(l.GetMaxResultBytes()),
		})
	}()
	log := s.log.With("workflow", l.GetWorkflow(), "task", l.GetTask(), "token", l.GetToken())
	if lost := s.renew(running, l.GetToken(), duration); lost != nil {
		log.Warn("lease seems lost", "error", lost)
	}
	lose()
	<-running.Done()

	// One byte too many is enough for the cluster to refuse the result, which could be huge.
	limit := int(l.GetMaxResultBytes()) + 1
	if err != nil {
		result, limit = []byte(err.Error()), max(limit, messageBytes)
	}
	result = result[:min(len(result), limit)]
	// A worker that is stopped still reports, but not for longer than the lease can last.
	patient, cancel := context.WithCancel(background)
	defer cancel()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(duration, cancel) })()
	_, refused := do(patient, s, rpc.RequestTime, func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (*schedulerv1.CompleteTaskResponse, error) {
		return m.CompleteTask(ctx, &schedulerv1.CompleteTaskRequest{Session: id, Seq: seq, Token: l.GetToken(), Success: err == nil, Result: result})
	})
	if refused != nil { // Another attempt decides about the task.
		log.Warn("result not accepted", "error", refused)
	}
}

// renew returns nil when the handler has returned, or an error when the lease seems lost.
func (s *slot) renew(running context.Context, token uint64, duration time.Duration) error {
	// A leader that does not answer must leave time to ask the others.
	limit := min(rpc.RequestTime, duration/6)
	for renewed := time.Now(); ; {
		select {
		case <-running.Done():
			return nil
		case <-time.After(time.Until(renewed.Add(duration / 3))):
		}
		sent := time.Now()
		ctx, cancel := context.WithDeadline(running, renewed.Add(duration))
		_, err := do(ctx, s, limit, func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (*schedulerv1.RenewLeaseResponse, error) {
			return m.RenewLease(ctx, &schedulerv1.RenewLeaseRequest{Session: id, Seq: seq, Token: token})
		})
		cancel()
		if running.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		renewed = sent
	}
}

func (s *slot) close() {
	if s.session == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s.session.Close(ctx) //nolint:errcheck // Otherwise it expires.
}

// do continues in a new session when the old one has ended. Unlike a client, a worker may repeat
// its commands there: the token keeps them from working twice, and a lease from a claim whose
// answer was lost expires.
func do[T any](ctx context.Context, s *slot, limit time.Duration, command func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (T, error)) (T, error) {
	for {
		if s.session == nil {
			session, err := rpc.OpenSession(ctx, s.cluster, schedulerv1.Owner_OWNER_WORKER)
			if err != nil {
				var none T
				return none, err
			}
			s.session = session
		}
		value, err := rpc.Do(ctx, s.session, limit, command)
		if !errors.Is(err, rpc.ErrSessionEnded) {
			return value, err
		}
		s.session = nil
	}
}
