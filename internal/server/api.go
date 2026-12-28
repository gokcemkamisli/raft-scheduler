package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/service"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

const (
	// maxRequests leaves room for one request of every session.
	maxRequests     = 12_000
	maxRequestBytes = 64 << 20
)

var (
	errOverloaded = errors.New("too many requests wait")
	errStopped    = errors.New("the member has stopped")
	errStuck      = errors.New("the member waits for its disk")
)

// runInLoop runs start in the loop and waits for its answer. A request counts as waiting until it is
// answered, even if the caller has gone: its entry may still be in the log. An error of start
// stops the member.
func runInLoop[T any](ctx context.Context, s *Server, bytes int, start func(done func(T, error)) error) (T, error) {
	type answer struct {
		value T
		err   error
	}
	var none T
	if !s.admit(bytes) {
		return none, codeOf(errOverloaded)
	}
	answered := make(chan answer, 1)
	done := func(value T, err error) {
		s.release(bytes)
		answered <- answer{value, err}
	}
	inputs := s.inputs // nil once the request is in it
	leave := func(err error) (T, error) {
		if inputs != nil {
			s.release(bytes)
		}
		return none, err
	}
	watch := time.NewTicker(s.Timing.ElectionTimeout)
	defer watch.Stop()
	for {
		select {
		case inputs <- func() error { return start(done) }:
			inputs = nil
		case a := <-answered:
			return a.value, codeOf(a.err)
		case <-ctx.Done():
			return leave(status.FromContextError(ctx.Err()).Err())
		case <-s.stopped:
			return leave(codeOf(errStopped))
		case <-watch.C: // If the disk hangs, others lead by now, and the caller should ask them.
			if s.now()-time.Duration(s.lastTurn.Load()) > s.Timing.ElectionTimeout {
				return leave(codeOf(errStuck))
			}
		}
	}
}

// callMember is for requests that need a member of a cluster.
func callMember[T any](ctx context.Context, s *Server, bytes int, start func(*member, func(T, error))) (T, error) {
	return runInLoop(ctx, s, bytes, func(done func(T, error)) error {
		if s.member == nil {
			var none T
			done(none, raft.ErrNotLeader)
			return nil
		}
		start(s.member, done)
		return nil
	})
}

func (s *Server) admit(bytes int) bool {
	requests, total := s.requests.Add(1), s.requestBytes.Add(int64(bytes))
	if requests > maxRequests || total > maxRequestBytes {
		s.release(bytes)
		return false
	}
	return true
}

func (s *Server) release(bytes int) {
	s.requests.Add(-1)
	s.requestBytes.Add(-int64(bytes))
}

// codeOf follows the table in docs/design.md, section 9. Unavailable says nothing about the
// request, so it is the code of whatever is not named here.
func codeOf(err error) error {
	code := codes.Unavailable
	switch {
	case err == nil:
		return nil
	case errors.Is(err, service.ErrInvalid):
		code = codes.InvalidArgument
	case errors.Is(err, service.ErrSessionExpired), errors.Is(err, service.ErrSuperseded):
		code = codes.Aborted
	case errors.Is(err, service.ErrTooManySessions):
		code = codes.ResourceExhausted
	case errors.Is(err, raft.ErrImpossibleChange), errors.Is(err, ErrBelongsToCluster), errors.Is(err, errOldBuild):
		code = codes.FailedPrecondition
	}
	return status.Error(code, err.Error())
}

func codeOfResult(s sched.Status) error {
	switch s {
	case sched.OK:
		return nil
	case sched.Invalid:
		return status.Error(codes.InvalidArgument, "the command breaks a limit")
	case sched.NotFound:
		return status.Error(codes.NotFound, "no such workflow")
	case sched.NotRunning:
		return status.Error(codes.FailedPrecondition, "the workflow has ended")
	case sched.StaleLease:
		return status.Error(codes.FailedPrecondition, "the lease has ended")
	case sched.OverCapacity:
		return status.Error(codes.ResourceExhausted, "no room for the workflow")
	case sched.KeyTaken:
		return status.Error(codes.AlreadyExists, "the key belongs to a workflow with other tasks")
	default:
		return status.Errorf(codes.Internal, "unknown status %d", s)
	}
}

type schedulerAPI struct {
	schedulerv1.UnimplementedSchedulerServiceServer
	*Server
}

func (a schedulerAPI) do(ctx context.Context, id, seq uint64, command []byte) error {
	r, err := callMember(ctx, a.Server, len(command), func(m *member, done func(sched.Result, error)) { m.Do(id, seq, command, done) })
	if err != nil {
		return err
	}
	return codeOfResult(r.Status)
}

func (a schedulerAPI) OpenSession(ctx context.Context, r *schedulerv1.OpenSessionRequest) (*schedulerv1.OpenSessionResponse, error) {
	owner, ok := map[schedulerv1.Owner]session.Owner{
		schedulerv1.Owner_OWNER_CLIENT: session.Client, schedulerv1.Owner_OWNER_WORKER: session.Worker,
	}[r.GetOwner()]
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "unknown owner")
	}
	id, err := callMember(ctx, a.Server, 0, func(m *member, done func(uint64, error)) { m.OpenSession(owner, done) })
	return &schedulerv1.OpenSessionResponse{Session: id}, err
}

func (a schedulerAPI) CloseSession(ctx context.Context, r *schedulerv1.CloseSessionRequest) (*schedulerv1.CloseSessionResponse, error) {
	_, err := callMember(ctx, a.Server, 0, func(m *member, done func(struct{}, error)) {
		m.CloseSession(r.GetSession(), func(err error) { done(struct{}{}, err) })
	})
	return &schedulerv1.CloseSessionResponse{}, err
}

func (a schedulerAPI) SubmitWorkflow(ctx context.Context, r *schedulerv1.SubmitWorkflowRequest) (*schedulerv1.SubmitWorkflowResponse, error) {
	var tasks []sched.TaskSpec
	for _, t := range r.GetTasks() {
		spec := sched.TaskSpec{Type: t.GetType(), Payload: t.GetPayload(), MaxAttempts: int(t.GetMaxAttempts()), MaxResultBytes: int(t.GetMaxResultBytes())}
		for _, d := range t.GetDependencies() {
			spec.Dependencies = append(spec.Dependencies, int(d))
		}
		tasks = append(tasks, spec)
	}
	command := sched.SubmitWorkflow(r.GetKey(), tasks)
	result, err := callMember(ctx, a.Server, len(command), func(m *member, done func(sched.Result, error)) {
		if err := m.scheduler.Validate(r.GetKey(), tasks); err != nil {
			done(sched.Result{}, fmt.Errorf("%w: %w", service.ErrInvalid, err))
			return
		}
		m.Do(r.GetSession(), r.GetSeq(), command, done)
	})
	if err == nil {
		err = codeOfResult(result.Status)
	}
	return &schedulerv1.SubmitWorkflowResponse{Workflow: result.Workflow}, err
}

func (a schedulerAPI) CancelWorkflow(ctx context.Context, r *schedulerv1.CancelWorkflowRequest) (*schedulerv1.CancelWorkflowResponse, error) {
	return &schedulerv1.CancelWorkflowResponse{}, a.do(ctx, r.GetSession(), r.GetSeq(), sched.CancelWorkflow(r.GetWorkflow()))
}

func (a schedulerAPI) GetWorkflow(ctx context.Context, r *schedulerv1.GetWorkflowRequest) (*schedulerv1.GetWorkflowResponse, error) {
	w, err := callMember(ctx, a.Server, 0, func(m *member, done func(sched.Workflow, error)) {
		m.Workflow(r.GetWorkflow(), func(w sched.Workflow, _ bool, err error) { done(w, err) })
	})
	if err != nil {
		return nil, err
	}
	if w.ID == 0 {
		return nil, codeOfResult(sched.NotFound)
	}
	// The numbers of the states are the same.
	response := &schedulerv1.GetWorkflowResponse{State: schedulerv1.WorkflowState(w.State)}
	for _, t := range w.Tasks {
		spec := &schedulerv1.TaskSpec{Type: t.Type, Payload: t.Payload, MaxAttempts: uint32(t.MaxAttempts), MaxResultBytes: uint32(t.MaxResultBytes)}
		for _, d := range t.Dependencies {
			spec.Dependencies = append(spec.Dependencies, uint32(d))
		}
		response.Tasks = append(response.Tasks, &schedulerv1.Task{
			Spec: spec, State: schedulerv1.TaskState(t.State), Attempts: uint32(t.Attempts), Token: t.Token, Result: t.Result,
		})
	}
	return response, nil
}

func (a schedulerAPI) ListWorkflows(ctx context.Context, r *schedulerv1.ListWorkflowsRequest) (*schedulerv1.ListWorkflowsResponse, error) {
	below := r.GetBelow()
	if below == 0 {
		below = math.MaxUint64
	}
	page, err := callMember(ctx, a.Server, 0, func(m *member, done func([]sched.Summary, error)) {
		m.List(sched.WorkflowState(r.GetState()), below, done)
	})
	if err != nil {
		return nil, err
	}
	response := &schedulerv1.ListWorkflowsResponse{}
	for _, w := range page {
		response.Workflows = append(response.Workflows, &schedulerv1.WorkflowSummary{Workflow: w.ID, Key: w.Key, State: schedulerv1.WorkflowState(w.State)})
	}
	return response, nil
}

func (a schedulerAPI) ClaimTask(ctx context.Context, r *schedulerv1.ClaimTaskRequest) (*schedulerv1.ClaimTaskResponse, error) {
	l, err := callMember(ctx, a.Server, proto.Size(r), func(m *member, done func(service.Lease, error)) {
		m.Claim(ctx, a.now(), r.GetSession(), r.GetSeq(), r.GetTypes(), done)
	})
	return &schedulerv1.ClaimTaskResponse{
		Workflow: l.Workflow, Task: uint32(l.Task), Token: l.Token,
		Type: l.Spec.Type, Payload: l.Spec.Payload, Inputs: l.Inputs, MaxResultBytes: uint32(l.Spec.MaxResultBytes),
		LeaseDuration: durationpb.New(l.Duration),
	}, err
}

func (a schedulerAPI) RenewLease(ctx context.Context, r *schedulerv1.RenewLeaseRequest) (*schedulerv1.RenewLeaseResponse, error) {
	return &schedulerv1.RenewLeaseResponse{}, a.do(ctx, r.GetSession(), r.GetSeq(), sched.RenewLease(r.GetToken()))
}

func (a schedulerAPI) CompleteTask(ctx context.Context, r *schedulerv1.CompleteTaskRequest) (*schedulerv1.CompleteTaskResponse, error) {
	return &schedulerv1.CompleteTaskResponse{}, a.do(ctx, r.GetSession(), r.GetSeq(), sched.CompleteTask(r.GetToken(), r.GetSuccess(), r.GetResult()))
}
