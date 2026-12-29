// Package client submits workflows to a cluster and reads them.
package client

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
)

var (
	// ErrOutcomeUnknown means that the command was executed once or never. Repeating it could
	// execute it twice.
	ErrOutcomeUnknown = rpc.ErrOutcomeUnknown
	// ErrSessionEnded comes after an hour without a command, or after Close. Without
	// ErrOutcomeUnknown the command was not executed.
	ErrSessionEnded = rpc.ErrSessionEnded
	ErrInvalid      = errors.New("invalid request")
	ErrNotFound     = errors.New("no such workflow")
	ErrNotRunning   = errors.New("the workflow has ended")
	ErrNoRoom       = errors.New("the cluster has no room")
	ErrKeyTaken     = errors.New("the key is taken")
)

// maxRequestBytes is above what the cluster accepts, but below 4 MiB. There gRPC refuses a request
// with the code that means "no room".
const maxRequestBytes = 3 << 20

// Client may be used by several goroutines.
type Client struct {
	cluster *rpc.Cluster
}

// New needs the addresses of some members. It does not wait for a connection.
func New(addresses ...string) (*Client, error) { return dial("", addresses) }

// NewWithTLS is New for members that run with TLS. The directory has the files ca.crt, tls.crt and
// tls.key, which are read again for every connection.
func NewWithTLS(dir string, addresses ...string) (*Client, error) {
	if dir == "" {
		return nil, errors.New("no directory with certificates")
	}
	return dial(dir, addresses)
}

func dial(dir string, addresses []string) (*Client, error) {
	credentials, err := certs.Load(dir)
	if err != nil {
		return nil, err
	}
	c, err := rpc.Dial(addresses, credentials)
	if err != nil {
		return nil, err
	}
	return &Client{c}, nil
}

func (c *Client) Close() error { return c.cluster.Close() }

type Task struct {
	Type    string // chooses the handler of the worker
	Payload []byte
	// Dependencies are positions of earlier tasks. Their results are the inputs of this one.
	Dependencies   []int
	MaxAttempts    int
	MaxResultBytes int // A longer result fails the task for good.
}

type WorkflowState string

const (
	WorkflowRunning   WorkflowState = "running"
	WorkflowSucceeded WorkflowState = "succeeded"
	WorkflowFailed    WorkflowState = "failed"
	WorkflowCancelled WorkflowState = "cancelled"
)

type TaskState string

const (
	TaskBlocked   TaskState = "blocked" // A dependency has not succeeded yet.
	TaskReady     TaskState = "ready"
	TaskLeased    TaskState = "leased"
	TaskBackoff   TaskState = "backoff"
	TaskSucceeded TaskState = "succeeded"
	TaskFailed    TaskState = "failed"
	TaskCancelled TaskState = "cancelled"
)

type Workflow struct {
	State WorkflowState
	Tasks []TaskStatus
}

type TaskStatus struct {
	Task
	State    TaskState
	Attempts int
	Token    uint64 // of the last lease
	Result   []byte // or the message of the last failure
}

var workflowStates = map[schedulerv1.WorkflowState]WorkflowState{
	schedulerv1.WorkflowState_WORKFLOW_STATE_RUNNING:   WorkflowRunning,
	schedulerv1.WorkflowState_WORKFLOW_STATE_SUCCEEDED: WorkflowSucceeded,
	schedulerv1.WorkflowState_WORKFLOW_STATE_FAILED:    WorkflowFailed,
	schedulerv1.WorkflowState_WORKFLOW_STATE_CANCELLED: WorkflowCancelled,
}

var taskStates = map[schedulerv1.TaskState]TaskState{
	schedulerv1.TaskState_TASK_STATE_BLOCKED:   TaskBlocked,
	schedulerv1.TaskState_TASK_STATE_READY:     TaskReady,
	schedulerv1.TaskState_TASK_STATE_LEASED:    TaskLeased,
	schedulerv1.TaskState_TASK_STATE_BACKOFF:   TaskBackoff,
	schedulerv1.TaskState_TASK_STATE_SUCCEEDED: TaskSucceeded,
	schedulerv1.TaskState_TASK_STATE_FAILED:    TaskFailed,
	schedulerv1.TaskState_TASK_STATE_CANCELLED: TaskCancelled,
}

// Workflow includes every command that was answered before the call.
func (c *Client) Workflow(ctx context.Context, id uint64) (Workflow, error) {
	r, err := rpc.Call(ctx, c.cluster, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.GetWorkflowResponse, error) {
		return schedulerv1.NewSchedulerServiceClient(m).GetWorkflow(ctx, &schedulerv1.GetWorkflowRequest{Workflow: id})
	})
	if err != nil {
		return Workflow{}, public(err)
	}
	w := Workflow{State: workflowStates[r.GetState()]}
	for _, t := range r.GetTasks() {
		spec := t.GetSpec()
		task := Task{Type: spec.GetType(), Payload: spec.GetPayload(), MaxAttempts: int(spec.GetMaxAttempts()), MaxResultBytes: int(spec.GetMaxResultBytes())}
		for _, d := range spec.GetDependencies() {
			task.Dependencies = append(task.Dependencies, int(d))
		}
		w.Tasks = append(w.Tasks, TaskStatus{Task: task, State: taskStates[t.GetState()], Attempts: int(t.GetAttempts()), Token: t.GetToken(), Result: t.GetResult()})
	}
	return w, nil
}

type Summary struct {
	ID    uint64
	Key   string // or empty
	State WorkflowState
}

// Workflows lists those in one state, or all if it is empty, the newest first. It reads them in pages,
// so it can miss a change that is made meanwhile. It stops after an error.
func (c *Client) Workflows(ctx context.Context, state WorkflowState) iter.Seq2[Summary, error] {
	return func(yield func(Summary, error) bool) {
		request := &schedulerv1.ListWorkflowsRequest{}
		for number, name := range workflowStates {
			if name == state {
				request.State = number
			}
		}
		if state != "" && request.GetState() == 0 {
			yield(Summary{}, fmt.Errorf("%w: no state is called %q", ErrInvalid, state))
			return
		}
		for {
			r, err := rpc.Call(ctx, c.cluster, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.ListWorkflowsResponse, error) {
				return schedulerv1.NewSchedulerServiceClient(m).ListWorkflows(ctx, request)
			})
			if err != nil {
				yield(Summary{}, public(err))
				return
			}
			if len(r.GetWorkflows()) == 0 {
				return
			}
			for _, w := range r.GetWorkflows() {
				if !yield(Summary{ID: w.GetWorkflow(), Key: w.GetKey(), State: workflowStates[w.GetState()]}, nil) {
					return
				}
				request.Below = w.GetWorkflow()
			}
		}
	}
}

// Session executes each command at most once, however often the library has to send it. It runs
// one at a time: use several sessions for parallel commands.
type Session struct {
	session *rpc.Session
}

func (c *Client) OpenSession(ctx context.Context) (*Session, error) {
	s, err := rpc.OpenSession(ctx, c.cluster, schedulerv1.Owner_OWNER_CLIENT)
	if err != nil {
		return nil, public(err)
	}
	return &Session{s}, nil
}

func (s *Session) Close(ctx context.Context) error { return public(s.session.Close(ctx)) }

// Submit returns once a majority of the members has stored the workflow.
func (s *Session) Submit(ctx context.Context, tasks []Task) (id uint64, err error) {
	return s.submit(ctx, "", tasks)
}

// SubmitWithKey may be repeated in any session, also after ErrOutcomeUnknown: it returns the workflow
// that has the key already, whatever its state. The key is free again when that workflow is deleted.
func (s *Session) SubmitWithKey(ctx context.Context, key string, tasks []Task) (id uint64, err error) {
	if key == "" || !utf8.ValidString(key) {
		return 0, fmt.Errorf("%w: the key %q is empty or not UTF-8", ErrInvalid, key)
	}
	return s.submit(ctx, key, tasks)
}

func (s *Session) submit(ctx context.Context, key string, tasks []Task) (id uint64, err error) {
	request := &schedulerv1.SubmitWorkflowRequest{Key: key}
	for i, t := range tasks {
		if !utf8.ValidString(t.Type) {
			return 0, fmt.Errorf("%w: the type %q of task %d is not UTF-8", ErrInvalid, t.Type, i)
		}
		spec := &schedulerv1.TaskSpec{Type: t.Type, Payload: t.Payload, MaxAttempts: uint32(t.MaxAttempts), MaxResultBytes: uint32(t.MaxResultBytes)}
		if int(spec.GetMaxAttempts()) != t.MaxAttempts || int(spec.GetMaxResultBytes()) != t.MaxResultBytes {
			return 0, fmt.Errorf("%w: task %d has a limit that is out of range", ErrInvalid, i)
		}
		for _, d := range t.Dependencies {
			if d < 0 || d >= i {
				return 0, fmt.Errorf("%w: task %d depends on %d, which is not an earlier task", ErrInvalid, i, d)
			}
			spec.Dependencies = append(spec.Dependencies, uint32(d))
		}
		request.Tasks = append(request.Tasks, spec)
	}
	if n := proto.Size(request); n > maxRequestBytes {
		return 0, fmt.Errorf("%w: the workflow has %d bytes", ErrInvalid, n)
	}
	r, err := rpc.Do(ctx, s.session, rpc.RequestTime, func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (*schedulerv1.SubmitWorkflowResponse, error) {
		request.Session, request.Seq = id, seq
		return m.SubmitWorkflow(ctx, request)
	})
	return r.GetWorkflow(), public(err)
}

// Cancel keeps other workers from starting the tasks. Handlers may still be running after it.
func (s *Session) Cancel(ctx context.Context, workflow uint64) error {
	_, err := rpc.Do(ctx, s.session, rpc.RequestTime, func(ctx context.Context, m schedulerv1.SchedulerServiceClient, id, seq uint64) (*schedulerv1.CancelWorkflowResponse, error) {
		return m.CancelWorkflow(ctx, &schedulerv1.CancelWorkflowRequest{Session: id, Seq: seq, Workflow: workflow})
	})
	return public(err)
}

// public hides the status codes, which are not part of this API.
func public(err error) error {
	refusals := map[codes.Code]error{
		codes.InvalidArgument: ErrInvalid, codes.NotFound: ErrNotFound, codes.AlreadyExists: ErrKeyTaken,
		codes.FailedPrecondition: ErrNotRunning, codes.ResourceExhausted: ErrNoRoom,
	}
	if refusal, ok := refusals[status.Code(err)]; ok {
		return fmt.Errorf("%w: %s", refusal, status.Convert(err).Message())
	}
	return err
}
