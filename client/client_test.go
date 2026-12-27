package client

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
)

// cluster answers every request in the same way.
type cluster struct {
	schedulerv1.UnimplementedSchedulerServiceServer
	workflow *schedulerv1.GetWorkflowResponse
	refusal  error
	requests int
}

func (c *cluster) OpenSession(context.Context, *schedulerv1.OpenSessionRequest) (*schedulerv1.OpenSessionResponse, error) {
	return &schedulerv1.OpenSessionResponse{Session: 1}, nil
}

func (c *cluster) SubmitWorkflow(context.Context, *schedulerv1.SubmitWorkflowRequest) (*schedulerv1.SubmitWorkflowResponse, error) {
	c.requests++
	return nil, c.refusal
}

func (c *cluster) GetWorkflow(context.Context, *schedulerv1.GetWorkflowRequest) (*schedulerv1.GetWorkflowResponse, error) {
	return c.workflow, nil
}

// ListWorkflows has workflows 5 to 1 in pages of two.
func (c *cluster) ListWorkflows(_ context.Context, r *schedulerv1.ListWorkflowsRequest) (*schedulerv1.ListWorkflowsResponse, error) {
	c.requests++
	last := uint64(5)
	if r.GetBelow() != 0 {
		last = r.GetBelow() - 1
	}
	response := &schedulerv1.ListWorkflowsResponse{}
	for id := last; id > 0 && id+2 > last; id-- {
		response.Workflows = append(response.Workflows, &schedulerv1.WorkflowSummary{Workflow: id, State: r.GetState()})
	}
	return response, c.refusal
}

func start(t *testing.T, c *cluster) *Client {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	schedulerv1.RegisterSchedulerServiceServer(g, c)
	go g.Serve(l) //nolint:errcheck // it ends when the test stops it
	t.Cleanup(g.Stop)
	api, err := New(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { api.Close() }) //nolint:errcheck // nothing is left to send
	return api
}

func TestStatesKeepTheirNames(t *testing.T) {
	c := &cluster{workflow: &schedulerv1.GetWorkflowResponse{}}
	for number := range schedulerv1.TaskState_name {
		if number != 0 {
			c.workflow.Tasks = append(c.workflow.Tasks, &schedulerv1.Task{State: schedulerv1.TaskState(number)})
		}
	}
	api := start(t, c)
	for number, name := range schedulerv1.WorkflowState_name {
		if number == 0 {
			continue
		}
		c.workflow.State = schedulerv1.WorkflowState(number)
		w, err := api.Workflow(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if want := strings.ToLower(strings.TrimPrefix(name, "WORKFLOW_STATE_")); string(w.State) != want {
			t.Errorf("%s is called %q", name, w.State)
		}
		for i, task := range w.Tasks {
			name := c.workflow.GetTasks()[i].GetState().String()
			if want := strings.ToLower(strings.TrimPrefix(name, "TASK_STATE_")); string(task.State) != want {
				t.Errorf("%s is called %q", name, task.State)
			}
		}
	}
}

func TestLargeWorkflowCanBeRead(t *testing.T) {
	task := &schedulerv1.Task{
		Spec:  &schedulerv1.TaskSpec{Type: "a", Payload: make([]byte, 5<<20), Dependencies: []uint32{0}, MaxAttempts: 2, MaxResultBytes: 3},
		State: schedulerv1.TaskState_TASK_STATE_FAILED, Attempts: 2, Token: 7, Result: []byte("why"),
	}
	api := start(t, &cluster{workflow: &schedulerv1.GetWorkflowResponse{State: schedulerv1.WorkflowState_WORKFLOW_STATE_FAILED, Tasks: []*schedulerv1.Task{task}}})
	got, err := api.Workflow(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(got.Tasks[0].Payload); n != 5<<20 {
		t.Errorf("the payload has %d bytes", n)
	}
	got.Tasks[0].Payload = nil // It is slow to compare.
	want := Workflow{State: WorkflowFailed, Tasks: []TaskStatus{{
		Task:  Task{Type: "a", Dependencies: []int{0}, MaxAttempts: 2, MaxResultBytes: 3},
		State: TaskFailed, Attempts: 2, Token: 7, Result: []byte("why"),
	}}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("the workflow (-want +got):\n%s", diff)
	}
}

func TestListReadsEveryPage(t *testing.T) {
	c := &cluster{}
	api := start(t, c)
	list := func(state WorkflowState, most int) (ids []uint64, err error) {
		for w, err := range api.Workflows(t.Context(), state) {
			if err != nil {
				return ids, err
			}
			if w.State != state {
				t.Errorf("workflow %d is %s, want %s", w.ID, w.State, state)
			}
			if ids = append(ids, w.ID); len(ids) == most {
				break
			}
		}
		return ids, nil
	}
	if ids, err := list(WorkflowFailed, 100); err != nil || !slices.Equal(ids, []uint64{5, 4, 3, 2, 1}) {
		t.Errorf("listed %v, %v", ids, err)
	}
	c.requests = 0
	if ids, err := list(WorkflowFailed, 2); err != nil || len(ids) != 2 || c.requests != 1 {
		t.Errorf("listed %v, %v with %d requests, want two IDs with one", ids, err, c.requests)
	}
	if _, err := list("lost", 100); !errors.Is(err, ErrInvalid) {
		t.Errorf("an unknown state: %v, want ErrInvalid", err)
	}
	c.refusal = status.Error(codes.InvalidArgument, "the reason")
	if _, err := list(WorkflowFailed, 100); !errors.Is(err, ErrInvalid) {
		t.Errorf("a refusal: %v, want ErrInvalid", err)
	}
}

func TestRefusalsHaveErrors(t *testing.T) {
	c := &cluster{}
	api := start(t, c)
	s, err := api.OpenSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for code, want := range map[codes.Code]error{
		codes.InvalidArgument: ErrInvalid, codes.NotFound: ErrNotFound, codes.FailedPrecondition: ErrNotRunning,
		codes.ResourceExhausted: ErrNoRoom, codes.AlreadyExists: ErrKeyTaken, codes.Aborted: ErrSessionEnded,
	} {
		c.refusal = status.Error(code, "the reason")
		_, err := s.Submit(t.Context(), nil)
		if !errors.Is(err, want) || code != codes.Aborted && !strings.Contains(err.Error(), "the reason") {
			t.Errorf("code %v becomes %v, want %v", code, err, want)
		}
	}
}

func TestImpossibleWorkflowIsNotSent(t *testing.T) {
	c := &cluster{refusal: status.Error(codes.Internal, "it was sent")}
	s, err := start(t, c).OpenSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for name, tasks := range map[string][]Task{
		"too large":              {{Type: "a", Payload: make([]byte, 5<<20)}},
		"type that is not UTF-8": {{Type: "caf\xe9"}},
		"negative attempts":      {{Type: "a", MaxAttempts: -1}},
		"dependency on itself":   {{Type: "a", Dependencies: []int{0}}},
		"a dependency below all": {{Type: "a"}, {Type: "a", Dependencies: []int{-1}}},
	} {
		if _, err := s.Submit(t.Context(), tasks); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", name, err)
		}
	}
	for _, key := range []string{"", "caf\xe9"} {
		if _, err := s.SubmitWithKey(t.Context(), key, []Task{{Type: "a"}}); !errors.Is(err, ErrInvalid) {
			t.Errorf("key %q: %v, want ErrInvalid", key, err)
		}
	}
	if c.requests != 0 {
		t.Errorf("%d requests were sent", c.requests)
	}
}
