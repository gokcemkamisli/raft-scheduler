package server

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"

	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
)

type apiClient struct {
	schedulerv1.SchedulerServiceClient
	schedulerv1.OperatorServiceClient
}

func (p *process) dial(t *testing.T) apiClient {
	t.Helper()
	c, err := grpc.NewClient(p.config.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() }) //nolint:errcheck // nothing is left to send
	return apiClient{schedulerv1.NewSchedulerServiceClient(c), schedulerv1.NewOperatorServiceClient(c)}
}

// newLeader is a cluster of one member that already leads.
func newLeader(t *testing.T, changes ...func(*Config)) (*process, apiClient) {
	t.Helper()
	p := newProcess(t, changes...)
	c := p.dial(t)
	if _, err := c.Bootstrap(t.Context(), &schedulerv1.BootstrapRequest{}); err != nil {
		t.Fatal(err)
	}
	leaderOf(t, p)
	return p, c
}

func openSession(t *testing.T, c apiClient, owner schedulerv1.Owner) uint64 {
	t.Helper()
	r, err := c.OpenSession(t.Context(), &schedulerv1.OpenSessionRequest{Owner: owner})
	if err != nil {
		t.Fatal(err)
	}
	return r.GetSession()
}

func wantCode(t *testing.T, what string, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Errorf("%s: %v, want code %v", what, err, want)
	}
}

func TestWorkflowRunsOverTheAPI(t *testing.T) {
	_, c := newLeader(t)
	ctx := t.Context()
	client, worker := openSession(t, c, schedulerv1.Owner_OWNER_CLIENT), openSession(t, c, schedulerv1.Owner_OWNER_WORKER)
	specs := []*schedulerv1.TaskSpec{
		{Type: "a", Payload: []byte("one"), MaxAttempts: 2, MaxResultBytes: 10},
		{Type: "b", Payload: []byte("two"), Dependencies: []uint32{0}, MaxAttempts: 3, MaxResultBytes: 20},
	}
	submit := &schedulerv1.SubmitWorkflowRequest{Session: client, Seq: 1, Tasks: specs}
	submitted, err := c.SubmitWorkflow(ctx, submit)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := c.SubmitWorkflow(ctx, submit); err != nil || again.GetWorkflow() != submitted.GetWorkflow() {
		t.Errorf("the repeated request answers %v, %v; want %v", again, err, submitted)
	}

	first, err := c.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: worker, Seq: 1, Types: []string{"b", "a"}})
	if err != nil {
		t.Fatal(err)
	}
	want := &schedulerv1.ClaimTaskResponse{Workflow: submitted.GetWorkflow(), Token: first.GetToken(), Type: "a", Payload: []byte("one"), MaxResultBytes: 10, LeaseDuration: durationpb.New(sched.DefaultSettings().LeaseDuration)}
	if diff := cmp.Diff(want, first, protocmp.Transform()); diff != "" {
		t.Errorf("first lease (-want +got):\n%s", diff)
	}
	if _, err := c.RenewLease(ctx, &schedulerv1.RenewLeaseRequest{Session: worker, Seq: 2, Token: first.GetToken()}); err != nil {
		t.Error(err)
	}
	if _, err := c.CompleteTask(ctx, &schedulerv1.CompleteTaskRequest{Session: worker, Seq: 3, Token: first.GetToken(), Success: true, Result: []byte("1")}); err != nil {
		t.Error(err)
	}

	second, err := c.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: worker, Seq: 4, Types: []string{"b"}})
	if err != nil {
		t.Fatal(err)
	}
	want = &schedulerv1.ClaimTaskResponse{Workflow: submitted.GetWorkflow(), Task: 1, Token: second.GetToken(), Type: "b", Payload: []byte("two"), Inputs: [][]byte{[]byte("1")}, MaxResultBytes: 20, LeaseDuration: want.GetLeaseDuration()}
	if diff := cmp.Diff(want, second, protocmp.Transform()); diff != "" || second.GetToken() <= first.GetToken() {
		t.Errorf("second lease after token %d (-want +got):\n%s", first.GetToken(), diff)
	}

	got, err := c.GetWorkflow(ctx, &schedulerv1.GetWorkflowRequest{Workflow: submitted.GetWorkflow()})
	if err != nil {
		t.Fatal(err)
	}
	wantWorkflow := &schedulerv1.GetWorkflowResponse{State: schedulerv1.WorkflowState_WORKFLOW_STATE_RUNNING, Tasks: []*schedulerv1.Task{
		{Spec: specs[0], State: schedulerv1.TaskState_TASK_STATE_SUCCEEDED, Attempts: 1, Token: first.GetToken(), Result: []byte("1")},
		{Spec: specs[1], State: schedulerv1.TaskState_TASK_STATE_LEASED, Attempts: 1, Token: second.GetToken()},
	}}
	if diff := cmp.Diff(wantWorkflow, got, protocmp.Transform()); diff != "" {
		t.Errorf("workflow (-want +got):\n%s", diff)
	}

	if _, err := c.CancelWorkflow(ctx, &schedulerv1.CancelWorkflowRequest{Session: client, Seq: 2, Workflow: submitted.GetWorkflow()}); err != nil {
		t.Error(err)
	}
	_, err = c.CompleteTask(ctx, &schedulerv1.CompleteTaskRequest{Session: worker, Seq: 5, Token: second.GetToken(), Success: true})
	wantCode(t, "completing a cancelled task", err, codes.FailedPrecondition)
}

func TestRefusalsHaveCodes(t *testing.T) {
	p, c := newLeader(t)
	ctx := t.Context()
	client := openSession(t, c, schedulerv1.Owner_OWNER_CLIENT)

	_, err := c.OpenSession(ctx, &schedulerv1.OpenSessionRequest{})
	wantCode(t, "a session without an owner", err, codes.InvalidArgument)
	_, err = c.SubmitWorkflow(ctx, &schedulerv1.SubmitWorkflowRequest{Session: client, Seq: 1})
	wantCode(t, "a workflow without tasks", err, codes.InvalidArgument)
	_, err = c.SubmitWorkflow(ctx, &schedulerv1.SubmitWorkflowRequest{Session: client, Seq: 1, Tasks: []*schedulerv1.TaskSpec{{Type: "a"}}})
	if wantCode(t, "a task without attempts", err, codes.InvalidArgument); !strings.Contains(err.Error(), "0 attempts") {
		t.Errorf("the reason is missing: %v", err)
	}
	other := openSession(t, c, schedulerv1.Owner_OWNER_CLIENT)
	keyed := &schedulerv1.SubmitWorkflowRequest{Session: other, Seq: 1, Key: "k", Tasks: []*schedulerv1.TaskSpec{{Type: "b", MaxAttempts: 1}}}
	if _, err := c.SubmitWorkflow(ctx, keyed); err != nil {
		t.Error(err)
	}
	keyed.Seq, keyed.Tasks[0].MaxAttempts = 2, 2
	_, err = c.SubmitWorkflow(ctx, keyed)
	wantCode(t, "a key for other tasks", err, codes.AlreadyExists)
	_, err = c.CancelWorkflow(ctx, &schedulerv1.CancelWorkflowRequest{Session: client, Seq: 2, Workflow: 1 << 40})
	wantCode(t, "cancelling an unknown workflow", err, codes.NotFound)
	_, err = c.GetWorkflow(ctx, &schedulerv1.GetWorkflowRequest{Workflow: 1 << 40})
	wantCode(t, "reading an unknown workflow", err, codes.NotFound)
	_, err = c.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: client, Seq: 3, Types: []string{"a"}})
	wantCode(t, "a claim without a task", err, codes.Unavailable)
	_, err = c.Bootstrap(ctx, &schedulerv1.BootstrapRequest{})
	wantCode(t, "a second bootstrap", err, codes.FailedPrecondition)
	_, err = c.RemoveMember(ctx, &schedulerv1.RemoveMemberRequest{Id: 5})
	wantCode(t, "removing a stranger", err, codes.FailedPrecondition)

	_, err = c.CancelWorkflow(ctx, &schedulerv1.CancelWorkflowRequest{Session: client, Seq: 1})
	wantCode(t, "a command that comes too late", err, codes.Aborted)
	if _, err := c.CloseSession(ctx, &schedulerv1.CloseSessionRequest{Session: client}); err != nil {
		t.Error(err)
	}
	_, err = c.CancelWorkflow(ctx, &schedulerv1.CancelWorkflowRequest{Session: client, Seq: 4})
	wantCode(t, "a command of a closed session", err, codes.Aborted)

	p.requests.Store(maxRequests)
	_, err = c.GetWorkflow(ctx, &schedulerv1.GetWorkflowRequest{})
	wantCode(t, "one request too many", err, codes.Unavailable)
	if got := p.requests.Load(); got != maxRequests {
		t.Errorf("%d requests wait after a refusal, want %d", got, maxRequests)
	}

	p.requests.Store(0)
	p.requestBytes.Store(maxRequestBytes)
	_, err = c.SubmitWorkflow(ctx, &schedulerv1.SubmitWorkflowRequest{Session: client, Seq: 9, Tasks: []*schedulerv1.TaskSpec{{Type: "a", MaxAttempts: 1}}})
	wantCode(t, "some bytes too many", err, codes.Unavailable)
	_, err = c.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: client, Seq: 9, Types: []string{"a"}})
	wantCode(t, "a claim too many", err, codes.Unavailable)
	_, err = c.CompleteTask(ctx, &schedulerv1.CompleteTaskRequest{Session: client, Seq: 9})
	wantCode(t, "a result too many", err, codes.Unavailable)
	p.requestBytes.Store(0)

	_, err = newProcess(t).dial(t).GetWorkflow(ctx, &schedulerv1.GetWorkflowRequest{})
	wantCode(t, "a member without a cluster", err, codes.Unavailable)
}

func get(t *testing.T, p *process, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	p.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	return w
}

func TestMemberIsReadyOnceItHasALeader(t *testing.T) {
	if w := get(t, newProcess(t), "/ready"); w.Code != http.StatusServiceUnavailable {
		t.Errorf("a member without a cluster answers %d", w.Code)
	}
	p, _ := newLeader(t)
	if w := get(t, p, "/ready"); w.Code != http.StatusOK {
		t.Errorf("a leader answers %d", w.Code)
	}
}

func TestSessionsAreLimited(t *testing.T) {
	_, c := newLeader(t, func(c *Config) { c.Sessions.Clients = 1 })
	openSession(t, c, schedulerv1.Owner_OWNER_CLIENT)
	_, err := c.OpenSession(t.Context(), &schedulerv1.OpenSessionRequest{Owner: schedulerv1.Owner_OWNER_CLIENT})
	wantCode(t, "one session too many", err, codes.ResourceExhausted)
}

func TestMetrics(t *testing.T) {
	p, c := newLeader(t)
	client := openSession(t, c, schedulerv1.Owner_OWNER_CLIENT)
	tasks := []*schedulerv1.TaskSpec{{Type: "a", MaxAttempts: 1}, {Type: "a", MaxAttempts: 1}}
	if _, err := c.SubmitWorkflow(t.Context(), &schedulerv1.SubmitWorkflowRequest{Session: client, Seq: 1, Tasks: tasks}); err != nil {
		t.Fatal(err)
	}
	w := get(t, p, "/metrics")
	for _, want := range []string{"# TYPE schedd_leader gauge\nschedd_leader 1\n", "\nschedd_workflows 1\n", "\nschedd_ready_tasks 2\n"} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("%q is missing in\n%s", want, w.Body)
		}
	}
}

func TestClaimThatFollowersCouldNotReceiveIsRefused(t *testing.T) {
	_, c := newLeader(t)
	_, err := c.ClaimTask(t.Context(), &schedulerv1.ClaimTaskRequest{Session: 1 << 40, Seq: 1, Types: []string{strings.Repeat("x", 4<<20-20)}})
	wantCode(t, "a claim of 4 MiB", err, codes.InvalidArgument)
	_, err = c.AddMember(t.Context(), &schedulerv1.AddMemberRequest{Id: 5, Address: strings.Repeat("x", 4<<20-20)})
	wantCode(t, "an address of 4 MiB", err, codes.InvalidArgument)
}

func TestTaskDoesNotGoToACallerThatHasGone(t *testing.T) {
	p, c := newLeader(t, func(c *Config) { c.PollTime = time.Hour })
	gone, live := openSession(t, c, schedulerv1.Owner_OWNER_WORKER), openSession(t, c, schedulerv1.Owner_OWNER_WORKER)
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		c.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: gone, Seq: 1, Types: []string{"a"}}) //nolint:errcheck // it is given up
	}()
	eventually(t, "the claim to wait", func() bool { return p.requests.Load() == 1 })
	cancel()
	<-ended
	eventually(t, "the claim to be dropped", func() bool { return p.requests.Load() == 0 })

	client := openSession(t, c, schedulerv1.Owner_OWNER_CLIENT)
	if _, err := c.SubmitWorkflow(t.Context(), &schedulerv1.SubmitWorkflowRequest{Session: client, Seq: 1, Tasks: []*schedulerv1.TaskSpec{{Type: "a", MaxAttempts: 1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ClaimTask(t.Context(), &schedulerv1.ClaimTaskRequest{Session: live, Seq: 1, Types: []string{"a"}}); err != nil {
		t.Errorf("the live worker gets no task: %v", err)
	}
}

func TestMemberWithAHangingDiskSendsCallersAway(t *testing.T) {
	p, c := newLeader(t)
	release := make(chan struct{})
	p.inputs <- func() error { <-release; return nil }
	defer close(release)
	begun := time.Now()
	_, err := c.GetWorkflow(t.Context(), &schedulerv1.GetWorkflowRequest{Workflow: 1})
	wantCode(t, "a request to a member that hangs", err, codes.Unavailable)
	if d := time.Since(begun); d > 5*p.config.Timing.ElectionTimeout {
		t.Errorf("the caller waited %v", d)
	}
}

func TestMessageDoesNotOutliveItsConnection(t *testing.T) {
	s := &Server{inputs: make(chan func() error), stopped: make(chan struct{})} // The loop hangs.
	ctx, cancel := context.WithCancel(t.Context())
	received := make(chan error, 1)
	go func() { received <- s.receive(ctx, encodeMessage(raft.Message{Body: raft.TimeoutNow{}})) }()
	cancel()
	select {
	case err := <-received:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("receive returned %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("the message still waits for the loop")
	}
}

func TestLimitsReturnToZero(t *testing.T) {
	p, c := newLeader(t)
	worker := openSession(t, c, schedulerv1.Owner_OWNER_WORKER)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := c.ClaimTask(ctx, &schedulerv1.ClaimTaskRequest{Session: worker, Seq: 1, Types: []string{"a"}})
	wantCode(t, "a claim that is given up", err, codes.DeadlineExceeded)
	if p.admit(math.MaxInt32) {
		t.Error("a request over the limit of bytes was admitted")
	}
	eventually(t, "the claim to be dropped", func() bool { return p.requests.Load() <= 0 })
	time.Sleep(100 * time.Millisecond) // Nothing may be released twice.
	if requests, bytes := p.requests.Load(), p.requestBytes.Load(); requests != 0 || bytes != 0 {
		t.Errorf("%d requests and %d bytes wait, want none", requests, bytes)
	}
}

func TestOperatorBuildsACluster(t *testing.T) {
	p, c := newLeader(t)
	other := newProcess(t)
	ctx := t.Context()
	joined, err := other.dial(t).GetMember(ctx, &schedulerv1.GetMemberRequest{})
	if err != nil || joined.GetId() == 0 || joined.GetCluster() != 0 {
		t.Fatalf("a new member describes itself as %v, %v", joined, err)
	}
	id := joined.GetId()
	retry := func(what string, f func() error) {
		eventually(t, what, func() bool { return status.Code(f()) == codes.OK })
	}
	retry("adding", func() error {
		_, err := c.AddMember(ctx, &schedulerv1.AddMemberRequest{Id: id, Address: other.config.Address})
		return err
	})
	retry("promoting", func() error {
		_, err := c.PromoteMember(ctx, &schedulerv1.PromoteMemberRequest{Id: id})
		return err
	})
	retry("transferring", func() error {
		_, err := c.TransferLeadership(ctx, &schedulerv1.TransferLeadershipRequest{})
		return err
	})
	eventually(t, "the other member to lead", other.leads)

	first := uint64(p.identity.Member)
	retry("removing", func() error {
		_, err := other.dial(t).RemoveMember(ctx, &schedulerv1.RemoveMemberRequest{Id: first})
		return err
	})
	got, err := other.dial(t).GetMember(ctx, &schedulerv1.GetMemberRequest{})
	if err != nil {
		t.Fatal(err)
	}
	want := &schedulerv1.GetMemberResponse{
		Id: id, Cluster: first, Leading: true, Term: got.GetTerm(), CommitIndex: got.GetCommitIndex(), LastApplied: got.GetCommitIndex(),
		Members: []*schedulerv1.Member{{Id: id, Address: other.config.Address}},
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("the last member (-want +got):\n%s", diff)
	}
}
