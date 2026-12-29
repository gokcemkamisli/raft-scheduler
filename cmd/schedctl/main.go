// Command schedctl operates a cluster and submits workflows to it.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gokcemkamisli/raft-scheduler/client"
	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	schedulerv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/scheduler/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
)

const usage = `Usage: schedctl [flags] command

  bootstrap <address>                 begin a cluster with one new member
  member list                         show the members
  member add <address>                add a new member as a learner
  member promote <id>                 make a learner a voter, once it has caught up
  member remove <id>
  member replace <old id> <address>   remove, add and promote
  transfer                            let another member lead
  upgrade                             use what a new build adds, once every member runs it; there is no way back
  submit <file> [<key>]               submit a workflow; - is stdin; a key makes it safe to repeat
  get <workflow>
  list [<state>]                      show the workflows, the newest first: running, succeeded, failed or cancelled
  cancel <workflow>
  cert <authority> <directory> [<host>...]
                                      make a certificate for TLS: for a member if it has hosts, else for a
                                      client; the authority is a directory, and is made if it is missing

With TLS, bootstrap, member, transfer and upgrade need the certificate of a member.

A workflow is a JSON list of tasks. Dependencies are positions of earlier tasks:
  [{"type": "load", "payload": "a.csv"},
   {"type": "sum", "dependencies": [0], "max_attempts": 3, "max_result_bytes": 1024}]

Flags:
`

var errUsage = errors.New("unknown command")

var certificates = flag.String("tls", "", "directory with ca.crt, tls.crt and tls.key, or nothing for plain connections")

func main() {
	flag.Usage = func() {
		fmt.Fprint(os.Stderr, usage)
		flag.PrintDefaults()
	}
	members := flag.String("members", "localhost:7000", "addresses of some members, with commas between them")
	limit := flag.Duration("timeout", time.Minute, "how long to try")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), *limit)
	defer cancel()
	switch err := run(ctx, strings.Split(*members, ","), flag.Args()); {
	case errors.Is(err, errUsage):
		flag.Usage()
		os.Exit(2)
	case err != nil:
		fmt.Fprintln(os.Stderr, "schedctl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, members, args []string) error {
	if len(args) == 2 && args[0] == "bootstrap" {
		return bootstrap(ctx, args[1])
	}
	if len(args) == 2 && slices.Contains([]string{"submit", "get", "cancel"}, args[0]) || len(args) == 3 && args[0] == "submit" {
		return workflow(ctx, members, args[0], args[1:])
	}
	if len(args) == 1 && args[0] == "list" {
		return list(ctx, members, "")
	}
	if len(args) == 2 && args[0] == "list" {
		return list(ctx, members, client.WorkflowState(args[1]))
	}
	if len(args) >= 3 && args[0] == "cert" {
		return certs.Create(args[1], args[2], args[3:]...)
	}
	cluster, err := dial(members)
	if err != nil {
		return err
	}
	defer cluster.Close() //nolint:errcheck // every answer has arrived
	o := operator{cluster}
	switch {
	case len(args) == 1 && args[0] == "transfer":
		return o.transfer(ctx)
	case len(args) == 1 && args[0] == "upgrade":
		return o.upgrade(ctx)
	case len(args) == 2 && args[0] == "member" && args[1] == "list":
		return o.list(ctx)
	case len(args) == 3 && args[0] == "member" && args[1] == "add":
		_, err := o.add(ctx, args[2])
		return err
	case len(args) == 3 && args[0] == "member" && args[1] == "promote":
		return withID(args[2], func(id uint64) error { return o.promote(ctx, id) })
	case len(args) == 3 && args[0] == "member" && args[1] == "remove":
		return withID(args[2], func(id uint64) error { return o.remove(ctx, id) })
	case len(args) == 4 && args[0] == "member" && args[1] == "replace":
		return withID(args[2], func(id uint64) error { return o.replace(ctx, id, args[3]) })
	default:
		return errUsage
	}
}

func dial(members []string) (*rpc.Cluster, error) {
	credentials, err := certs.Load(*certificates)
	if err != nil {
		return nil, err
	}
	return rpc.Dial(members, credentials)
}

func newClient(members []string) (*client.Client, error) {
	if *certificates == "" {
		return client.New(members...)
	}
	return client.NewWithTLS(*certificates, members...)
}

func withID(text string, f func(uint64) error) error {
	id, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return err
	}
	return f(id)
}

func callAddress[T any](ctx context.Context, address string, request func(context.Context, schedulerv1.OperatorServiceClient) (T, error)) (T, error) {
	c, err := dial([]string{address})
	if err != nil {
		var none T
		return none, err
	}
	defer c.Close() //nolint:errcheck // the answer has arrived
	return rpc.Call(ctx, c, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (T, error) {
		return request(ctx, schedulerv1.NewOperatorServiceClient(m))
	})
}

// describe asks the process at an address about itself.
func describe(ctx context.Context, address string) (*schedulerv1.GetMemberResponse, error) {
	return callAddress(ctx, address, func(ctx context.Context, c schedulerv1.OperatorServiceClient) (*schedulerv1.GetMemberResponse, error) {
		return c.GetMember(ctx, &schedulerv1.GetMemberRequest{})
	})
}

func bootstrap(ctx context.Context, address string) error {
	_, err := callAddress(ctx, address, func(ctx context.Context, c schedulerv1.OperatorServiceClient) (*schedulerv1.BootstrapResponse, error) {
		return c.Bootstrap(ctx, &schedulerv1.BootstrapRequest{})
	})
	if status.Code(err) != codes.FailedPrecondition {
		return err
	}
	if m, askErr := describe(ctx, address); askErr == nil && m.GetCluster() == m.GetId() {
		return nil // An earlier copy of the request has worked.
	}
	return err
}

type operator struct {
	cluster *rpc.Cluster
}

func (o operator) leader(ctx context.Context) (*schedulerv1.GetMemberResponse, error) {
	return rpc.Call(ctx, o.cluster, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.GetMemberResponse, error) {
		r, err := schedulerv1.NewOperatorServiceClient(m).GetMember(ctx, &schedulerv1.GetMemberRequest{})
		if err == nil && !r.GetLeading() {
			return nil, status.Error(codes.Unavailable, "no leader found")
		}
		return r, err
	})
}

// change is done if the leader refuses it but already has what it asks for: then an earlier copy
// of the request has worked, or an earlier run of schedctl.
func (o operator) change(ctx context.Context, request func(context.Context, schedulerv1.OperatorServiceClient) error, reached func([]*schedulerv1.Member) bool) error {
	_, err := rpc.Call(ctx, o.cluster, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (struct{}, error) {
		return struct{}{}, request(ctx, schedulerv1.NewOperatorServiceClient(m))
	})
	if status.Code(err) != codes.FailedPrecondition {
		return err
	}
	l, listErr := o.leader(ctx)
	if listErr == nil && reached(l.GetMembers()) {
		return nil
	}
	return err
}

func find(members []*schedulerv1.Member, id uint64) *schedulerv1.Member {
	for _, m := range members {
		if m.GetId() == id {
			return m
		}
	}
	return nil
}

// candidate returns the ID of a process that can join.
func (o operator) candidate(ctx context.Context, address string) (id uint64, err error) {
	m, err := describe(ctx, address)
	if err != nil {
		return 0, fmt.Errorf("asking %s for its ID: %w", address, err)
	}
	l, err := o.leader(ctx)
	if err != nil {
		return 0, err
	}
	if m.GetCluster() != 0 && m.GetCluster() != l.GetCluster() {
		return 0, fmt.Errorf("%s belongs to another cluster; only a new data directory can join this one", address)
	}
	return m.GetId(), nil
}

func (o operator) add(ctx context.Context, address string) (id uint64, err error) {
	id, err = o.candidate(ctx, address)
	if err != nil {
		return 0, err
	}
	err = o.change(ctx, func(ctx context.Context, c schedulerv1.OperatorServiceClient) error {
		_, err := c.AddMember(ctx, &schedulerv1.AddMemberRequest{Id: id, Address: address})
		return err
	}, func(members []*schedulerv1.Member) bool { return find(members, id) != nil })
	if err == nil {
		fmt.Printf("member %d is a learner\n", id)
	}
	return id, err
}

func (o operator) promote(ctx context.Context, id uint64) error {
	return o.change(ctx, func(ctx context.Context, c schedulerv1.OperatorServiceClient) error {
		_, err := c.PromoteMember(ctx, &schedulerv1.PromoteMemberRequest{Id: id})
		return err
	}, func(members []*schedulerv1.Member) bool {
		m := find(members, id)
		return m != nil && !m.GetLearner()
	})
}

func (o operator) remove(ctx context.Context, id uint64) error {
	l, err := o.leader(ctx)
	if err != nil {
		return err
	}
	if find(l.GetMembers(), id) == nil {
		return fmt.Errorf("no member has the ID %d", id)
	}
	return o.change(ctx, func(ctx context.Context, c schedulerv1.OperatorServiceClient) error {
		_, err := c.RemoveMember(ctx, &schedulerv1.RemoveMemberRequest{Id: id})
		return err
	}, func(members []*schedulerv1.Member) bool { return find(members, id) == nil })
}

func (o operator) replace(ctx context.Context, old uint64, address string) error {
	next, err := o.candidate(ctx, address)
	if err != nil {
		return err
	}
	if next == old {
		return fmt.Errorf("%s still has the data of member %d; delete its volume first", address, old)
	}
	l, err := o.leader(ctx)
	if err != nil {
		return err
	}
	if find(l.GetMembers(), old) == nil {
		return fmt.Errorf("no member has the ID %d; if it has been removed already, go on with: member add %s, member promote %d", old, address, next)
	}
	if m := find(l.GetMembers(), next); m != nil && !m.GetLearner() {
		return fmt.Errorf("%s is a voter already, so the cluster would only lose a member", address)
	}
	if err := o.remove(ctx, old); err != nil {
		return err
	}
	id, err := o.add(ctx, address)
	if err != nil {
		return err
	}
	return o.promote(ctx, id)
}

func (o operator) transfer(ctx context.Context) error {
	_, err := rpc.Call(ctx, o.cluster, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.TransferLeadershipResponse, error) {
		return schedulerv1.NewOperatorServiceClient(m).TransferLeadership(ctx, &schedulerv1.TransferLeadershipRequest{})
	})
	return err
}

func (o operator) upgrade(ctx context.Context) error {
	r, err := rpc.Call(ctx, o.cluster, rpc.RequestTime, func(ctx context.Context, m *grpc.ClientConn) (*schedulerv1.UpgradeResponse, error) {
		r, err := schedulerv1.NewOperatorServiceClient(m).Upgrade(ctx, &schedulerv1.UpgradeRequest{})
		if status.Code(err) == codes.Unimplemented {
			err = status.Error(codes.FailedPrecondition, "a member runs an older build")
		}
		return r, err
	})
	if err != nil {
		return err
	}
	fmt.Printf("the cluster runs version %d\n", r.GetVersion())
	return nil
}

func (o operator) list(ctx context.Context) error {
	l, err := o.leader(ctx)
	if err != nil {
		return err
	}
	rows := []string{"ID\tADDRESS\tROLE"}
	for _, m := range l.GetMembers() {
		role := "voter"
		if m.GetLearner() {
			role = "learner"
		}
		if m.GetId() == l.GetId() {
			role = "leader"
		}
		rows = append(rows, fmt.Sprintf("%d\t%s\t%s", m.GetId(), m.GetAddress(), role))
	}
	return printTable(rows)
}

func printTable(rows []string) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	for _, r := range rows {
		if _, err := fmt.Fprintln(w, r); err != nil {
			return err
		}
	}
	return w.Flush()
}

type taskJSON struct {
	Type           string `json:"type"`
	Payload        string `json:"payload"`
	Dependencies   []int  `json:"dependencies"`
	MaxAttempts    int    `json:"max_attempts"`     // 3 if missing
	MaxResultBytes int    `json:"max_result_bytes"` // 1024 if missing
}

func workflow(ctx context.Context, members []string, command string, args []string) error {
	c, err := newClient(members)
	if err != nil {
		return err
	}
	defer c.Close() //nolint:errcheck // every answer has arrived
	if command == "get" {
		return withID(args[0], func(id uint64) error { return show(ctx, c, id) })
	}
	s, err := c.OpenSession(ctx)
	if err != nil {
		return err
	}
	defer s.Close(ctx) //nolint:errcheck // otherwise it expires
	if command == "cancel" {
		return withID(args[0], func(id uint64) error { return s.Cancel(ctx, id) })
	}
	tasks, err := readTasks(args[0])
	if err != nil {
		return err
	}
	var id uint64
	if len(args) == 2 {
		id, err = s.SubmitWithKey(ctx, args[1], tasks)
	} else {
		id, err = s.Submit(ctx, tasks)
	}
	if err != nil {
		return err
	}
	fmt.Println(id)
	return nil
}

func readTasks(file string) (tasks []client.Task, err error) {
	in := os.Stdin
	if file != "-" {
		if in, err = os.Open(file); err != nil {
			return nil, err
		}
		defer in.Close() //nolint:errcheck // it was only read
	}
	data, err := io.ReadAll(in)
	if err != nil {
		return nil, err
	}
	var specs []taskJSON
	if err := json.Unmarshal(data, &specs); err != nil {
		return nil, err
	}
	for _, t := range specs {
		if t.MaxAttempts == 0 {
			t.MaxAttempts = 3
		}
		if t.MaxResultBytes == 0 {
			t.MaxResultBytes = 1024
		}
		tasks = append(tasks, client.Task{
			Type: t.Type, Payload: []byte(t.Payload), Dependencies: t.Dependencies, MaxAttempts: t.MaxAttempts, MaxResultBytes: t.MaxResultBytes,
		})
	}
	return tasks, nil
}

func show(ctx context.Context, c *client.Client, id uint64) error {
	workflow, err := c.Workflow(ctx, id)
	if err != nil {
		return err
	}
	fmt.Println(workflow.State)
	rows := []string{"TASK\tTYPE\tSTATE\tATTEMPTS\tTOKEN\tRESULT"}
	for i, t := range workflow.Tasks {
		rows = append(rows, fmt.Sprintf("%d\t%s\t%s\t%d\t%d\t%q", i, t.Type, t.State, t.Attempts, t.Token, t.Result))
	}
	return printTable(rows)
}

func list(ctx context.Context, members []string, state client.WorkflowState) error {
	c, err := newClient(members)
	if err != nil {
		return err
	}
	defer c.Close() //nolint:errcheck // every answer has arrived
	rows := []string{"ID\tSTATE\tKEY"}
	for w, err := range c.Workflows(ctx, state) {
		if err != nil {
			return err
		}
		rows = append(rows, fmt.Sprintf("%d\t%s\t%s", w.ID, w.State, w.Key))
	}
	return printTable(rows)
}
