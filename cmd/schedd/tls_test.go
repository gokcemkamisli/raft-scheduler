package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gokcemkamisli/raft-scheduler/client"
	"github.com/gokcemkamisli/raft-scheduler/internal/certs"
	raftv1 "github.com/gokcemkamisli/raft-scheduler/internal/pb/raft/v1"
	"github.com/gokcemkamisli/raft-scheduler/internal/rpc"
	"github.com/gokcemkamisli/raft-scheduler/worker"
)

func makeCertificate(t *testing.T, authority, dir string, hosts ...string) {
	t.Helper()
	args := append([]string{"cert", authority, dir}, hosts...)
	if out, err := exec.Command(filepath.Join(binaries, "schedctl"), args...).CombinedOutput(); err != nil {
		t.Fatalf("schedctl %v: %v\n%s", args, err, out)
	}
}

func TestCertificateDecidesWhatACallerMayDo(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	in := func(name string) string { return filepath.Join(dir, name) }
	makeCertificate(t, in("authority"), in("member"), "127.0.0.1")
	makeCertificate(t, in("authority"), in("client"))
	makeCertificate(t, in("other authority"), in("stranger"), "127.0.0.1")
	// The stranger trusts the members, so only they can refuse.
	authority, err := os.ReadFile(in("client/ca.crt"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(in("stranger/ca.crt"), authority, 0o600); err != nil {
		t.Fatal(err)
	}
	c := newCluster(t, 3, "-tls", in("member"))
	refused := func(reason string, args ...string) {
		t.Helper()
		if out, err := c.trySchedctl(append([]string{"-timeout", "2s"}, args...)...); err == nil || !strings.Contains(out, reason) {
			t.Errorf("schedctl %v: %v\n%s\nwant %q", args, err, out, reason)
		}
	}

	c.schedctl(t, "-tls", in("client"), "list")
	var refusals sync.WaitGroup
	for _, r := range [][]string{
		{"needs the certificate of a member", "-tls", in("client"), "member", "list"},
		{"needs the certificate of a member", "-tls", in("client"), "bootstrap", c[0].address},
		{"wanted to match localhost", "-tls", in("client"), "-members", strings.Replace(c[0].address, "127.0.0.1", "localhost", 1), "list"},
		{"unknown certificate authority", "-tls", in("stranger"), "list"},
		{"Unavailable", "-tls", "", "list"},
	} {
		refusals.Go(func() { refused(r[0], r[1:]...) })
	}
	refusals.Wait()
	if err := sendRaftMessage(t, in("client"), c[0].address); status.Code(err) != codes.PermissionDenied {
		t.Errorf("a Raft message of a client: %v", err)
	}

	runWorkflow(t, c, in("client"))

	// Running members use the new files.
	makeCertificate(t, in("next authority"), in("member"), "127.0.0.1")
	refused("handshake failed", "-tls", in("client"), "list")
	makeCertificate(t, in("next authority"), in("client"))
	c.schedctl(t, "-tls", in("client"), "list")
	c[1].kill(t)
	c[1].start(t)
	eventually(t, "the others to reach a member that comes back", func() bool { return c[1].status().GetCommitIndex() > 0 })
}

func sendRaftMessage(t *testing.T, certificates, address string) error {
	t.Helper()
	credentials, err := certs.Load(certificates)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := rpc.Connect(address, credentials)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close() //nolint:errcheck // the answer has arrived
	stream, err := raftv1.NewRaftServiceClient(connection).Send(t.Context())
	if err != nil {
		return err
	}
	_, err = stream.CloseAndRecv()
	return err
}

func runWorkflow(t *testing.T, c cluster, certificates string) {
	t.Helper()
	api, err := client.NewWithTLS(certificates, c.addresses()...)
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close() //nolint:errcheck // every answer has arrived
	ctx, stop := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	defer workers.Wait()
	defer stop()
	workers.Go(func() {
		echo := func(_ context.Context, t worker.Task) ([]byte, error) { return t.Payload, nil }
		if err := worker.Run(ctx, worker.Config{Addresses: c.addresses(), TLS: certificates, Slots: 1, Handlers: map[string]worker.Handler{"echo": echo}}); err != nil {
			t.Error(err)
		}
	})
	s, err := api.OpenSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.Submit(t.Context(), []client.Task{{Type: "echo", MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if w := finished(t, api, id); w.State != client.WorkflowSucceeded {
		t.Errorf("the workflow ended as %+v", w)
	}
}
