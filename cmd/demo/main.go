// Command demo runs a cluster on local Kubernetes, breaks it and checks what it promises.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	cluster = "raft-scheduler-demo"
	node    = cluster + "-control-plane"
	image   = "raft-scheduler:demo"
	members = "schedd-0.schedd:7000,schedd-1.schedd:7000,schedd-2.schedd:7000,schedd-3.schedd:7000,schedd-4.schedd:7000"
)

func main() {
	begun := time.Now()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "\nThe demo failed:", err)
		os.Exit(1)
	}
	fmt.Printf("\nEvery check passed, in %v.\n", time.Since(begun).Round(time.Second))
}

// demo never uses the kubectl configuration of the user, which may point to a real cluster.
type demo struct {
	kubeconfig string
	workers    []string // names of the pods
}

func run() (err error) {
	dir, err := os.MkdirTemp("", cluster)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	d := &demo{kubeconfig: filepath.Join(dir, "kubeconfig")}

	step("Build the image and start Kubernetes")
	if _, err := command("", "docker", "build", "-q", "-t", image, "."); err != nil {
		return err
	}
	if _, err := command("", "kind", "create", "cluster", "--name", cluster, "--kubeconfig", d.kubeconfig, "--wait", "60s"); err != nil {
		return err
	}
	defer func() {
		_, deleted := command("", "kind", "delete", "cluster", "--name", cluster, "--kubeconfig", d.kubeconfig)
		err = errors.Join(err, deleted)
	}()
	if _, err := command("", "kind", "load", "docker-image", image, "--name", cluster); err != nil {
		return err
	}
	for _, s := range []func() error{d.startCluster, d.killLeader, d.partitionWorker, d.restartAll} {
		if err := s(); err != nil {
			return err
		}
	}
	return nil
}

func step(name string) { fmt.Printf("\n%s\n", name) }

func checked(format string, a ...any) { fmt.Printf("  ok: "+format+"\n", a...) }

func command(stdin, name string, args ...string) (string, error) {
	c := exec.Command(name, args...)
	c.Stdin = strings.NewReader(stdin)
	var stderr bytes.Buffer
	c.Stderr = &stderr
	out, err := c.Output()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, &stderr)
	}
	return strings.TrimSpace(string(out)), nil
}

func (d *demo) kubectl(args ...string) (string, error) {
	return command("", "kubectl", append([]string{"--kubeconfig", d.kubeconfig}, args...)...)
}

// schedctl runs inside a pod.
func (d *demo) schedctl(pod, stdin string, args ...string) (string, error) {
	all := append([]string{"--kubeconfig", d.kubeconfig, "exec", "-i", pod, "--", "/bin/schedctl", "-members", members}, args...)
	return command(stdin, "kubectl", all...)
}

func wait(what string, limit time.Duration, condition func() (bool, error)) error {
	var err error
	for deadline := time.Now().Add(limit); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		var ok bool
		if ok, err = condition(); ok {
			return nil
		}
	}
	return errors.Join(fmt.Errorf("waited %v for %s", limit, what), err)
}

func (d *demo) startCluster() error {
	step("Start five members and three workers")
	if _, err := d.kubectl("apply", "-f", "deploy/"); err != nil {
		return err
	}
	if _, err := d.kubectl("rollout", "status", "deployment/worker", "--timeout=60s"); err != nil {
		return err
	}
	pods, err := d.kubectl("get", "pods", "-l", "app=worker", "-o", "jsonpath={.items[*].metadata.name}")
	if err != nil {
		return err
	}
	d.workers = strings.Fields(pods)
	if err := wait("the first member", time.Minute, func() (bool, error) {
		_, err := d.schedctl(d.workers[0], "", "-timeout", "5s", "bootstrap", "schedd-0.schedd:7000")
		return err == nil, err
	}); err != nil {
		return err
	}
	for i := 1; i < 5; i++ {
		out, err := d.schedctl(d.workers[0], "", "member", "add", fmt.Sprintf("schedd-%d.schedd:7000", i))
		if err != nil {
			return err
		}
		if _, err := d.schedctl(d.workers[0], "", "member", "promote", regexp.MustCompile(`\d+`).FindString(out)); err != nil {
			return err
		}
	}
	if _, err := d.kubectl("rollout", "status", "statefulset/schedd", "--timeout=60s"); err != nil {
		return err
	}
	_, voters, err := d.leader()
	if err != nil || voters != 5 {
		return errors.Join(fmt.Errorf("the cluster has %d voters", voters), err)
	}
	checked("five voters, one of them leads")
	return nil
}

// leader returns the pod that leads and the number of voters.
func (d *demo) leader() (pod string, voters int, err error) {
	out, err := d.schedctl(d.workers[0], "", "member", "list")
	if err != nil {
		return "", 0, err
	}
	for _, line := range strings.Split(out, "\n")[1:] {
		fields := strings.Fields(line)
		if fields[2] == "leader" {
			pod, _, _ = strings.Cut(fields[1], ".")
		}
		if fields[2] != "learner" {
			voters++
		}
	}
	return pod, voters, nil
}

// submit returns the workflows that the cluster has acknowledged. Each of them joins three words.
func (d *demo) submit() (id string, err error) {
	const tasks = `[{"type": "join", "payload": "a"}, {"type": "join", "payload": "b", "dependencies": [0]}, {"type": "join", "payload": "c", "dependencies": [1]}]`
	return d.schedctl(d.workers[0], tasks, "submit", "-")
}

// submitDuring submits workflows until change has returned.
func (d *demo) submitDuring(change func() error) (ids []string, err error) {
	changed := make(chan error, 1)
	go func() { changed <- change() }()
	for {
		id, err := d.submit()
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
		select {
		case err := <-changed:
			return ids, err
		default:
		}
	}
}

func (d *demo) succeeded(ids []string) error {
	for _, id := range ids {
		if err := wait("workflow "+id, 30*time.Second, func() (bool, error) {
			out, err := d.schedctl(d.workers[0], "", "get", id)
			return strings.HasPrefix(out, "succeeded") && strings.Contains(out, `"a+b+c"`), err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (d *demo) killLeader() error {
	step("Kill the leader while workflows are submitted")
	leader, _, err := d.leader()
	if err != nil {
		return err
	}
	var next string
	ids, err := d.submitDuring(func() error {
		time.Sleep(2 * time.Second)
		// Deleting the pod would let the leader hand over first.
		if _, err := command("", "docker", "exec", node, "pkill", "-9", "-f", "address="+leader+".schedd"); err != nil {
			return err
		}
		if err := wait("the next leader", time.Minute, func() (ok bool, err error) {
			next, _, err = d.leader()
			return next != "" && next != leader, err
		}); err != nil {
			return err
		}
		return wait(leader+" to restart after SIGKILL", time.Minute, func() (bool, error) {
			out, err := d.kubectl("get", "pod", leader, "-o", "jsonpath={.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount} {.status.containerStatuses[0].lastState.terminated.exitCode}")
			return out == "true 1 137", err
		})
	})
	if err != nil {
		return err
	}
	checked("%s was killed with SIGKILL, %s leads", leader, next)
	if err := d.succeeded(ids); err != nil {
		return err
	}
	checked("all %d acknowledged workflows succeeded with the right result", len(ids))
	return nil
}

func (d *demo) partitionWorker() error {
	step("Cut a worker off until its task runs elsewhere")
	id, err := d.schedctl(d.workers[0], `[{"type": "sleep", "payload": "15s"}]`, "submit", "-")
	if err != nil {
		return err
	}
	var lost string
	if err := wait("a worker to begin", 30*time.Second, func() (bool, error) {
		holders, err := d.logging("sleep begins", id)
		if len(holders) > 0 {
			lost = holders[0]
		}
		return lost != "", err
	}); err != nil {
		return err
	}
	other := d.workers[(slices.Index(d.workers, lost)+1)%len(d.workers)]
	reaches := func(pod string) bool {
		_, err := d.schedctl(pod, "", "-timeout", "2s", "member", "list")
		return err == nil
	}
	if !reaches(lost) {
		return errors.New("the worker did not reach the cluster before the partition")
	}
	ip, err := d.kubectl("get", "pod", lost, "-o", "jsonpath={.status.podIP}")
	if err != nil {
		return err
	}
	if err := partition("-I", ip); err != nil {
		return err
	}
	if reaches(lost) || !reaches(other) {
		return errors.New("the partition does not cut off exactly one worker")
	}
	checked("%s holds the task and reaches no member, %s still does", lost, other)

	if err := wait("another worker to begin", 30*time.Second, func() (bool, error) {
		holders, err := d.logging("sleep begins", id)
		return len(holders) == 2, err
	}); err != nil {
		return err
	}
	checked("the lease expired and another worker runs the task")
	if err := partition("-D", ip); err != nil {
		return err
	}
	if err := wait("the late result", time.Minute, func() (bool, error) {
		refused, err := d.logging("result not accepted", id)
		return slices.Equal(refused, []string{lost}), err
	}); err != nil {
		return err
	}
	checked("%s is back, and its late result was refused", lost)
	var out string
	if err := wait("the workflow", time.Minute, func() (bool, error) {
		out, err = d.schedctl(other, "", "get", id)
		return strings.HasPrefix(out, "succeeded"), err
	}); err != nil {
		return err
	}
	if strings.Contains(out, lost) {
		return fmt.Errorf("the workflow has the result of %s:\n%s", lost, out)
	}
	checked("the workflow has the result of the other worker")
	return nil
}

// partition adds or removes rules on the Kubernetes node that drop every packet of a pod.
func partition(action, ip string) error {
	for _, direction := range []string{"-s", "-d"} {
		if _, err := command("", "docker", "exec", node, "iptables", action, "FORWARD", direction, ip, "-j", "DROP"); err != nil {
			return err
		}
	}
	return nil
}

// logging returns the workers that have logged a message about a workflow.
func (d *demo) logging(message, workflow string) (pods []string, err error) {
	for _, w := range d.workers {
		out, err := d.kubectl("logs", w)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(strings.Split(out, "\n"), func(line string) bool {
			return strings.Contains(line, message) && strings.Contains(line, "workflow="+workflow+" ")
		}) {
			pods = append(pods, w)
		}
	}
	return pods, nil
}

func (d *demo) restartAll() error {
	step("Restart every member, one after the other")
	ids, err := d.submitDuring(func() error {
		if _, err := d.kubectl("rollout", "restart", "statefulset/schedd"); err != nil {
			return err
		}
		_, err := d.kubectl("rollout", "status", "statefulset/schedd", "--timeout=180s")
		return err
	})
	if err != nil {
		return err
	}
	if err := d.succeeded(ids); err != nil {
		return err
	}
	checked("the cluster accepted and finished %d workflows meanwhile", len(ids))
	return nil
}
