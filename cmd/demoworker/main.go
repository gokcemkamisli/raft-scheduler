// Command demoworker runs the tasks of the demo.
package main

import (
	"bytes"
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/worker"
)

func main() {
	members := flag.String("members", "", "addresses of some members, with commas between them")
	tls := flag.String("tls", "", "directory with ca.crt, tls.crt and tls.key, or nothing for plain connections")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := worker.Run(ctx, worker.Config{
		Addresses: strings.Split(*members, ","), TLS: *tls, Slots: 4, Log: slog.Default(),
		Handlers: map[string]worker.Handler{"join": join, "sleep": sleep},
	})
	if err != nil {
		slog.Error("worker stops", "error", err)
		os.Exit(1)
	}
}

// join appends its payload to the results of its dependencies.
func join(_ context.Context, t worker.Task) ([]byte, error) {
	return bytes.Join(append(t.Inputs, t.Payload), []byte("+")), nil
}

// sleep ignores the end of its context, like a handler that is stuck.
func sleep(_ context.Context, t worker.Task) ([]byte, error) {
	d, err := time.ParseDuration(string(t.Payload))
	if err != nil {
		return nil, err
	}
	slog.Info("sleep begins", "workflow", t.Workflow, "token", t.Token)
	time.Sleep(d)
	slog.Info("sleep ends", "workflow", t.Workflow, "token", t.Token)
	name, err := os.Hostname()
	return []byte(name), err
}
