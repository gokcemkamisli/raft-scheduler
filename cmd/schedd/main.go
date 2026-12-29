// Command schedd runs one member of a cluster.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/internal/sched"
	"github.com/gokcemkamisli/raft-scheduler/internal/server"
	"github.com/gokcemkamisli/raft-scheduler/internal/session"
)

func main() {
	if err := run(); err != nil {
		slog.Error("schedd stops", "error", err)
		os.Exit(1)
	}
}

func run() error {
	c := server.Config{Scheduler: sched.DefaultSettings(), Sessions: session.DefaultSettings(), Log: slog.Default()}
	listen := flag.String("listen", ":7000", "address to listen at")
	metrics := flag.String("metrics", "", "address to serve /metrics and /ready at, always without TLS, or nothing")
	flag.StringVar(&c.Dir, "data", "", "existing directory of this member, which no other member may ever use")
	flag.StringVar(&c.Address, "address", "", "address at which the other members reach this one")
	flag.StringVar(&c.TLS, "tls", "", "directory with ca.crt, tls.crt and tls.key, or nothing for plain connections; the same choice on every member")
	flag.DurationVar(&c.Timing.ElectionTimeout, "election-timeout", time.Second, "the same on every member")
	flag.DurationVar(&c.Timing.HeartbeatInterval, "heartbeat", 100*time.Millisecond, "the same on every member")
	flag.DurationVar(&c.PollTime, "poll", 30*time.Second, "how long a claim waits for a task")
	flag.DurationVar(&c.Scheduler.LeaseDuration, "lease", c.Scheduler.LeaseDuration, "for a new cluster only")
	flag.DurationVar(&c.Scheduler.Retention, "retention", c.Scheduler.Retention, "of finished workflows, for a new cluster only")
	flag.DurationVar(&c.Sessions.Timeout, "session-timeout", c.Sessions.Timeout, "for a new cluster only")
	flag.Parse()
	if c.Dir == "" || c.Address == "" || flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "-data and -address are required, other arguments (%q) are not allowed\n", flag.Args())
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := server.New(c)
	if err != nil {
		return err
	}
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	if *metrics != "" {
		h := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: time.Second}
		l, err := net.Listen("tcp", *metrics)
		if err != nil {
			return err
		}
		go func() { slog.Error("no more metrics", "error", h.Serve(l)) }()
	}
	return s.Run(ctx, l)
}
