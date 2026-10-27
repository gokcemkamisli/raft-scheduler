package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gokcemkamisli/raft-scheduler/client"
	"github.com/gokcemkamisli/raft-scheduler/worker"
)

// times are durations in the order in which they were measured.
type times struct {
	mu  sync.Mutex
	all []time.Duration
}

func (t *times) add(d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.all = append(t.all, d)
}

func (t *times) report(b *testing.B, name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.all) == 0 {
		b.Fatalf("no %s was measured", name)
	}
	sorted := slices.Sorted(slices.Values(t.all))
	for _, p := range []int{50, 99, 100} {
		b.ReportMetric(float64(sorted[(len(sorted)-1)*p/100].Microseconds())/1000, fmt.Sprintf("ms-%s-p%d", name, p))
	}
}

func openSessions(b *testing.B, c cluster, n int) (sessions []*client.Session) {
	b.Helper()
	api, err := client.New(c.addresses()...)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { api.Close() }) //nolint:errcheck // every answer has arrived
	sessions = make([]*client.Session, n)
	var opening sync.WaitGroup
	for i := range sessions {
		opening.Go(func() {
			var err error
			if sessions[i], err = api.OpenSession(b.Context()); err != nil {
				b.Error(err)
			}
		})
	}
	opening.Wait()
	return sessions
}

// BenchmarkLoad submits workflows of one task at a fixed rate, whether or not earlier ones have
// been answered. All times count from the moment at which a submission was due.
func BenchmarkLoad(b *testing.B) {
	const length = 8 * time.Second
	for _, rate := range []int{100, 1000, 4000, 8000} {
		b.Run(fmt.Sprintf("rate=%d", rate), func(b *testing.B) {
			c := newCluster(b, 3, "-retention", "5s")
			sessions := openSessions(b, c, 500)
			var accepted, started times
			begun := time.Now()
			handle := func(_ context.Context, t worker.Task) ([]byte, error) {
				started.add(time.Since(begun) - time.Duration(binary.BigEndian.Uint64(t.Payload)))
				return nil, nil
			}
			ctx, stop := context.WithCancel(b.Context())
			var workers, clients sync.WaitGroup
			workers.Go(func() {
				if err := worker.Run(ctx, worker.Config{Addresses: c.addresses(), Slots: 1000, Handlers: map[string]worker.Handler{"a": handle}}); err != nil {
					b.Error(err)
				}
			})
			time.Sleep(time.Second) // The workers open their sessions.

			due := make(chan time.Duration, int(length.Seconds())*rate)
			begun = time.Now()
			for _, s := range sessions {
				clients.Go(func() {
					for at := range due {
						payload := binary.BigEndian.AppendUint64(nil, uint64(at)) //nolint:gosec // it is positive
						if _, err := s.Submit(b.Context(), []client.Task{{Type: "a", Payload: payload, MaxAttempts: 3}}); err != nil {
							b.Error(err)
							return
						}
						accepted.add(time.Since(begun) - at)
					}
				})
			}
			for i := range cap(due) {
				at := time.Duration(i) * time.Second / time.Duration(rate)
				time.Sleep(at - time.Since(begun))
				due <- at
			}
			close(due)
			clients.Wait()
			b.ReportMetric(float64(cap(due))/time.Since(begun).Seconds(), "workflows/s")
			time.Sleep(time.Second)
			stop()
			workers.Wait()
			accepted.report(b, "accepted")
			started.report(b, "started")
			b.ReportMetric(0, "ns/op")
		})
	}
}

// BenchmarkFailover measures from the end of the leader until the next one has accepted a
// workflow, with the default timing.
func BenchmarkFailover(b *testing.B) {
	c := newCluster(b, 3)
	s := openSessions(b, c, 1)[0]
	var failover times
	term := uint64(0)
	for range 20 {
		leader, now := c.leader(b, term)
		term = now
		time.Sleep(time.Second) // The member that was killed before catches up.
		begun := time.Now()
		leader.kill(b)
		if _, err := s.Submit(b.Context(), []client.Task{{Type: "a", MaxAttempts: 1}}); err != nil {
			b.Fatal(err)
		}
		failover.add(time.Since(begun))
		leader.start(b)
	}
	b.Log(failover.all)
	failover.report(b, "failover")
	b.ReportMetric(0, "ns/op")
}
