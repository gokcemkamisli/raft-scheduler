package timer

import (
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

// waits is a source whose timers are armed and disarmed by hand.
type waits struct {
	armed map[string]time.Duration
	begun []string
}

func (w *waits) Armed() []string { return slices.Sorted(maps.Keys(w.armed)) }

func (w *waits) TakeNew() []string {
	begun := w.begun
	w.begun = nil
	return begun
}

func (w *waits) Duration(key string) (time.Duration, bool) {
	d, ok := w.armed[key]
	return d, ok
}

func (w *waits) arm(key string, d time.Duration) {
	w.armed[key] = d
	w.begun = append(w.begun, key)
}

func TestTimerIsDueUntilItIsDisarmed(t *testing.T) {
	w := &waits{armed: map[string]time.Duration{}}
	table := NewTable(w)
	due := func(now time.Duration, want ...string) {
		t.Helper()
		if diff := cmp.Diff(want, table.Due(now, true)); diff != "" {
			t.Fatalf("due at %v (-want +got):\n%s", now, diff)
		}
	}
	due(0)
	w.arm("long", 10*time.Second)
	due(time.Second)
	w.arm("short", 2*time.Second)
	w.arm("disarmed", 2*time.Second)
	due(2 * time.Second)
	delete(w.armed, "disarmed")
	due(4*time.Second - 1)
	due(4*time.Second, "short")
	due(5*time.Second - 1) // It has just been proposed.
	due(5*time.Second, "short")
	delete(w.armed, "short")
	due(11*time.Second, "long")
}

func TestNewLeaderMeasuresFromTheStart(t *testing.T) {
	w := &waits{armed: map[string]time.Duration{}}
	table := NewTable(w)
	w.arm("wait", 10*time.Second)
	for _, step := range []struct {
		now     time.Duration
		leading bool
		want    []string
	}{
		{0, true, nil},
		{9 * time.Second, false, nil}, // It loses its leadership and gets it back.
		{9 * time.Second, true, nil},
		{19*time.Second - 1, true, nil},
		{19 * time.Second, true, []string{"wait"}},
	} {
		if diff := cmp.Diff(step.want, table.Due(step.now, step.leading)); diff != "" {
			t.Errorf("due at %v (-want +got):\n%s", step.now, diff)
		}
	}
}

func TestFollowerKeepsNoTimers(t *testing.T) {
	w := &waits{armed: map[string]time.Duration{}}
	w.arm("a", time.Second)
	NewTable(w).Due(0, false)
	if len(w.begun) != 0 {
		t.Errorf("new timers left in the source: %v", w.begun)
	}
}

func TestTimersAreOnTimeAfterOthersAreForgotten(t *testing.T) {
	w := &waits{armed: map[string]time.Duration{}}
	table := NewTable(w)
	const n = 300
	for i := range n {
		w.arm(strconv.Itoa(i), time.Duration(1+i*7919%n)) // in a mixed order
	}
	table.Due(0, true)
	for i := range n {
		if i%3 > 0 {
			delete(w.armed, strconv.Itoa(i))
		}
	}
	for i := range 2 * n {
		w.arm("new"+strconv.Itoa(i), time.Hour)
	}
	table.Due(0, true)
	for now := time.Duration(1); now <= n; now++ {
		for _, key := range table.Due(now, true) {
			if d := w.armed[key]; d != now {
				t.Fatalf("timer %q of %d is due after %d", key, d, now)
			}
		}
	}
}

func TestDisarmedTimersAreForgotten(t *testing.T) {
	w := &waits{armed: map[string]time.Duration{}}
	table := NewTable(w)
	w.arm("first", time.Hour)
	for i := range 10_000 {
		key := strconv.Itoa(i)
		w.arm(key, time.Hour)
		table.Due(time.Duration(i), true)
		delete(w.armed, key)
	}
	if got := len(table.waiting); got > 200 {
		t.Errorf("the table holds %d timers, although one is armed", got)
	}
	if diff := cmp.Diff([]string{"first"}, table.Due(time.Hour, true)); diff != "" {
		t.Errorf("due after an hour (-want +got):\n%s", diff)
	}
}
