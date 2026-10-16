package session

import (
	"fmt"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// journal is a service that remembers all its commands.
type journal struct{ commands []byte }

func (j *journal) Apply(index uint64, command []byte) []byte {
	j.commands = append(j.commands, command...)
	return fmt.Appendf(nil, "%s at %d", command, index)
}
func (j *journal) Snapshot() []byte     { return slices.Clone(j.commands) }
func (j *journal) Restore(state []byte) { j.commands = slices.Clone(state) }

// step is a request with the answer it must get.
type step struct {
	index   uint64
	request []byte
	want    Answer
}

func run(t *testing.T, s *Sessions, steps []step) {
	t.Helper()
	for _, st := range steps {
		got := DecodeAnswer(s.Apply(st.index, st.request))
		if diff := cmp.Diff(st.want, got, cmpopts.EquateEmpty()); diff != "" {
			t.Errorf("answer to entry %d (-want +got):\n%s", st.index, diff)
		}
	}
}

func done(session uint64, result string) Answer {
	return Answer{Status: Done, Session: session, Result: []byte(result)}
}

func TestCommandRunsOnce(t *testing.T) {
	tests := []struct {
		name  string
		steps []step // after sessions 2 and 3 have been opened
		want  string // the commands that ran
	}{
		{"new commands", []step{
			{4, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{5, Command(2, 2, []byte("b")), done(2, "b at 5")},
		}, "ab"},
		{"a retry gets the first result", []step{
			{4, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{5, Command(2, 1, []byte("a")), done(2, "a at 4")},
		}, "a"},
		{"a late copy of an earlier command", []step{
			{4, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{5, Command(2, 2, []byte("b")), done(2, "b at 5")},
			{6, Command(2, 1, []byte("a")), Answer{Status: Superseded, Session: 2}},
			{7, Command(2, 2, []byte("b")), done(2, "b at 5")},
		}, "ab"},
		{"an abandoned command that arrives after its successor", []step{
			{4, Command(2, 2, []byte("b")), done(2, "b at 4")},
			{5, Command(2, 1, []byte("a")), Answer{Status: Superseded, Session: 2}},
		}, "b"},
		{"sessions count separately", []step{
			{4, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{5, Command(3, 1, []byte("b")), done(3, "b at 5")},
		}, "ab"},
		{"a closed session", []step{
			{4, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{5, Close(2), done(2, "")},
			{6, Command(2, 1, []byte("a")), Answer{Status: Expired, Session: 2}},
			{7, Command(2, 2, []byte("b")), Answer{Status: Expired, Session: 2}},
			{8, Close(2), Answer{Status: Expired, Session: 2}},
		}, "a"},
		{"an unknown session", []step{
			{4, Command(9, 1, []byte("a")), Answer{Status: Expired, Session: 9}},
		}, ""},
		{"malformed requests", []step{
			{4, Command(2, 0, []byte("a")), Answer{Status: Malformed, Session: 2}},
			{5, encode(99, 2, 1, []byte("a")), Answer{Status: Malformed, Session: 2}},
			{6, []byte("short"), Answer{Status: Malformed}},
			{7, nil, Answer{Status: Malformed}},
		}, ""},
	}
	for _, tt := range tests {
		// A restart from a snapshot between any two steps must not make a difference.
		for restart := range len(tt.steps) + 1 {
			t.Run(fmt.Sprintf("%s/restart after %d", tt.name, restart), func(t *testing.T) {
				j := &journal{}
				s := New(j)
				run(t, s, []step{{2, Open(), done(2, "")}, {3, Open(), done(3, "")}})
				run(t, s, tt.steps[:restart])
				state := s.Snapshot()
				j = &journal{}
				s = New(j)
				run(t, s, []step{{99, Open(), done(99, "")}}) // Restore must remove this one.
				s.Restore(state)
				if diff := cmp.Diff(state, s.Snapshot()); diff != "" {
					t.Errorf("snapshot after the restart (-want +got):\n%s", diff)
				}
				run(t, s, tt.steps[restart:])
				if got := string(j.commands); got != tt.want {
					t.Errorf("commands that ran = %q, want %q", got, tt.want)
				}
			})
		}
	}
}

func FuzzApplyNeverPanics(f *testing.F) {
	for _, request := range [][]byte{Open(), Close(2), Command(2, 1, []byte("a"))} {
		f.Add(request)
	}
	f.Fuzz(func(t *testing.T, request []byte) {
		s := New(&journal{})
		s.Apply(2, Open())
		if a := DecodeAnswer(s.Apply(3, request)); a.Status < Done || a.Status > Malformed {
			t.Errorf("status = %d", a.Status)
		}
	})
}
