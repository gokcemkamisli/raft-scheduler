package session

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

func small() Settings { return Settings{Clients: 2, Workers: 1, Timeout: time.Minute} }

// journal is a service that remembers all its commands. The command "none" finds nothing.
type journal struct{ commands []byte }

func (j *journal) Apply(index uint64, command []byte) []byte {
	if string(command) == "none" {
		return nil
	}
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
		{"a command that finds nothing can run again", []step{
			{4, Command(2, 1, []byte("none")), done(2, "")},
			{5, Command(2, 1, []byte("a")), done(2, "a at 5")},
			{6, Command(2, 1, []byte("a")), done(2, "a at 5")},
			{7, Command(2, 2, []byte("none")), done(2, "")},
			{8, Command(2, 1, []byte("a")), Answer{Status: Superseded, Session: 2}},
		}, "a"},
		{"an idle session", []step{
			{4, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{5, Expire(Timer{2, 2}), Answer{Status: Superseded, Session: 2}}, // before the command
			{6, Command(2, 1, []byte("a")), done(2, "a at 4")},
			{7, Expire(Timer{2, 4}), done(2, "")}, // A retry is no activity.
			{8, Command(2, 1, []byte("a")), Answer{Status: Expired, Session: 2}},
			{9, Expire(Timer{2, 4}), Answer{Status: Expired, Session: 2}},
		}, "a"},
		{"clients and workers have places of their own", []step{
			{4, Open(Client), Answer{Status: Full}},
			{5, Open(Worker), done(5, "")},
			{6, Open(Worker), Answer{Status: Full}},
			{7, Close(5), done(5, "")},
			{8, Open(Client), Answer{Status: Full}},
			{9, Expire(Timer{3, 3}), done(3, "")},
			{10, Open(Client), done(10, "")},
			{11, Open(Client), Answer{Status: Full}},
		}, ""},
		{"a command without a session", []step{
			{4, Unnumbered([]byte("a")), done(0, "a at 4")},
			{5, Unnumbered([]byte("a")), done(0, "a at 5")},
		}, "aa"},
		{"an unknown session", []step{
			{4, Command(9, 1, []byte("a")), Answer{Status: Expired, Session: 9}},
		}, ""},
		{"malformed requests", []step{
			{4, Command(2, 0, []byte("a")), Answer{Status: Malformed, Session: 2}},
			{5, encode(99, 2, 1, []byte("a")), Answer{Status: Malformed, Session: 2}},
			{6, []byte("short"), Answer{Status: Malformed}},
			{7, nil, Answer{Status: Malformed}},
			{8, Open(9), Answer{Status: Malformed}},
			{9, encode(KindOpen, 0, 0, nil), Answer{Status: Malformed}},
		}, ""},
	}
	for _, tt := range tests {
		// A restart from a snapshot between any two steps must not make a difference.
		for restart := range len(tt.steps) + 1 {
			t.Run(fmt.Sprintf("%s/restart after %d", tt.name, restart), func(t *testing.T) {
				j := &journal{}
				s := New(small(), j)
				run(t, s, []step{{2, Open(Client), done(2, "")}, {3, Open(Client), done(3, "")}})
				run(t, s, tt.steps[:restart])
				state := s.Snapshot()
				j = &journal{}
				s = New(DefaultSettings(), j)                       // Those in the snapshot count.
				run(t, s, []step{{99, Open(Client), done(99, "")}}) // Restore must remove this one.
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

func TestTimeoutStartsAgainWithEachCommand(t *testing.T) {
	s := New(small(), &journal{})
	want := func(name string, got []Timer, want ...Timer) {
		t.Helper()
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("%s timers (-want +got):\n%s", name, diff)
		}
	}
	s.Apply(2, Open(Client))
	s.Apply(3, Open(Client))
	want("new", s.TakeNew(), Timer{2, 2}, Timer{3, 3})
	s.Apply(4, Command(2, 1, []byte("a")))
	s.Apply(5, Command(2, 1, []byte("a")))
	want("new", s.TakeNew(), Timer{2, 4})
	want("armed", s.Armed(), Timer{2, 4}, Timer{3, 3})
	if _, armed := s.Duration(Timer{2, 2}); armed {
		t.Error("the timeout from before the command is still armed")
	}
	if d, armed := s.Duration(Timer{2, 4}); !armed || d != time.Minute {
		t.Errorf("timeout = %v, %v; want a minute", d, armed)
	}
}

func TestSettledCommandsDoNotRunAgain(t *testing.T) {
	j := &journal{}
	s := New(small(), j)
	run(t, s, []step{
		{2, Open(Client), done(2, "")}, {3, Open(Client), done(3, "")},
		{4, Command(2, 5, []byte("a")), done(2, "a at 4")}, {5, Command(3, 5, []byte("none")), done(3, "")},
	})
	for _, id := range []uint64{2, 3, 9} {
		for seq := uint64(4); seq <= 6; seq++ {
			settled, before := s.Settled(id, seq), len(j.commands)
			copy := &journal{}
			copied := New(small(), copy)
			copied.Restore(s.Snapshot())
			copied.Apply(6, Command(id, seq, []byte("b")))
			if ran := len(copy.commands) > before; ran == settled {
				t.Errorf("settled = %t for command %d of session %d, but ran = %t", settled, seq, id, ran)
			}
		}
	}
}

func FuzzApplyNeverPanics(f *testing.F) {
	for _, request := range [][]byte{Open(Client), Close(2), Command(2, 1, []byte("a")), Expire(Timer{2, 2}), Unnumbered([]byte("a"))} {
		f.Add(request)
	}
	f.Fuzz(func(t *testing.T, request []byte) {
		s := New(small(), &journal{})
		s.Apply(2, Open(Client))
		if a := DecodeAnswer(s.Apply(3, request)); a.Status < Done || a.Status > Malformed || a.Status == Full {
			t.Errorf("status = %d", a.Status)
		}
	})
}
