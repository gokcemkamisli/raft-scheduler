package sched

import (
	"bytes"
	"encoding/hex"
	"os"
	"slices"
	"strings"
	"testing"
)

// The file was written by the last build without versions, commit 98d1740: a command and its answer in
// each line, and the snapshot in the last one. Members of both builds form one cluster during an upgrade.
func TestVersion1BehavesLikeItsBuild(t *testing.T) {
	file, err := os.ReadFile("testdata/version-1.txt")
	if err != nil {
		t.Fatal(err)
	}
	decode := func(text string) []byte {
		b, err := hex.DecodeString(text)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	lines := strings.Split(strings.TrimSpace(string(file)), "\n")
	last := len(lines) - 1
	s := New(oldSettings())
	for i, line := range lines[:last] {
		command, answer, _ := strings.Cut(line, " ")
		if got := s.Apply(uint64(i+1), decode(command)); !bytes.Equal(got, decode(answer)) {
			t.Fatalf("command %d (%s) is answered with %x, want %s", i+1, command, got, answer)
		}
	}
	snapshot := decode(lines[last])
	if !bytes.Equal(s.Snapshot(), snapshot) {
		t.Error("the snapshot differs")
	}
	restored := New(Settings{})
	restored.Restore(snapshot)
	if restored.Version() != 1 || !bytes.Equal(restored.Snapshot(), snapshot) {
		t.Errorf("the snapshot is restored as version %d or differs afterwards", restored.Version())
	}
}

func oldSettings() Settings {
	s := small()
	s.Version = 1
	return s
}

func TestKeysNeedAnUpgrade(t *testing.T) {
	l := newLog(t, oldSettings())
	submit := SubmitWorkflow("k", []TaskSpec{spec("a")})
	old := l.want(SubmitWorkflow("", []TaskSpec{spec("a")}), OK).Workflow
	l.want(submit, Invalid)
	l.want(UpgradeTo(Latest), OK)
	id := l.want(submit, OK).Workflow
	l.want(UpgradeTo(1), OK) // It is late and changes nothing.
	if got := l.want(submit, OK).Workflow; got != id || l.Version() != Latest {
		t.Errorf("the key finds workflow %d in version %d, want %d in %d", got, l.Version(), id, Latest)
	}
	l.wantStates(old, WorkflowRunning, TaskReady)
}

func TestUnknownVersionStopsTheMember(t *testing.T) {
	s := New(small())
	newer := New(small())
	newer.settings.Version = Latest + 1
	for name, f := range map[string]func(){
		"command":  func() { s.Apply(1, UpgradeTo(Latest+1)) },
		"snapshot": func() { s.Restore(newer.Snapshot()) },
	} {
		before := slices.Clone(s.Snapshot())
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: the member goes on", name)
				}
			}()
			f()
		}()
		if !bytes.Equal(before, s.Snapshot()) {
			t.Errorf("%s: the state has changed", name)
		}
	}
}
