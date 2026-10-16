package sim

import (
	"bytes"
	"errors"
	"io/fs"
	"testing"
)

func mustPlan(t *testing.T, profile string, seed uint64) Plan {
	t.Helper()
	p, err := NewPlan(profile, seed)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSameSeedGivesTheSameTrace(t *testing.T) {
	for _, profile := range Profiles() {
		var first, second bytes.Buffer
		Run(mustPlan(t, profile, 3), &first)
		Run(mustPlan(t, profile, 3), &second)
		if first.Len() == 0 || !bytes.Equal(first.Bytes(), second.Bytes()) {
			t.Errorf("profile %s: traces of %d and %d bytes differ", profile, first.Len(), second.Len())
		}
	}
}

func TestInvariantsHold(t *testing.T) {
	c, err := RunCampaign(Profiles(), 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range c.Failures {
		t.Errorf("profile %s, seed %d: %v", f.Plan.Profile, f.Plan.Seed, f.Violation)
	}
}

func noCrash(diskOp, string) error { return nil }

func newTestDisk() *disk {
	d := newDisk()
	d.before, d.synced = noCrash, func(string, []byte) {}
	return d
}

// The simulated disk must be able to lose everything that was not synced, and must
// never lose anything that was.
func TestPowerLossOnlyTakesWhatIsNotSynced(t *testing.T) {
	sector := func(b byte) []byte { return bytes.Repeat([]byte{b}, sectorSize) }
	seen := map[string]bool{}
	for seed := range uint64(200) {
		d := newTestDisk()
		f, err := d.Create("a")
		if err != nil {
			t.Fatal(err)
		}
		for _, step := range []func() error{
			func() error { _, err := f.Write(sector(1)); return err },
			f.Sync, d.SyncDir,
			func() error { _, err := f.Write(append(sector(2), sector(3)...)); return err },
			func() error { return d.Rename("a", "b") },
		} {
			if err := step(); err != nil {
				t.Fatal(err)
			}
		}
		d.losePower(random(seed, forPowerLoss, 0, 0))

		name := "a"
		content, err := d.ReadFile(name)
		if errors.Is(err, fs.ErrNotExist) {
			name = "b"
			content, err = d.ReadFile(name)
		}
		if err != nil || !bytes.HasPrefix(content, sector(1)) {
			t.Fatalf("seed %d: synced data is gone: %v", seed, err)
		}
		state := name
		for at := sectorSize; at+sectorSize <= len(content); at += sectorSize {
			state += string('0' + content[at])
		}
		seen[state] = true
	}
	// Under each name: nothing, an empty sector, the second without the first, the first
	// alone, and both.
	for _, state := range []string{"a", "a0", "a03", "a2", "a23", "b", "b0", "b03", "b2", "b23"} {
		if !seen[state] {
			t.Errorf("state %q never occurred in %v", state, sortedKeys(seen))
		}
	}
}
