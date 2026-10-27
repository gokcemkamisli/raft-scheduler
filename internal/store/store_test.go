package store

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

func entry(index, term uint64, data string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: []byte(data)}
}

var small = Options{SegmentBytes: 1, ChunkBytes: 3}

func snapshotAt(index, term uint64, state string) raft.Snapshot {
	return raft.Snapshot{
		State:             []byte(state),
		LastIncludedIndex: index, LastIncludedTerm: term,
		Configuration: raft.Configuration{Members: []raft.Member{{ID: 1}, {ID: 2, Address: "b:1", Learner: true}}},
	}
}

func mustCreate(t *testing.T, o Options) Dir {
	t.Helper()
	dir := Dir(t.TempDir())
	if err := Create(dir, o, snapshotAt(1, 0, "genesis")); err != nil {
		t.Fatal(err)
	}
	return dir
}

func mustOpen(t *testing.T, dir Dir, o Options) (*Store, Recovered) {
	t.Helper()
	s, r, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return s, r
}

func mustAppend(t *testing.T, s *Store, hs raft.HardState, entries ...raft.Entry) {
	t.Helper()
	if err := s.Append(hs, entries); err != nil {
		t.Fatal(err)
	}
}

func mustSave(t *testing.T, s *Store, snapshot raft.Snapshot, firstKept uint64) {
	t.Helper()
	if err := s.BeginSave(snapshot, firstKept); err != nil {
		t.Fatal(err)
	}
	for s.Saving() {
		if err := s.ContinueSave(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOpenRecoversWhatWasAppended(t *testing.T) {
	for _, o := range []Options{small, {SegmentBytes: 1 << 20, ChunkBytes: 1 << 20}} {
		dir := mustCreate(t, o)
		s, _ := mustOpen(t, dir, o)
		large := string(bytes.Repeat([]byte("x"), 3*4096))
		mustAppend(t, s, raft.HardState{CurrentTerm: 1}, entry(2, 1, "a"), entry(3, 1, large), entry(4, 1, "lost"))
		mustAppend(t, s, raft.HardState{CurrentTerm: 2, VotedFor: 3})
		mustAppend(t, s, raft.HardState{CurrentTerm: 2, VotedFor: 3}, entry(4, 2, "b"))

		want := Recovered{
			Snapshot:  snapshotAt(1, 0, "genesis"),
			Entries:   []raft.Entry{entry(2, 1, "a"), entry(3, 1, large), entry(4, 2, "b")},
			HardState: raft.HardState{CurrentTerm: 2, VotedFor: 3},
			Batches:   4,
		}
		for range 2 { // The second time from the copies that the first one made.
			var got Recovered
			s, got = mustOpen(t, dir, o)
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("recovered (-want +got):\n%s", diff)
			}
		}
		mustAppend(t, s, raft.HardState{CurrentTerm: 3}, entry(5, 3, "c"))
		if _, got := mustOpen(t, dir, o); len(got.Entries) != 4 {
			t.Errorf("%d entries after another append, want 4", len(got.Entries))
		}
	}
}

func TestSaveRemovesOnlyWhatIsNotNeeded(t *testing.T) {
	dir := mustCreate(t, small)
	s, _ := mustOpen(t, dir, small)
	hs := raft.HardState{CurrentTerm: 1}
	mustAppend(t, s, hs, entry(2, 1, "a"), entry(3, 1, "b"), entry(4, 1, "old")) // batch 2
	mustAppend(t, s, hs, entry(4, 1, "c"))                                       // batch 3
	mustAppend(t, s, hs, entry(5, 1, "d"))                                       // batch 4
	s, _ = mustOpen(t, dir, small)                                               // It must learn again what each segment holds.
	mustSave(t, s, snapshotAt(5, 1, "state at 5"), 4)
	mustAppend(t, s, raft.HardState{CurrentTerm: 7}) // batch 5

	want := Recovered{
		Snapshot:  snapshotAt(5, 1, "state at 5"),
		Entries:   []raft.Entry{entry(4, 1, "c"), entry(5, 1, "d")},
		HardState: raft.HardState{CurrentTerm: 7},
		Batches:   5,
	}
	names, err := dir.List()
	if wantNames := []string{"log-3", "log-4", "log-5", "snapshot"}; err != nil || !slices.Equal(names, wantNames) {
		t.Errorf("files = %q, %v; want %q", names, err, wantNames)
	}
	// Removing a file is not synced, so an old segment can come back.
	if err := os.WriteFile(dir.path("log-2"), []byte("anything"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, got := mustOpen(t, dir, small); !cmp.Equal(want, got) {
		t.Errorf("recovered (-want +got):\n%s", cmp.Diff(want, got))
	}
}

// Without entries to keep, the newest batch is still needed for its hard state.
func TestSaveKeepsTheVote(t *testing.T) {
	dir := mustCreate(t, small)
	s, _ := mustOpen(t, dir, small)
	vote := raft.HardState{CurrentTerm: 9, VotedFor: 2}
	mustAppend(t, s, vote)
	// A crash has left a new segment without its first batch.
	if err := os.WriteFile(dir.path("log-3"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s, _ = mustOpen(t, dir, small)
	mustSave(t, s, snapshotAt(1, 0, "x"), 2)
	if _, got := mustOpen(t, dir, small); got.HardState != vote {
		t.Errorf("hard state = %+v, want %+v", got.HardState, vote)
	}
}

func TestDamagedDirectoryIsNotOpened(t *testing.T) {
	change := func(name string, f func([]byte) []byte) func(Dir) error {
		return func(dir Dir) error {
			content, err := dir.ReadFile(name)
			if err != nil {
				return err
			}
			return os.WriteFile(dir.path(name), f(content), 0o600)
		}
	}
	flip := func(b []byte) []byte { b[100] ^= 1; return b }
	lastPage := func(b []byte) []byte { return b[:len(b)-4096] }
	remove := func(name string) func(Dir) error { return func(dir Dir) error { return dir.Remove(name) } }
	for _, tc := range []struct {
		name   string
		damage func(Dir) error
	}{
		{"changed segment", change("log-3", flip)},
		{"changed last segment", change("log-4", flip)},
		{"changed snapshot", change("snapshot", flip)},
		{"snapshot without its trailer", change("snapshot", lastPage)},
		{"empty snapshot", change("snapshot", func([]byte) []byte { return nil })},
		{"lost batch before another segment", change("log-3", lastPage)},
		{"torn batch before another segment", change("log-3", func(b []byte) []byte {
			return append(b, encodeBatch(4, nil)[:sectorSize]...)
		})},
		{"no snapshot", remove("snapshot")},
		{"no first segment", remove("log-1")},
		{"no segment in the middle", remove("log-3")},
		{"no segments", func(dir Dir) error {
			return errors.Join(dir.Remove("log-1"), dir.Remove("log-2"), dir.Remove("log-3"), dir.Remove("log-4"))
		}},
		{"unknown segment", func(dir Dir) error { return dir.Rename("log-4", "log-x") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := mustCreate(t, small)
			s, _ := mustOpen(t, dir, small)
			for i := range uint64(3) {
				mustAppend(t, s, raft.HardState{CurrentTerm: 1}, entry(i+2, 1, "x"))
			}
			if err := tc.damage(dir); err != nil {
				t.Fatal(err)
			}
			if _, _, err := Open(dir, small); !errors.Is(err, ErrDamaged) {
				t.Errorf("Open = %v, want ErrDamaged", err)
			}
		})
	}
}

func TestLostSnapshotIsNotANewDirectory(t *testing.T) {
	o := Options{SegmentBytes: 1 << 20, ChunkBytes: 1}
	dir := mustCreate(t, o)
	s, _ := mustOpen(t, dir, o)
	mustAppend(t, s, raft.HardState{CurrentTerm: 1, VotedFor: 1})
	if err := dir.Remove("snapshot"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(dir, o); !errors.Is(err, ErrDamaged) {
		t.Errorf("Open = %v, want ErrDamaged", err)
	}
}

func TestTornVoteWithoutASnapshotIsNotANewDirectory(t *testing.T) {
	o := Options{SegmentBytes: 1 << 20, ChunkBytes: 1}
	dir := mustCreate(t, o)
	created, err := dir.ReadFile("log-1")
	if err != nil {
		t.Fatal(err)
	}
	s, _ := mustOpen(t, dir, o)
	mustAppend(t, s, raft.HardState{CurrentTerm: 1, VotedFor: 1})
	if err := errors.Join(dir.Remove("snapshot"), os.Truncate(dir.path("log-1"), int64(len(created)+100))); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(dir, o); !errors.Is(err, ErrDamaged) {
		t.Errorf("Open = %v, want ErrDamaged", err)
	}
}

func TestSnapshotMustFitTheLog(t *testing.T) {
	for _, snapshot := range []raft.Snapshot{snapshotAt(3, 8, ""), snapshotAt(9, 1, "")} {
		dir := mustCreate(t, small)
		s, _ := mustOpen(t, dir, small)
		mustAppend(t, s, raft.HardState{CurrentTerm: 1}, entry(2, 1, "a"), entry(3, 1, "b"), entry(4, 1, "c"))
		mustSave(t, s, snapshot, 2)
		if _, _, err := Open(dir, small); !errors.Is(err, ErrDamaged) {
			t.Errorf("Open with a snapshot at %d of term %d = %v, want ErrDamaged", snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, err)
		}
	}
}

func FuzzDecodeTrailer(f *testing.F) {
	f.Add(encodeTrailer(3, snapshotAt(9, 2, "")))
	f.Fuzz(func(t *testing.T, b []byte) {
		logStart, first, err := decodeTrailer(b)
		if err != nil {
			return
		}
		logStart2, second, err := decodeTrailer(encodeTrailer(logStart, first))
		if diff := cmp.Diff(first, second, cmpopts.EquateEmpty()); err != nil || logStart2 != logStart || diff != "" {
			t.Errorf("round trip changed the trailer: %v\n%s", err, diff)
		}
	})
}

type openFiles struct {
	FS
	count int
}

func (fs *openFiles) Create(name string) (File, error) {
	f, err := fs.FS.Create(name)
	fs.count++
	return &countedFile{f, fs}, err
}

type countedFile struct {
	File
	fs *openFiles
}

func (f *countedFile) Close() error {
	f.fs.count--
	return f.File.Close()
}

func TestAbandonedSnapshotIsClosed(t *testing.T) {
	fs := &openFiles{FS: Dir(t.TempDir())}
	o := Options{SegmentBytes: 1 << 20, ChunkBytes: 3}
	if err := Create(fs, o, snapshotAt(1, 0, "genesis")); err != nil {
		t.Fatal(err)
	}
	s, _, err := Open(fs, o)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.BeginSave(snapshotAt(1, 0, "abandoned"), 2); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Install(raft.HardState{}, snapshotAt(5, 1, "installed")); err != nil {
		t.Fatal(err)
	}
	if fs.count != 1 {
		t.Errorf("%d files are open, want only the current segment", fs.count)
	}
}

// A save would write nothing of the state and still succeed.
func TestChunksOfNoBytesAreRefused(t *testing.T) {
	dir := Dir(t.TempDir())
	if err := Create(dir, Options{SegmentBytes: 1 << 20, ChunkBytes: 1}, snapshotAt(1, 0, "genesis")); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() == nil {
			t.Error("Open accepted ChunkBytes = 0")
		}
	}()
	Open(dir, Options{SegmentBytes: 1 << 20}) //nolint:errcheck // it must not return
}
