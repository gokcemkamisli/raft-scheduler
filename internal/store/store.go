package store

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

const (
	snapshotName  = "snapshot"
	segmentPrefix = "log-"
	// Files with these names are garbage after a crash.
	snapshotTemp = "snapshot.tmp"
	segmentTemp  = "log.tmp"
)

// ErrNew means that the directory belongs to no member yet.
var ErrNew = errors.New("directory holds no member")

// Options set sizes. They do not affect what is recovered.
type Options struct {
	// SegmentBytes is the size from which on a segment is full.
	SegmentBytes int
	// ChunkBytes is the part of a snapshot that is written at once.
	ChunkBytes int
}

// Store is the durable state of a member: the latest snapshot and the log since.
// Any error it returns means that the process must stop: after a failed sync nobody
// knows what is on the disk.
type Store struct {
	Options
	fs       FS
	segments []segment // oldest first; the last one is written to
	file     File      // the last segment
	size     int       // its size
	next     uint64    // number of the next batch
	saving   *saving
}

// segment is a file with consecutive batches. It is named by the first one, and it is
// never without one.
type segment struct {
	number uint64
	// low is the lowest index of an entry in it, or noEntries.
	low uint64
}

const noEntries = math.MaxUint64

func segmentName(number uint64) string { return segmentPrefix + strconv.FormatUint(number, 10) }

// Recovered is the state that a snapshot and the batches after it add up to.
type Recovered struct {
	Snapshot raft.Snapshot
	State    []byte // of the state machine, at the snapshot
	// Entries may start before the end of the snapshot, never after it.
	Entries   []raft.Entry
	HardState raft.HardState
	Batches   uint64 // number of the last batch
	// Torn reports that a last batch was discarded because its sync never returned.
	Torn bool
}

// Replay adds the batches in content, which must follow the ones already added. It
// returns the size of the complete ones; a torn batch may come after them. low is the
// lowest index of an entry in them.
func (r *Recovered) Replay(content []byte) (size int, low uint64, err error) {
	payloads, size, err := decodeBatches(content, r.Batches+1)
	if err != nil {
		return 0, 0, err
	}
	low = noEntries
	for _, p := range payloads {
		r.Batches++
		hs, entries, err := decodePayload(p)
		if err != nil {
			return 0, 0, fmt.Errorf("batch %d: %w", r.Batches, err)
		}
		r.HardState = hs
		for _, e := range entries {
			low = min(low, e.Index)
			if err := r.replace(e); err != nil {
				return 0, 0, fmt.Errorf("batch %d: %w", r.Batches, err)
			}
		}
	}
	return size, low, nil
}

// replace puts e at its index and removes everything after it.
func (r *Recovered) replace(e raft.Entry) error {
	if len(r.Entries) > 0 {
		first := r.Entries[0].Index
		if e.Index > first+uint64(len(r.Entries)) {
			return fmt.Errorf("entry %d leaves a gap: %w", e.Index, ErrDamaged)
		}
		r.Entries = r.Entries[:max(e.Index, first)-first]
	}
	r.Entries = append(r.Entries, e)
	return nil
}

// checkEntries reports damage if the entries do not continue the snapshot.
func (r *Recovered) checkEntries() error {
	if len(r.Entries) == 0 {
		return nil
	}
	s, first := r.Snapshot, r.Entries[0].Index
	if first == s.LastIncludedIndex+1 {
		return nil
	}
	if first > s.LastIncludedIndex || first+uint64(len(r.Entries)) <= s.LastIncludedIndex ||
		r.Entries[s.LastIncludedIndex-first].Term != s.LastIncludedTerm {
		return fmt.Errorf("%d entries from %d on do not fit the snapshot at %d: %w", len(r.Entries), first, s.LastIncludedIndex, ErrDamaged)
	}
	return nil
}

// Create makes the directory that of a new member with the given snapshot. It may be
// repeated until it has succeeded once.
func Create(fsys FS, o Options, s raft.Snapshot, state []byte) error {
	if err := create(fsys, o, s, state); err != nil {
		return fmt.Errorf("creating store: %w", err)
	}
	return nil
}

func create(fsys FS, o Options, s raft.Snapshot, state []byte) error {
	const first = 1
	f, err := fsys.Create(segmentName(first))
	if err != nil {
		return err
	}
	if err := writeSynced(f, encodeBatch(first, encodePayload(raft.HardState{}, nil))); err != nil {
		return err
	}
	if err := errors.Join(f.Close(), fsys.SyncDir()); err != nil {
		return err
	}
	w, err := newSnapshotWriter(fsys, snapshotTemp)
	if err != nil {
		return err
	}
	for chunk := range slices.Chunk(state, o.ChunkBytes) {
		if err := w.addChunk(chunk); err != nil {
			return err
		}
	}
	return w.publish(trailer{first, s})
}

// Load reads what Open would recover and changes nothing.
func Load(fsys FS) (Recovered, error) {
	_, r, err := load(fsys)
	return r, err
}

// files is what load has found besides the state itself.
type files struct {
	names    []string
	snapshot []byte
	segments []segment
	last     []byte // the complete batches of the last segment
}

func load(fsys FS) (f files, r Recovered, err error) {
	if f.names, err = fsys.List(); err != nil {
		return files{}, Recovered{}, fmt.Errorf("listing files: %w", err)
	}
	var numbers []uint64
	for _, name := range f.names {
		if digits, ok := strings.CutPrefix(name, segmentPrefix); ok {
			n, err := strconv.ParseUint(digits, 10, 64)
			if err != nil {
				return files{}, Recovered{}, fmt.Errorf("unknown file %s: %w", name, ErrDamaged)
			}
			numbers = append(numbers, n)
		}
	}
	slices.Sort(numbers)

	root, state, content, err := readSnapshot(fsys)
	if errors.Is(err, fs.ErrNotExist) {
		return files{}, Recovered{}, checkNew(fsys, numbers)
	} else if err != nil {
		return files{}, Recovered{}, fmt.Errorf("reading snapshot: %w", err)
	}
	f.snapshot = content
	r = Recovered{Snapshot: root.Snapshot, State: state, Batches: root.logStart - 1}

	for _, n := range numbers {
		if n < root.logStart {
			continue // Garbage that came back, or was not removed yet.
		}
		// A segment begins after the last batch before it was synced, so only the last
		// segment can have a torn batch.
		if r.Torn || n != r.Batches+1 {
			return files{}, Recovered{}, fmt.Errorf("segment %d follows batch %d (torn: %t): %w", n, r.Batches, r.Torn, ErrDamaged)
		}
		content, err := fsys.ReadFile(segmentName(n))
		if err != nil {
			return files{}, Recovered{}, fmt.Errorf("reading segment %d: %w", n, err)
		}
		size, low, err := r.Replay(content)
		if err != nil {
			return files{}, Recovered{}, fmt.Errorf("reading segment %d: %w", n, err)
		}
		r.Torn = size < len(content)
		f.segments, f.last = append(f.segments, segment{n, low}), content[:size]
	}
	if r.Batches < root.logStart {
		return files{}, Recovered{}, fmt.Errorf("segment %d is missing: %w", root.logStart, ErrDamaged)
	}
	return f, r, r.checkEntries()
}

// Open recovers the state in fsys. It returns ErrNew if there is none.
//
// What it reads may come from the page cache without being on the disk, for example
// after a failed sync. So it writes fresh copies of the snapshot and the last segment,
// without a torn last batch, and returns only when they are durable. Earlier segments
// need no copy, because the next one was begun after their last sync had succeeded.
func Open(fsys FS, o Options) (*Store, Recovered, error) {
	f, r, err := load(fsys)
	if err != nil {
		return nil, Recovered{}, err
	}
	if len(f.last) == 0 {
		// The first batch of a new segment was lost. A segment must not be without one.
		r.Batches++
		f.last = encodeBatch(r.Batches, encodePayload(r.HardState, nil))
	}
	s := &Store{Options: o, fs: fsys, segments: f.segments, size: len(f.last), next: r.Batches + 1}
	if err := s.rewrite(f); err != nil {
		return nil, Recovered{}, fmt.Errorf("rewriting what was recovered: %w", err)
	}
	return s, r, nil
}

func (s *Store) rewrite(f files) error {
	snapshot, err := s.fs.Create(snapshotTemp)
	if err != nil {
		return err
	}
	if err := writeSynced(snapshot, f.snapshot); err != nil {
		return err
	}
	if s.file, err = s.fs.Create(segmentTemp); err != nil {
		return err
	}
	if err := writeSynced(s.file, f.last); err != nil {
		return err
	}
	current := segmentName(s.segments[len(s.segments)-1].number)
	if err := errors.Join(snapshot.Close(), s.fs.Rename(snapshotTemp, snapshotName), s.fs.Rename(segmentTemp, current)); err != nil {
		return err
	}
	if err := s.fs.SyncDir(); err != nil {
		return err
	}
	for _, name := range f.names {
		if name != snapshotName && name != snapshotTemp && name != segmentTemp && !s.needs(name) {
			if err := s.fs.Remove(name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) needs(name string) bool {
	return slices.ContainsFunc(s.segments, func(g segment) bool { return segmentName(g.number) == name })
}

// Append writes one batch and returns when it is durable. Entries replace everything
// in the log from the first one's index on.
func (s *Store) Append(hs raft.HardState, entries []raft.Entry) error {
	if err := s.append(hs, entries, s.size >= s.SegmentBytes); err != nil {
		return fmt.Errorf("writing log batch %d: %w", s.next, err)
	}
	return nil
}

func (s *Store) append(hs raft.HardState, entries []raft.Entry, newSegment bool) (err error) {
	if newSegment {
		if err := s.file.Close(); err != nil {
			return err
		}
		if s.file, err = s.fs.Create(segmentName(s.next)); err != nil {
			return err
		}
		s.segments, s.size = append(s.segments, segment{s.next, noEntries}), 0
	}
	batch := encodeBatch(s.next, encodePayload(hs, entries))
	if err := writeSynced(s.file, batch); err != nil {
		return err
	}
	if len(entries) > 0 {
		current := &s.segments[len(s.segments)-1]
		current.low = min(current.low, entries[0].Index)
	}
	s.size += len(batch)
	s.next++
	if newSegment {
		return s.fs.SyncDir()
	}
	return nil
}

// saving is a snapshot that is being written, one chunk at a time.
type saving struct {
	w     *snapshotWriter
	state []byte // what is left to write
	trailer
}

// BeginSave starts to replace the snapshot. The log keeps the entries from firstKept
// on, which must not be above the end of the snapshot plus one. A save in progress is
// abandoned.
func (s *Store) BeginSave(snapshot raft.Snapshot, state []byte, firstKept uint64) error {
	w, err := newSnapshotWriter(s.fs, snapshotTemp)
	if err != nil {
		return fmt.Errorf("saving snapshot: %w", err)
	}
	s.saving = &saving{w, state, trailer{s.segments[s.oldestNeeded(firstKept)].number, snapshot}}
	return nil
}

// oldestNeeded returns the position of the segment with the entry at firstKept. Later
// entries were written after it. Without such an entry only the current segment is
// needed, because its batches repeat the hard state.
//
// The entry is in the newest segment with an entry at or below it: whatever wrote that
// lower entry also removed firstKept, which was then written again.
func (s *Store) oldestNeeded(firstKept uint64) int {
	for i, g := range slices.Backward(s.segments) {
		if g.low <= firstKept {
			return i
		}
	}
	return len(s.segments) - 1
}

// Saving reports whether a snapshot is being written.
func (s *Store) Saving() bool { return s.saving != nil }

// ContinueSave writes the next chunk. After the last one the new snapshot replaces the
// old one, and the segments that nobody needs any more are removed.
func (s *Store) ContinueSave() error {
	if err := s.continueSave(); err != nil {
		return fmt.Errorf("saving snapshot: %w", err)
	}
	return nil
}

func (s *Store) continueSave() error {
	v := s.saving
	if n := min(len(v.state), s.ChunkBytes); n > 0 {
		chunk := v.state[:n]
		v.state = v.state[n:]
		return v.w.addChunk(chunk)
	}
	s.saving = nil
	if err := v.w.publish(v.trailer); err != nil {
		return err
	}
	return s.removeBefore(v.logStart)
}

func (s *Store) removeBefore(logStart uint64) error {
	for s.segments[0].number < logStart {
		if err := s.fs.Remove(segmentName(s.segments[0].number)); err != nil {
			return err
		}
		s.segments = s.segments[1:]
	}
	return nil
}
