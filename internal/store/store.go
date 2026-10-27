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
	incomingTemp = "incoming.tmp"
	segmentTemp  = "log.tmp"
)

var ErrNew = errors.New("directory holds no member")

type Options struct {
	SegmentBytes int
	ChunkBytes   int
}

// Store is the durable state of a member. After any error the process must stop: nobody knows
// what is on the disk after a failed sync.
type Store struct {
	Options
	fs       FS
	segments []segment // oldest first; the last one is written to
	file     File      // the last segment
	size     int       // its size
	unsaved  int       // see Unsaved
	next     uint64    // number of the next batch
	saving   *saving
}

// segment is named by its first batch and never without one.
type segment struct {
	number uint64
	low    uint64
}

const noEntries = math.MaxUint64

func segmentName(number uint64) string { return segmentPrefix + strconv.FormatUint(number, 10) }

type Recovered struct {
	Snapshot raft.Snapshot
	// Entries may start before the end of the snapshot, but not after it.
	Entries   []raft.Entry
	HardState raft.HardState
	Batches   uint64 // number of the last batch
	// Torn reports that a last batch was dropped because its sync never returned.
	Torn bool
}

// Replay returns the size of the complete batches and the lowest index of an entry in them.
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

// Create may be repeated until it has succeeded once.
func Create(fsys FS, o Options, s raft.Snapshot) error {
	if err := create(fsys, o, s); err != nil {
		return fmt.Errorf("creating store: %w", err)
	}
	return nil
}

func create(fsys FS, o Options, s raft.Snapshot) error {
	const first = 1
	// An earlier Create may have left the name without making it durable. Only a rename is sure to
	// write it again.
	f, err := fsys.Create(segmentTemp)
	if err != nil {
		return err
	}
	if err := writeSynced(f, encodeBatch(first, encodePayload(raft.HardState{}, nil))); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fsys.Rename(segmentTemp, segmentName(first)); err != nil {
		return err
	}
	if err := fsys.SyncDir(); err != nil {
		return err
	}
	return writeSnapshot(fsys, snapshotTemp, o.ChunkBytes, first, s)
}

// Load reads what Open would recover and changes nothing.
func Load(fsys FS) (Recovered, error) {
	_, r, err := load(fsys)
	return r, err
}

type files struct {
	names    []string
	snapshot []byte
	segments []segment
	last     []byte // the complete batches of the last segment
	logBytes int    // of all segments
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

	logStart, snapshot, content, err := readSnapshot(fsys)
	if errors.Is(err, fs.ErrNotExist) {
		return files{}, Recovered{}, checkNew(fsys, numbers)
	} else if err != nil {
		return files{}, Recovered{}, fmt.Errorf("reading snapshot: %w", err)
	}
	f.snapshot = content
	r = Recovered{Snapshot: snapshot, Batches: logStart - 1}

	for _, n := range numbers {
		if n < logStart {
			continue // Garbage that came back, or was not removed yet.
		}
		// Only the last segment can have a torn batch, because a segment begins after the
		// batch before it was synced.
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
		f.logBytes += size
	}
	if r.Batches < logStart {
		return files{}, Recovered{}, fmt.Errorf("segment %d is missing: %w", logStart, ErrDamaged)
	}
	return f, r, r.checkEntries()
}

// Open returns ErrNew if there is no state. What it reads may be only in the page cache, after
// a failed sync. So it writes and syncs copies of the snapshot and the last segment. Earlier
// segments were synced before the next one was begun.
func Open(fsys FS, o Options) (*Store, Recovered, error) {
	if o.ChunkBytes < 1 {
		panic(fmt.Sprintf("store: ChunkBytes = %d", o.ChunkBytes))
	}
	f, r, err := load(fsys)
	if err != nil {
		return nil, Recovered{}, err
	}
	if len(f.last) == 0 {
		// A segment must not be without a first batch.
		r.Batches++
		f.last = encodeBatch(r.Batches, encodePayload(r.HardState, nil))
	}
	s := &Store{Options: o, fs: fsys, segments: f.segments, size: len(f.last), unsaved: f.logBytes, next: r.Batches + 1}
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
	if err := snapshot.Close(); err != nil {
		return err
	}
	if err := s.fs.Rename(snapshotTemp, snapshotName); err != nil {
		return err
	}
	if err := s.fs.Rename(segmentTemp, current); err != nil {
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

// Append returns when the batch is durable. Entries replace everything from the first one's
// index on.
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
	s.unsaved += len(batch)
	s.next++
	if newSegment {
		return s.fs.SyncDir()
	}
	return nil
}

type saving struct {
	w        *snapshotWriter
	rest     []byte // of the state
	snapshot raft.Snapshot
	logStart uint64
}

// Unsaved returns how much the log has grown since the last snapshot was begun. Small batches are
// padded, so that is far more than their entries have.
func (s *Store) Unsaved() int { return s.unsaved }

// BeginSave abandons a save in progress.
func (s *Store) BeginSave(snapshot raft.Snapshot) error {
	if err := s.abandonSave(); err != nil {
		return fmt.Errorf("saving snapshot: %w", err)
	}
	w, err := newSnapshotWriter(s.fs, snapshotTemp)
	if err != nil {
		return fmt.Errorf("saving snapshot: %w", err)
	}
	s.saving = &saving{w, snapshot.State, snapshot, s.segments[s.oldestNeeded(snapshot.LastIncludedIndex+1)].number}
	s.unsaved = 0
	return nil
}

// abandonSave leaves the file behind. The next save or start replaces it.
func (s *Store) abandonSave() error {
	if s.saving == nil {
		return nil
	}
	f := s.saving.w.file
	s.saving = nil
	return f.Close()
}

// oldestNeeded returns the position of the segment with the entry at firstKept. That is the
// newest one with an entry at or below it: whatever wrote the lower entry also removed
// firstKept, which was then written again. Without such an entry the current segment is needed
// for its hard state.
func (s *Store) oldestNeeded(firstKept uint64) int {
	for i, g := range slices.Backward(s.segments) {
		if g.low <= firstKept {
			return i
		}
	}
	for i, g := range s.segments {
		if g.low != noEntries {
			return i
		}
	}
	return len(s.segments) - 1
}

func (s *Store) Saving() bool { return s.saving != nil }

// ContinueSave writes the next chunk. After the last one it removes the segments that nobody
// needs.
func (s *Store) ContinueSave() error {
	if err := s.continueSave(); err != nil {
		return fmt.Errorf("saving snapshot: %w", err)
	}
	return nil
}

func (s *Store) continueSave() error {
	v := s.saving
	if n := min(len(v.rest), s.ChunkBytes); n > 0 {
		chunk := v.rest[:n]
		v.rest = v.rest[n:]
		return v.w.addChunk(chunk)
	}
	s.saving = nil
	if err := v.w.publish(v.logStart, v.snapshot); err != nil {
		return err
	}
	return s.removeBefore(v.logStart)
}

// Install replaces the snapshot and the whole log.
func (s *Store) Install(hs raft.HardState, snapshot raft.Snapshot) error {
	if err := s.install(hs, snapshot); err != nil {
		return fmt.Errorf("installing snapshot: %w", err)
	}
	return nil
}

func (s *Store) install(hs raft.HardState, snapshot raft.Snapshot) error {
	if err := s.abandonSave(); err != nil {
		return err
	}
	// Until the snapshot has its name, this is just another batch of the old log.
	logStart := s.next
	if err := s.append(hs, nil, true); err != nil {
		return err
	}
	if err := writeSnapshot(s.fs, incomingTemp, s.ChunkBytes, logStart, snapshot); err != nil {
		return err
	}
	s.unsaved = 0
	return s.removeBefore(logStart)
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
