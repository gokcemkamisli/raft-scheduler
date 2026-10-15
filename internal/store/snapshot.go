package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"slices"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

// The snapshot file is a sequence of batches. Each starts with one of these bytes.
const (
	stateChunk byte = iota
	// snapshotTrailer is the last batch. It makes the file a snapshot.
	snapshotTrailer
)

// encodeTrailer returns the root of a member's durable state. logStart is the number of
// the first segment that recovery needs.
func encodeTrailer(logStart uint64, s raft.Snapshot) []byte {
	b := binary.AppendUvarint([]byte{snapshotTrailer}, logStart)
	b = binary.AppendUvarint(b, s.LastIncludedIndex)
	b = binary.AppendUvarint(b, s.LastIncludedTerm)
	return append(b, s.Configuration.Encode()...)
}

func decodeTrailer(b []byte) (logStart uint64, s raft.Snapshot, err error) {
	d := decoder{rest: b}
	kind := d.byte()
	logStart = d.uvarint()
	s.LastIncludedIndex = d.uvarint()
	s.LastIncludedTerm = d.uvarint()
	if d.failed || kind != snapshotTrailer {
		return 0, raft.Snapshot{}, fmt.Errorf("no trailer: %w", ErrDamaged)
	}
	if s.Configuration, err = raft.DecodeConfiguration(d.rest); err != nil {
		return 0, raft.Snapshot{}, fmt.Errorf("configuration: %w: %w", err, ErrDamaged)
	}
	return logStart, s, nil
}

// readSnapshot returns the snapshot and the content of its file. The file got its name
// only after all of it was synced, so whatever is incomplete is damaged.
func readSnapshot(fsys FS) (logStart uint64, s raft.Snapshot, content []byte, err error) {
	content, err = fsys.ReadFile(snapshotName)
	if err != nil {
		return 0, raft.Snapshot{}, nil, err
	}
	batches, size, err := decodeBatches(content, 1)
	if err != nil {
		return 0, raft.Snapshot{}, nil, err
	}
	if size < len(content) || len(batches) == 0 {
		return 0, raft.Snapshot{}, nil, fmt.Errorf("incomplete: %w", ErrDamaged)
	}
	last := len(batches) - 1
	if logStart, s, err = decodeTrailer(batches[last]); err != nil {
		return 0, raft.Snapshot{}, nil, err
	}
	for _, b := range batches[:last] {
		if len(b) == 0 || b[0] != stateChunk {
			return 0, raft.Snapshot{}, nil, fmt.Errorf("unexpected batch: %w", ErrDamaged)
		}
		s.State = append(s.State, b[1:]...)
	}
	return logStart, s, content, nil
}

// writeSnapshot writes a whole snapshot and makes it the current one.
func writeSnapshot(fsys FS, name string, chunkBytes int, logStart uint64, s raft.Snapshot) error {
	w, err := newSnapshotWriter(fsys, name)
	if err != nil {
		return err
	}
	for chunk := range slices.Chunk(s.State, chunkBytes) {
		if err := w.addChunk(chunk); err != nil {
			return err
		}
	}
	return w.publish(logStart, s)
}

// snapshotWriter writes a snapshot under a temporary name.
type snapshotWriter struct {
	fs      FS
	name    string
	file    File
	batches uint64
}

func newSnapshotWriter(fsys FS, name string) (*snapshotWriter, error) {
	f, err := fsys.Create(name)
	return &snapshotWriter{fs: fsys, name: name, file: f}, err
}

func (w *snapshotWriter) add(batch []byte) error {
	w.batches++
	return writeSynced(w.file, encodeBatch(w.batches, batch))
}

func (w *snapshotWriter) addChunk(state []byte) error {
	return w.add(append([]byte{stateChunk}, state...))
}

// publish completes the snapshot and makes it the current one. Every segment from
// logStart on must be durable already, also its name.
func (w *snapshotWriter) publish(logStart uint64, s raft.Snapshot) error {
	if err := w.add(encodeTrailer(logStart, s)); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	if err := w.fs.Rename(w.name, snapshotName); err != nil {
		return err
	}
	return w.fs.SyncDir()
}

func writeSynced(f File, content []byte) error {
	if _, err := f.Write(content); err != nil {
		return err
	}
	return f.Sync()
}

// checkNew tells a directory in which Create has not finished from one that has lost
// its snapshot: Create writes nothing but an empty batch before the snapshot.
func checkNew(fsys FS, segments []uint64) error {
	missing := fmt.Errorf("snapshot is missing: %w", ErrDamaged)
	switch {
	case len(segments) == 0:
		return ErrNew
	case len(segments) > 1 || segments[0] != 1:
		return missing
	}
	content, err := fsys.ReadFile(segmentName(1))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var r Recovered
	if _, _, err := r.Replay(content); err != nil {
		return err
	}
	if r.Batches > 1 || r.HardState != (raft.HardState{}) || len(r.Entries) > 0 {
		return missing
	}
	return ErrNew
}
