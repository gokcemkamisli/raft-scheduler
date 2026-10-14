package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

// The snapshot file is a sequence of batches. Each starts with one of these bytes.
const (
	stateChunk byte = iota
	// snapshotTrailer is the last batch. It makes the file a snapshot.
	snapshotTrailer
)

// trailer is the root of a member's durable state.
type trailer struct {
	// logStart is the number of the first segment that recovery needs.
	logStart uint64
	raft.Snapshot
}

func (t trailer) encode() []byte {
	b := binary.AppendUvarint([]byte{snapshotTrailer}, t.logStart)
	b = binary.AppendUvarint(b, t.LastIncludedIndex)
	b = binary.AppendUvarint(b, t.LastIncludedTerm)
	return append(b, t.Configuration.Encode()...)
}

func decodeTrailer(b []byte) (t trailer, err error) {
	d := decoder{rest: b}
	kind := d.byte()
	t.logStart = d.uvarint()
	t.LastIncludedIndex = d.uvarint()
	t.LastIncludedTerm = d.uvarint()
	if d.failed || kind != snapshotTrailer {
		return trailer{}, fmt.Errorf("no trailer: %w", ErrDamaged)
	}
	if t.Configuration, err = raft.DecodeConfiguration(d.rest); err != nil {
		return trailer{}, fmt.Errorf("configuration: %w: %w", err, ErrDamaged)
	}
	return t, nil
}

// readSnapshot returns the snapshot, its state, and the content of the file. The file
// got its name only after all of it was synced, so whatever is incomplete is damaged.
func readSnapshot(fsys FS) (t trailer, state, content []byte, err error) {
	content, err = fsys.ReadFile(snapshotName)
	if err != nil {
		return trailer{}, nil, nil, err
	}
	batches, size, err := decodeBatches(content, 1)
	if err != nil {
		return trailer{}, nil, nil, err
	}
	if size < len(content) || len(batches) == 0 {
		return trailer{}, nil, nil, fmt.Errorf("incomplete: %w", ErrDamaged)
	}
	last := len(batches) - 1
	for _, b := range batches[:last] {
		if len(b) == 0 || b[0] != stateChunk {
			return trailer{}, nil, nil, fmt.Errorf("unexpected batch: %w", ErrDamaged)
		}
		state = append(state, b[1:]...)
	}
	t, err = decodeTrailer(batches[last])
	return t, state, content, err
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
// t.logStart on must be durable already, also its name.
func (w *snapshotWriter) publish(t trailer) error {
	if err := w.add(t.encode()); err != nil {
		return err
	}
	if err := errors.Join(w.file.Close(), w.fs.Rename(w.name, snapshotName)); err != nil {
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
