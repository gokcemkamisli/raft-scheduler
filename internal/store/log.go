package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

const (
	logName  = "log"
	tempName = "log.tmp"
)

// Log is the durable copy of a member's hard state and log entries. Any error it
// returns means that the process must stop: after a failed sync nobody knows what
// is on the disk.
type Log struct {
	file File
	next uint64 // number of the next batch
}

// Recovered is the state that the batches of a log add up to.
type Recovered struct {
	Batches   uint64
	HardState raft.HardState
	Entries   []raft.Entry
	// Torn reports that a last batch was discarded because its sync never
	// returned.
	Torn bool
}

// OpenLog recovers the log in fsys, or creates an empty one.
//
// What it reads may come from the page cache without being on the disk, for
// example after a failed sync. So it writes a fresh copy, without a torn last
// batch, and returns only when that copy is durable.
func OpenLog(fsys FS) (*Log, Recovered, error) {
	content, err := fsys.ReadFile(logName)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, Recovered{}, fmt.Errorf("reading log: %w", err)
	}
	var recovered Recovered
	size, err := recovered.Replay(content)
	if err != nil {
		return nil, Recovered{}, fmt.Errorf("reading log: %w", err)
	}
	recovered.Torn = size < len(content)

	file, err := fsys.Create(tempName)
	if err != nil {
		return nil, Recovered{}, fmt.Errorf("copying log: %w", err)
	}
	if _, err := file.Write(content[:size]); err != nil {
		return nil, Recovered{}, fmt.Errorf("copying log: %w", err)
	}
	if err := file.Sync(); err != nil {
		return nil, Recovered{}, fmt.Errorf("copying log: %w", err)
	}
	if err := fsys.Rename(tempName, logName); err != nil {
		return nil, Recovered{}, fmt.Errorf("copying log: %w", err)
	}
	if err := fsys.SyncDir(); err != nil {
		return nil, Recovered{}, fmt.Errorf("copying log: %w", err)
	}
	return &Log{file: file, next: recovered.Batches + 1}, recovered, nil
}

// Append writes one batch and returns when it is durable. Entries replace
// everything in the log from the first one's index on.
func (l *Log) Append(hs raft.HardState, entries []raft.Entry) error {
	if _, err := l.file.Write(encodeBatch(l.next, encodePayload(hs, entries))); err != nil {
		return fmt.Errorf("writing log batch %d: %w", l.next, err)
	}
	if err := l.file.Sync(); err != nil {
		return fmt.Errorf("syncing log batch %d: %w", l.next, err)
	}
	l.next++
	return nil
}

// Replay adds the batches in content, which must follow the ones already added. It
// returns the size of the complete ones; a torn batch may come after them.
func (r *Recovered) Replay(content []byte) (size int, err error) {
	payloads, size, err := decodeBatches(content, r.Batches+1)
	if err != nil {
		return 0, err
	}
	for _, p := range payloads {
		r.Batches++
		hs, entries, err := decodePayload(p)
		if err != nil {
			return 0, fmt.Errorf("batch %d: %w", r.Batches, err)
		}
		r.HardState = hs
		for _, e := range entries {
			if err := r.replace(e); err != nil {
				return 0, fmt.Errorf("batch %d: %w", r.Batches, err)
			}
		}
	}
	return size, nil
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

func encodePayload(hs raft.HardState, entries []raft.Entry) []byte {
	b := binary.AppendUvarint(nil, hs.CurrentTerm)
	b = binary.AppendUvarint(b, uint64(hs.VotedFor))
	for _, e := range entries {
		b = binary.AppendUvarint(b, e.Index)
		b = binary.AppendUvarint(b, e.Term)
		b = append(b, byte(e.Kind))
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

func decodePayload(b []byte) (hs raft.HardState, entries []raft.Entry, err error) {
	d := decoder{rest: b}
	hs.CurrentTerm = d.uvarint()
	hs.VotedFor = raft.MemberID(d.uvarint())
	for len(d.rest) > 0 && !d.failed {
		e := raft.Entry{Index: d.uvarint(), Term: d.uvarint(), Kind: raft.EntryKind(d.byte())}
		e.Data = d.bytes(d.uvarint())
		entries = append(entries, e)
	}
	if d.failed {
		return raft.HardState{}, nil, fmt.Errorf("malformed payload: %w", ErrDamaged)
	}
	return hs, entries, nil
}

// decoder reads values from the front of rest. After a failure it returns zero values.
type decoder struct {
	rest   []byte
	failed bool
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.rest)
	if n <= 0 {
		d.failed, d.rest = true, nil
		return 0
	}
	d.rest = d.rest[n:]
	return v
}

func (d *decoder) bytes(n uint64) []byte {
	if n > uint64(len(d.rest)) {
		d.failed, d.rest = true, nil
		return nil
	}
	b := d.rest[:n:n]
	d.rest = d.rest[n:]
	return b
}

func (d *decoder) byte() byte {
	if b := d.bytes(1); !d.failed {
		return b[0]
	}
	return 0
}
