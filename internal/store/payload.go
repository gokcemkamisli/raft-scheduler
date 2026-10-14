package store

import (
	"encoding/binary"
	"fmt"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

// encodePayload returns the content of a log batch. Every batch repeats the hard
// state, so the last one alone gives it.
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
