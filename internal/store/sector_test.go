package store

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
)

// twoBatches returns a file with two batches, the second one of two pages, and the
// size of the first.
func twoBatches() (file []byte, first int) {
	a := encodeBatch(1, []byte("first"))
	return append(a, encodeBatch(2, bytes.Repeat([]byte{7}, 5000))...), len(a)
}

// A crash leaves each sector of the last batch written or empty, in any
// combination. Every combination must recover to the batch before it.
func TestEveryTornLastBatchIsDiscarded(t *testing.T) {
	file, first := twoBatches()
	n := (len(file) - first) / sectorSize
	for lost := 1; lost < 1<<n; lost++ {
		torn := slices.Clone(file)
		for i := range n {
			if lost&(1<<i) != 0 {
				clear(torn[first+i*sectorSize:][:sectorSize])
			}
		}
		payloads, size, err := decodeBatches(torn, 1)
		if err != nil || len(payloads) != 1 || size != first {
			t.Fatalf("lost sectors %016b: %d batches, size %d, error %v; want 1, %d, nil", lost, len(payloads), size, err, first)
		}
	}
	for size := first; size < len(file); size++ {
		if payloads, _, err := decodeBatches(file[:size], 1); err != nil || len(payloads) != 1 {
			t.Fatalf("file cut to %d bytes: %d batches, error %v; want 1, nil", size, len(payloads), err)
		}
	}
}

func TestDamageIsNotMistakenForATornBatch(t *testing.T) {
	file, first := twoBatches()
	for offset := range file {
		damaged := slices.Clone(file)
		damaged[offset] ^= 0x40
		if _, _, err := decodeBatches(damaged, 1); !errors.Is(err, ErrDamaged) {
			t.Fatalf("flipped bit at offset %d: error %v, want ErrDamaged", offset, err)
		}
	}
	for sector := range first / sectorSize {
		lost := slices.Clone(file)
		clear(lost[sector*sectorSize:][:sectorSize])
		if _, _, err := decodeBatches(lost, 1); !errors.Is(err, ErrDamaged) {
			t.Errorf("empty sector %d before a later batch: error %v, want ErrDamaged", sector, err)
		}
	}
}

// A batch with a lost sector and something behind it was synced, so the loss is damage,
// even if the later batch is empty.
func TestLostSectorBeforeALaterBatchIsDamage(t *testing.T) {
	file := encodeBatch(1, []byte("x"))
	clear(file[:sectorSize])
	if _, _, err := decodeBatches(file, 1); err != nil {
		t.Errorf("torn last batch: %v, want no error", err)
	}
	file = append(file, make([]byte, sectorSize)...)
	if _, _, err := decodeBatches(file, 1); !errors.Is(err, ErrDamaged) {
		t.Errorf("with an empty sector behind it: error = %v, want ErrDamaged", err)
	}
}

// FuzzDecodeBatches changes a valid file, because random bytes never get past the
// checksums. Whatever happens to the file, a batch that is returned must be the
// original one.
func FuzzDecodeBatches(f *testing.F) {
	f.Add([]byte("first"), []byte("second"), uint32(600), byte(1), uint32(0), uint32(9000))
	f.Add([]byte{}, []byte("x"), uint32(0), byte(0), uint32(4096), uint32(4097))
	f.Fuzz(func(t *testing.T, a, b []byte, flipAt uint32, flip byte, emptySector, cut uint32) {
		file := append(encodeBatch(1, a), encodeBatch(2, b)...)
		file[int(flipAt)%len(file)] ^= flip
		if n := int(emptySector) % (len(file)/sectorSize + 1); n > 0 {
			clear(file[(n-1)*sectorSize:][:sectorSize])
		}
		file = file[:int(cut)%(len(file)+1)]

		payloads, _, err := decodeBatches(file, 1)
		if err != nil {
			return
		}
		for i, p := range payloads {
			if want := [][]byte{a, b}[i]; !bytes.Equal(p, want) {
				t.Errorf("batch %d = %q, want %q", i+1, p, want)
			}
		}
	})
}

func FuzzDecodePayload(f *testing.F) {
	f.Add(encodePayload(raft.HardState{CurrentTerm: 9, VotedFor: 2}, []raft.Entry{entry(2, 1, "a"), entry(3, 9, "")}))
	f.Fuzz(func(t *testing.T, payload []byte) {
		hs, entries, err := decodePayload(payload)
		if err != nil {
			return
		}
		hs2, entries2, err := decodePayload(encodePayload(hs, entries))
		if diff := cmp.Diff(entries, entries2, cmpopts.EquateEmpty()); err != nil || hs != hs2 || diff != "" {
			t.Errorf("round trip changed the payload: %v\n%s", err, diff)
		}
	})
}
