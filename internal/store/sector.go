package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"iter"
)

// A file is a sequence of batches. A batch is written and synced as a whole. It is
// split into sectors with a checksum each, because a crash leaves every unsynced
// sector either written or empty, while damage leaves it neither. One checksum per
// batch could not tell these apart. See docs/design.md, section 6.
//
//	0        4              12          16         20      512
//	| crc32c | batch number | sector no | sectors  | data  |
//
// The data of a batch starts with its length and is padded with zeros. Batches
// fill whole pages, so a page that holds synced data is never written again.
const (
	sectorSize     = 512
	headerSize     = 20
	dataSize       = sectorSize - headerSize
	sectorsPerPage = 8
)

// ErrDamaged means that synced data has changed. A crash cannot cause it.
var ErrDamaged = errors.New("storage is damaged")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// encodeBatch returns the sectors of one batch.
func encodeBatch(number uint64, payload []byte) []byte {
	data := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
	data = append(data, payload...)
	pages := (len(data) + sectorsPerPage*dataSize - 1) / (sectorsPerPage * dataSize)
	count := pages * sectorsPerPage

	out := make([]byte, count*sectorSize)
	for i := range count {
		sector := out[i*sectorSize:][:sectorSize]
		binary.LittleEndian.PutUint64(sector[4:], number)
		binary.LittleEndian.PutUint32(sector[12:], uint32(i))
		binary.LittleEndian.PutUint32(sector[16:], uint32(count))
		data = data[copy(sector[headerSize:], data):]
		binary.LittleEndian.PutUint32(sector, crc32.Checksum(sector[4:], castagnoli))
	}
	return out
}

type sectorState uint8

const (
	sectorMissing sectorState = iota
	sectorValid
	sectorDamaged
)

// decodeSector classifies the sector that should be number no of the given batch,
// and returns how many sectors the batch has.
func decodeSector(sector []byte, batch uint64, no int) (state sectorState, count int) {
	if len(sector) < sectorSize || bytes.Equal(sector, make([]byte, sectorSize)) {
		return sectorMissing, 0
	}
	count = int(binary.LittleEndian.Uint32(sector[16:]))
	if binary.LittleEndian.Uint32(sector) != crc32.Checksum(sector[4:], castagnoli) ||
		binary.LittleEndian.Uint64(sector[4:]) != batch ||
		binary.LittleEndian.Uint32(sector[12:]) != uint32(no) ||
		count <= no || count%sectorsPerPage != 0 {
		return sectorDamaged, 0
	}
	return sectorValid, count
}

// decodeBatches returns the payloads of the complete batches in a file whose first
// batch has the given number, and their total size. What follows them is a torn
// batch that was never synced. Anything a crash cannot explain is ErrDamaged.
func decodeBatches(file []byte, first uint64) (payloads [][]byte, size int, err error) {
	for size < len(file) {
		number := first + uint64(len(payloads))
		payload, count, err := decodeBatch(file[size:], number)
		if err != nil {
			return nil, 0, fmt.Errorf("batch %d at offset %d: %w", number, size, err)
		}
		if count == 0 {
			break
		}
		payloads = append(payloads, payload)
		size += count * sectorSize
	}
	return payloads, size, nil
}

// decodeBatch decodes the batch at the start of rest. It returns count 0 if the
// batch is torn.
func decodeBatch(rest []byte, number uint64) (payload []byte, count int, err error) {
	var data []byte
	for no, sector := range sectors(rest) {
		state, n := decodeSector(sector, number, no)
		if state != sectorValid || no > 0 && n != count {
			return nil, 0, checkTorn(rest, number)
		}
		if no == 0 {
			data = make([]byte, 0, min(n*dataSize, len(rest)))
		}
		data = append(data, sector[headerSize:]...)
		if count = n; no == count-1 {
			length := binary.LittleEndian.Uint32(data)
			if uint64(length) > uint64(len(data)-4) {
				return nil, 0, fmt.Errorf("length %d: %w", length, ErrDamaged)
			}
			return data[4 : 4+length], count, nil
		}
	}
	return nil, 0, checkTorn(rest, number)
}

// checkTorn reports ErrDamaged unless rest is what a crash can leave of the batch.
// The next batch is written only after the sync of this one returned, so rest must
// hold nothing but empty sectors and sectors of this batch, and not more of them than
// the batch has: longer rest proves that a later batch was begun.
func checkTorn(rest []byte, number uint64) error {
	count := 0
	for no, sector := range sectors(rest) {
		state, n := decodeSector(sector, number, no)
		if state == sectorDamaged || count != 0 && (no >= count || state == sectorValid && n != count) {
			return fmt.Errorf("sector %d: %w", no, ErrDamaged)
		}
		if state == sectorValid {
			count = n
		}
	}
	return nil
}

func sectors(file []byte) iter.Seq2[int, []byte] {
	return func(yield func(int, []byte) bool) {
		for no := 0; no*sectorSize < len(file); no++ {
			if !yield(no, file[no*sectorSize:min(len(file), (no+1)*sectorSize)]) {
				return
			}
		}
	}
}
