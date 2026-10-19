package sched

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"time"
)

var errMalformed = errors.New("malformed encoding")

type encoder []byte

func (e *encoder) uint(v uint64) { *e = binary.AppendUvarint(*e, v) }
func (e *encoder) int(v int)     { e.uint(uint64(v)) }
func (e *encoder) byte(v byte)   { *e = append(*e, v) }
func (e *encoder) bool(v bool) {
	if v {
		e.byte(1)
	} else {
		e.byte(0)
	}
}
func (e *encoder) duration(v time.Duration) { e.uint(uint64(v)) }
func (e *encoder) bytes(v []byte)           { e.int(len(v)); *e = append(*e, v...) }
func (e *encoder) string(v string)          { e.int(len(v)); *e = append(*e, v...) }

// decoder returns zero values after an error, which end reports.
type decoder struct {
	rest []byte
	err  error
}

func (d *decoder) uint() uint64 {
	v, n := binary.Uvarint(d.rest)
	if n <= 0 {
		d.rest, d.err = nil, errMalformed
		return 0
	}
	d.rest = d.rest[n:]
	return v
}

func (d *decoder) atMost(v, max uint64) int {
	if v > max {
		d.rest, d.err = nil, errMalformed
		return 0
	}
	return int(v)
}

func (d *decoder) int() int { return d.atMost(d.uint(), math.MaxInt64) }

// items stops at the first error, or a small input could ask for much memory.
func (d *decoder) items() func(yield func(int) bool) {
	return func(yield func(int) bool) {
		for i := range d.length() {
			if d.err != nil || !yield(i) {
				return
			}
		}
	}
}

// length accepts no more than the rest of the input: every item takes a byte at least.
func (d *decoder) length() int {
	v := d.uint()
	return d.atMost(v, uint64(len(d.rest))) // of the rest after v
}

func (d *decoder) byte() byte {
	if len(d.rest) == 0 {
		d.err = errMalformed
		return 0
	}
	v := d.rest[0]
	d.rest = d.rest[1:]
	return v
}

func (d *decoder) bool() bool {
	switch d.byte() {
	case 0:
		return false
	case 1:
		return true
	}
	d.err = errMalformed
	return false
}

func (d *decoder) duration() time.Duration { return time.Duration(d.int()) }

// bytes returns a copy, because a part of a snapshot would keep all of it in memory.
func (d *decoder) bytes() []byte { return bytes.Clone(d.next()) }

func (d *decoder) string() string { return string(d.next()) }

func (d *decoder) next() []byte {
	n := d.length()
	v := d.rest[:n]
	d.rest = d.rest[n:]
	return v
}

func (d *decoder) end() error {
	if len(d.rest) > 0 {
		return errMalformed
	}
	return d.err
}
