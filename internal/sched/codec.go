package sched

import (
	"encoding/binary"
	"errors"
	"time"
)

const maxInt = 1<<63 - 1

var errMalformed = errors.New("malformed encoding")

// encoder appends values in the order in which a decoder reads them back.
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

// decoder returns zero values once something was wrong. The error is checked at the end.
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

// int reads a value from 0 to max.
func (d *decoder) int(max int) int {
	v := d.uint()
	if v > uint64(max) {
		d.rest, d.err = nil, errMalformed
		return 0
	}
	return int(v)
}

// length reads the number of values that follow. Each takes a byte at least, so a small
// input cannot ask for much memory.
func (d *decoder) length() int { return d.int(len(d.rest)) }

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

func (d *decoder) duration() time.Duration { return time.Duration(d.int(maxInt)) }

func (d *decoder) bytes() []byte {
	n := d.length()
	v := d.rest[:n:n]
	d.rest = d.rest[n:]
	return v
}

func (d *decoder) string() string { return string(d.bytes()) }

// end returns an error if a value was malformed or something is left.
func (d *decoder) end() error {
	if len(d.rest) > 0 {
		return errMalformed
	}
	return d.err
}
