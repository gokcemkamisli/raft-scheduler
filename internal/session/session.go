// Package session runs each command of a client at most once, although clients repeat
// commands whose answer they have not seen (Raft thesis §6.3).
package session

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"
)

// Service is what the commands are for. Apply must depend on nothing but the commands
// applied before.
type Service interface {
	Apply(index uint64, command []byte) (result []byte)
	// Snapshot returns the encoded state. Equal states have equal encodings.
	Snapshot() []byte
	Restore(state []byte)
}

// Sessions is a state machine around a service. It passes on the commands that have not
// run yet.
//
// A client has one command outstanding at a time. So the last result of each session is
// enough: a command with a lower number is a late copy of one that the client has moved
// on from.
type Sessions struct {
	service Service
	open    map[uint64]last // by session ID, which is the index of the entry that opened it
}

// last describes the newest command of a session.
type last struct {
	seq    uint64
	result []byte
}

// New returns a state machine without sessions.
func New(s Service) *Sessions { return &Sessions{service: s, open: map[uint64]last{}} }

const (
	kindOpen byte = iota + 1
	kindClose
	kindCommand
)

// headerSize is the size of the kind, the session and seq.
const headerSize = 1 + 8 + 8

// Open returns the request for a new session. A repeated one opens another session.
func Open() []byte { return encode(kindOpen, 0, 0, nil) }

// Close returns the request to end a session. If it is repeated, the answer is Expired.
func Close(session uint64) []byte { return encode(kindClose, session, 0, nil) }

// Command returns the request to run a command. The first one of a session has seq 1,
// each new one the next number, and a repeated one the same.
func Command(session, seq uint64, command []byte) []byte {
	return encode(kindCommand, session, seq, command)
}

func encode(kind byte, session, seq uint64, rest []byte) []byte {
	b := binary.BigEndian.AppendUint64([]byte{kind}, session)
	b = binary.BigEndian.AppendUint64(b, seq)
	return append(b, rest...)
}

// Status says what became of a request.
type Status byte

// All but Done mean that the request has changed nothing.
const (
	// Done means that the request has run, now or before.
	Done Status = iota + 1
	// Expired means that the session does not exist, or no longer.
	Expired
	// Superseded means that the session has run a later command.
	Superseded
	// Malformed means that the request comes from none of the functions above.
	Malformed
)

// Answer is the outcome of a request.
type Answer struct {
	Status  Status
	Session uint64
	Result  []byte // of the command, if Done
}

func (a Answer) encode() []byte {
	return append(binary.BigEndian.AppendUint64([]byte{byte(a.Status)}, a.Session), a.Result...)
}

// DecodeAnswer reads what Apply has returned.
func DecodeAnswer(b []byte) Answer {
	return Answer{Status: Status(b[0]), Session: binary.BigEndian.Uint64(b[1:]), Result: b[9:]}
}

// Apply runs a request, unless it has run before, and returns the encoded Answer. It
// accepts any bytes: a panic would stop every member, and again after each restart.
func (s *Sessions) Apply(index uint64, request []byte) []byte {
	if len(request) < headerSize {
		return Answer{Status: Malformed}.encode()
	}
	kind, id, seq, command := request[0], binary.BigEndian.Uint64(request[1:]), binary.BigEndian.Uint64(request[9:]), request[headerSize:]
	if kind == kindOpen {
		s.open[index] = last{}
		return Answer{Status: Done, Session: index}.encode()
	}
	previous, ok := s.open[id]
	switch {
	case !ok:
		return Answer{Status: Expired, Session: id}.encode()
	case kind == kindClose:
		delete(s.open, id)
		return Answer{Status: Done, Session: id}.encode()
	case kind != kindCommand || seq == 0:
		return Answer{Status: Malformed, Session: id}.encode()
	case seq < previous.seq:
		return Answer{Status: Superseded, Session: id}.encode()
	case seq > previous.seq:
		previous = last{seq, s.service.Apply(index, command)}
		s.open[id] = previous
	}
	return Answer{Status: Done, Session: id, Result: previous.result}.encode()
}

// Snapshot returns the sessions and the state of the service. A member that starts from a
// snapshot must know what has run, or it would run a repeated command again.
func (s *Sessions) Snapshot() []byte {
	b := binary.BigEndian.AppendUint64(nil, uint64(len(s.open)))
	for _, id := range slices.Sorted(maps.Keys(s.open)) {
		l := s.open[id]
		b = binary.BigEndian.AppendUint64(b, id)
		b = binary.BigEndian.AppendUint64(b, l.seq)
		b = binary.BigEndian.AppendUint64(b, uint64(len(l.result)))
		b = append(b, l.result...)
	}
	return append(b, s.service.Snapshot()...)
}

// Restore replaces everything with the state in a snapshot.
func (s *Sessions) Restore(state []byte) {
	next := func() uint64 {
		v := binary.BigEndian.Uint64(state)
		state = state[8:]
		return v
	}
	s.open = map[uint64]last{}
	for range next() {
		id, seq, n := next(), next(), next()
		s.open[id] = last{seq, bytes.Clone(state[:n])}
		state = state[n:]
	}
	s.service.Restore(state)
}
