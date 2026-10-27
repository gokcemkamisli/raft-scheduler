// Package session runs each command at most once, although clients repeat commands whose
// answer they have not seen (Raft thesis §6.3).
package session

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"
	"time"
)

// Service must depend on nothing but the commands applied before.
type Service interface {
	// Apply returns an empty result if the command found nothing to do. It can then run again
	// under the same number.
	Apply(index uint64, command []byte) (result []byte)
	// Snapshot must return equal encodings for equal states.
	Snapshot() []byte
	Restore(state []byte)
}

// Sessions stores only the last result of each session, because a client has one command
// outstanding at a time.
type Sessions struct {
	settings Settings
	service  Service
	open     map[uint64]session // by ID, which is the index of the entry that opened it
	count    map[Owner]int      // of the open sessions

	newTimers []Timer
}

type session struct {
	owner    Owner
	activity uint64 // index of the entry that opened it or ran its newest command
	seq      uint64 // of that command, or 0
	result   []byte // of that command, empty if it has found nothing to do
}

// Settings must be the same on every member and never change, because Apply decides with them.
type Settings struct {
	Clients, Workers int           // how many may have a session
	Timeout          time.Duration // after the last command of a session
}

func DefaultSettings() Settings { return Settings{Clients: 5000, Workers: 5000, Timeout: time.Hour} }

// Owner separates the places of workers from those of clients, who could otherwise keep out
// the workers that they wait for.
type Owner byte

const (
	Client Owner = iota + 1
	Worker
)

func New(settings Settings, s Service) *Sessions {
	return &Sessions{settings: settings, service: s, open: map[uint64]session{}, count: map[Owner]int{}}
}

type Kind byte

const (
	KindOpen Kind = iota + 1
	KindClose
	KindCommand
	KindExpire
	KindUnnumbered
)

const headerSize = 1 + 8 + 8

// Open opens another session if it is repeated.
func Open(o Owner) []byte { return encode(KindOpen, 0, 0, []byte{byte(o)}) }

func Close(session uint64) []byte { return encode(KindClose, session, 0, nil) }

// Command has seq 1 for the first command of a session, and the same seq for a repeated one.
func Command(session, seq uint64, command []byte) []byte {
	return encode(KindCommand, session, seq, command)
}

func Expire(t Timer) []byte { return encode(KindExpire, t.Session, t.Activity, nil) }

// Unnumbered commands belong to no session and may run more than once.
func Unnumbered(command []byte) []byte { return encode(KindUnnumbered, 0, 0, command) }

func encode(kind Kind, session, seq uint64, rest []byte) []byte {
	b := binary.BigEndian.AppendUint64([]byte{byte(kind)}, session)
	b = binary.BigEndian.AppendUint64(b, seq)
	return append(b, rest...)
}

type Request struct {
	Kind         Kind
	Session, Seq uint64
	Rest         []byte // the command, or for KindOpen the Owner
}

func DecodeRequest(b []byte) (Request, bool) {
	if len(b) < headerSize {
		return Request{}, false
	}
	return Request{Kind(b[0]), binary.BigEndian.Uint64(b[1:]), binary.BigEndian.Uint64(b[9:]), b[headerSize:]}, true
}

type Status byte

const (
	Done Status = iota + 1
	Expired
	// Superseded means that the session has run a later command.
	Superseded
	Full
	Malformed
)

type Answer struct {
	Status  Status
	Session uint64
	Result  []byte // of the command, if Done
}

func (a Answer) encode() []byte {
	return append(binary.BigEndian.AppendUint64([]byte{byte(a.Status)}, a.Session), a.Result...)
}

func DecodeAnswer(b []byte) Answer {
	return Answer{Status: Status(b[0]), Session: binary.BigEndian.Uint64(b[1:]), Result: b[9:]}
}

// Apply accepts any bytes: a panic would stop every member, and again after each restart.
func (s *Sessions) Apply(index uint64, request []byte) []byte {
	r, ok := DecodeRequest(request)
	if !ok {
		return Answer{Status: Malformed}.encode()
	}
	kind, id, seq := r.Kind, r.Session, r.Seq
	current, ok := s.open[id]
	switch {
	case kind == KindOpen:
		return s.openSession(index, r.Rest).encode()
	case kind == KindUnnumbered:
		return Answer{Status: Done, Result: s.service.Apply(index, r.Rest)}.encode()
	case !ok:
		return Answer{Status: Expired, Session: id}.encode()
	case kind == KindExpire && seq != current.activity:
		return Answer{Status: Superseded, Session: id}.encode()
	case kind == KindExpire, kind == KindClose:
		delete(s.open, id)
		s.count[current.owner]--
		return Answer{Status: Done, Session: id}.encode()
	case kind != KindCommand || seq == 0:
		return Answer{Status: Malformed, Session: id}.encode()
	case seq < current.seq:
		return Answer{Status: Superseded, Session: id}.encode()
	case seq > current.seq || len(current.result) == 0:
		current.seq, current.result = seq, s.service.Apply(index, r.Rest)
		s.touch(index, id, current)
	}
	return Answer{Status: Done, Session: id, Result: current.result}.encode()
}

func (s *Sessions) openSession(index uint64, owner []byte) Answer {
	if len(owner) != 1 {
		return Answer{Status: Malformed}
	}
	o, limit := Owner(owner[0]), 0
	switch o {
	case Client:
		limit = s.settings.Clients
	case Worker:
		limit = s.settings.Workers
	default:
		return Answer{Status: Malformed}
	}
	if s.count[o] >= limit {
		return Answer{Status: Full}
	}
	s.count[o]++
	s.touch(index, index, session{owner: o})
	return Answer{Status: Done, Session: index}
}

func (s *Sessions) touch(index, id uint64, changed session) {
	changed.activity = index
	s.open[id] = changed
	s.newTimers = append(s.newTimers, Timer{id, index})
}

// Settled reports whether a command would be answered without running.
func (s *Sessions) Settled(id, seq uint64) bool {
	current, ok := s.open[id]
	return !ok || seq == 0 || seq < current.seq || seq == current.seq && len(current.result) > 0
}

func (s *Sessions) ids() []uint64 { return slices.Sorted(maps.Keys(s.open)) }

type Timer struct{ Session, Activity uint64 }

func (s *Sessions) Armed() (timers []Timer) {
	for _, id := range s.ids() {
		timers = append(timers, Timer{id, s.open[id].activity})
	}
	return timers
}

// TakeNew returns the timers armed since the last call. Some may no longer be.
func (s *Sessions) TakeNew() []Timer {
	timers := s.newTimers
	s.newTimers = nil
	return timers
}

// Duration returns false if the timer is not armed.
func (s *Sessions) Duration(t Timer) (time.Duration, bool) {
	current, ok := s.open[t.Session]
	return s.settings.Timeout, ok && current.activity == t.Activity
}

func (s *Sessions) Snapshot() []byte {
	var b []byte
	add := func(values ...uint64) {
		for _, v := range values {
			b = binary.BigEndian.AppendUint64(b, v)
		}
	}
	add(uint64(s.settings.Clients), uint64(s.settings.Workers), uint64(s.settings.Timeout), uint64(len(s.open)))
	for _, id := range s.ids() {
		o := s.open[id]
		add(id, uint64(o.owner), o.activity, o.seq, uint64(len(o.result)))
		b = append(b, o.result...)
	}
	return append(b, s.service.Snapshot()...)
}

func (s *Sessions) Restore(state []byte) {
	next := func() uint64 {
		v := binary.BigEndian.Uint64(state)
		state = state[8:]
		return v
	}
	s.settings = Settings{Clients: int(next()), Workers: int(next()), Timeout: time.Duration(next())}
	s.open, s.count, s.newTimers = map[uint64]session{}, map[Owner]int{}, nil
	for range next() {
		id, o := next(), session{owner: Owner(next()), activity: next(), seq: next()}
		n := next()
		o.result = bytes.Clone(state[:n])
		s.open[id], state = o, state[n:]
		s.count[o.owner]++
	}
	s.service.Restore(state)
}
