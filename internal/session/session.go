// Package session runs each command of a client at most once, although clients repeat
// commands whose answer they have not seen (Raft thesis §6.3).
package session

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"
	"time"
)

// Service is what the commands are for. Apply must depend on nothing but the commands
// applied before.
type Service interface {
	// Apply returns an empty result if the command has found nothing to do. Such a command
	// can run again under the same number.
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

// Settings are the same on every member and never change, because Apply decides with them.
type Settings struct {
	Clients, Workers int           // how many may have a session
	Timeout          time.Duration // after the last command of a session
}

// DefaultSettings returns the limits of docs/design.md, sections 7.1 and 7.4.
func DefaultSettings() Settings { return Settings{Clients: 5000, Workers: 5000, Timeout: time.Hour} }

// Owner says who has a session. Workers have places of their own, or clients could keep out
// the workers whose results would let the clients go on.
type Owner byte

// The owners of sessions.
const (
	Client Owner = iota + 1
	Worker
)

// New returns a state machine without sessions.
func New(settings Settings, s Service) *Sessions {
	return &Sessions{settings: settings, service: s, open: map[uint64]session{}, count: map[Owner]int{}}
}

// Kind says what a Request does. The functions below describe each kind.
type Kind byte

// The kinds of requests.
const (
	KindOpen Kind = iota + 1
	KindClose
	KindCommand
	KindExpire
	KindUnnumbered
)

// headerSize is the size of the kind, the session and seq.
const headerSize = 1 + 8 + 8

// Open returns the request for a new session. A repeated one opens another session.
func Open(o Owner) []byte { return encode(KindOpen, 0, 0, []byte{byte(o)}) }

// Close returns the request to end a session. If it is repeated, the answer is Expired.
func Close(session uint64) []byte { return encode(KindClose, session, 0, nil) }

// Command returns the request to run a command. The first one of a session has seq 1,
// each new one the next number, and a repeated one the same.
func Command(session, seq uint64, command []byte) []byte {
	return encode(KindCommand, session, seq, command)
}

// Expire returns the request to end a session that has been idle for too long. Only the
// leader measures that.
func Expire(t Timer) []byte { return encode(KindExpire, t.Session, t.Activity, nil) }

// Unnumbered returns the request to run a command outside of any session. It may run more
// than once.
func Unnumbered(command []byte) []byte { return encode(KindUnnumbered, 0, 0, command) }

func encode(kind Kind, session, seq uint64, rest []byte) []byte {
	b := binary.BigEndian.AppendUint64([]byte{byte(kind)}, session)
	b = binary.BigEndian.AppendUint64(b, seq)
	return append(b, rest...)
}

// Request is a decoded request.
type Request struct {
	Kind         Kind
	Session, Seq uint64
	Rest         []byte // the command, or for KindOpen the Owner
}

// DecodeRequest reads what one of the functions above has returned. It reports false for
// anything too short to be one.
func DecodeRequest(b []byte) (Request, bool) {
	if len(b) < headerSize {
		return Request{}, false
	}
	return Request{Kind(b[0]), binary.BigEndian.Uint64(b[1:]), binary.BigEndian.Uint64(b[9:]), b[headerSize:]}, true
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
	// Full means that there is no place for another session now.
	Full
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

// touch stores a session and starts its timeout again.
func (s *Sessions) touch(index, id uint64, changed session) {
	changed.activity = index
	s.open[id] = changed
	s.newTimers = append(s.newTimers, Timer{id, index})
}

// Settled reports whether a command would be answered without running, because it has
// run, or because its session has ended or moved on.
func (s *Sessions) Settled(id, seq uint64) bool {
	current, ok := s.open[id]
	return !ok || seq < current.seq || seq == current.seq && len(current.result) > 0
}

func (s *Sessions) ids() []uint64 { return slices.Sorted(maps.Keys(s.open)) }

// Timer is the timeout of a session since its last activity.
type Timer struct{ Session, Activity uint64 }

// Armed returns the timeouts of all sessions.
func (s *Sessions) Armed() (timers []Timer) {
	for _, id := range s.ids() {
		timers = append(timers, Timer{id, s.open[id].activity})
	}
	return timers
}

// TakeNew returns the timers that were armed since the last call. Some may no longer be.
func (s *Sessions) TakeNew() []Timer {
	timers := s.newTimers
	s.newTimers = nil
	return timers
}

// Duration returns how long a timer takes, or false if it is not armed.
func (s *Sessions) Duration(t Timer) (time.Duration, bool) {
	current, ok := s.open[t.Session]
	return s.settings.Timeout, ok && current.activity == t.Activity
}

// Snapshot returns the sessions and the state of the service. A member that starts from a
// snapshot must know what has run, or it would run a repeated command again.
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

// Restore replaces everything with the state in a snapshot.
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
