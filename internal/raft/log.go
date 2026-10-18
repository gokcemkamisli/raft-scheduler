package raft

import (
	"fmt"
	"slices"
)

// raftLog is the end of the log, in memory. It starts at or before the end of the
// snapshot, so that a short outage of a follower needs no snapshot.
type raftLog struct {
	// entries[0] stands for the entry before the first one that is still there. Only
	// its index and term are meaningful.
	entries []Entry

	// configurations holds the configuration at the base or a later one that the
	// snapshot includes, followed by every newer one in the log. The last one is in
	// effect as soon as it is appended (§6).
	configurations []configurationAt

	// unsaved is the first index that has not been handed out for writing.
	unsaved uint64
}

type configurationAt struct {
	index uint64
	Configuration
}

func newLog(s State) *raftLog {
	base, entries := Entry{Index: s.Snapshot.LastIncludedIndex, Term: s.Snapshot.LastIncludedTerm}, s.Entries
	// The store may still have entries that the snapshot includes. The first of them is
	// then the base.
	if len(entries) > 0 && entries[0].Index <= base.Index {
		base, entries = entries[0], entries[1:]
	}
	l := &raftLog{
		entries:        []Entry{base},
		configurations: []configurationAt{{s.Snapshot.LastIncludedIndex, s.Snapshot.Configuration}},
	}
	for _, e := range entries {
		l.append(e)
	}
	l.unsaved = l.last().Index + 1
	return l
}

func (l *raftLog) base() uint64 { return l.entries[0].Index }
func (l *raftLog) last() Entry  { return l.entries[len(l.entries)-1] }

func (l *raftLog) configuration() Configuration {
	return l.configurations[len(l.configurations)-1].Configuration
}

// configurationIndex returns the index of the latest configuration.
func (l *raftLog) configurationIndex() uint64 {
	return l.configurations[len(l.configurations)-1].index
}

// previousConfiguration returns the configuration before the latest one. The log is only
// certain to hold it while the latest one is not known to be committed.
func (l *raftLog) previousConfiguration() Configuration {
	return l.configurations[len(l.configurations)-2].Configuration
}

// at returns the entry at index, or false if the log does not hold it. For the
// base only index and term are meaningful.
func (l *raftLog) at(index uint64) (Entry, bool) {
	if index < l.base() || index > l.last().Index {
		return Entry{}, false
	}
	return l.entries[index-l.base()], true
}

// between returns the entries from first to last, or none if last is first-1.
func (l *raftLog) between(first, last uint64) []Entry {
	lo, hi := first-l.base(), last+1-l.base()
	return l.entries[lo:hi:hi]
}

// from returns the entries from first on. It stops after the one that brings their
// data to maxBytes, so there is at least one if the log has any, and with maxBytes 0
// no more than that.
func (l *raftLog) from(first uint64, maxBytes int) []Entry {
	entries, size := l.between(first, l.last().Index), 0
	for i, e := range entries {
		if size += len(e.Data); size >= maxBytes {
			return entries[: i+1 : i+1]
		}
	}
	return entries
}

func (l *raftLog) append(e Entry) {
	if e.Index != l.last().Index+1 {
		panic(fmt.Sprintf("raft: append of entry %d after %d", e.Index, l.last().Index))
	}
	if e.Kind == EntryConfiguration && e.Index > l.configurations[0].index {
		c, err := DecodeConfiguration(e.Data)
		if err != nil {
			panic(fmt.Sprintf("raft: entry %d: %v", e.Index, err))
		}
		l.configurations = append(l.configurations, configurationAt{e.Index, c})
	}
	l.entries = append(l.entries, e)
}

// truncate removes the entries from index on. A configuration among them stops
// being in effect.
func (l *raftLog) truncate(index uint64) {
	// Entries handed out earlier share the old array, so it must not be reused.
	n := index - l.base()
	l.entries = l.entries[:n:n]
	for l.configurations[len(l.configurations)-1].index >= index {
		l.configurations = l.configurations[:len(l.configurations)-1]
	}
	l.unsaved = min(l.unsaved, index)
}

// configurationAt returns the configuration that is in effect at an applied index. Such an
// index is never before the first of the configurations.
func (l *raftLog) configurationAt(index uint64) Configuration {
	i := len(l.configurations) - 1
	for l.configurations[i].index > index {
		i--
	}
	return l.configurations[i].Configuration
}

// compact forgets the entries up to base, but remembers the term of the last one.
func (l *raftLog) compact(base uint64) {
	l.entries = slices.Clone(l.entries[base-l.base():])
	for len(l.configurations) > 1 && l.configurations[1].index <= base {
		l.configurations = l.configurations[1:]
	}
}

// firstOfTerm returns the first index in the log with the same term as the entry at
// index.
func (l *raftLog) firstOfTerm(index uint64) uint64 {
	term := l.entries[index-l.base()].Term
	for index > l.base()+1 && l.entries[index-1-l.base()].Term == term {
		index--
	}
	return index
}

// lastOfTerm returns the last index with the given term, or 0.
func (l *raftLog) lastOfTerm(term uint64) uint64 {
	for i := len(l.entries) - 1; i >= 0 && l.entries[i].Term >= term; i-- {
		if l.entries[i].Term == term {
			return l.entries[i].Index
		}
	}
	return 0
}
