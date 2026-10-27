package raft

import (
	"fmt"
	"slices"
)

// raftLog may start before the end of the snapshot, so that a short outage of a follower needs
// no snapshot.
type raftLog struct {
	// entries[0] is the entry before the first one. Only its index and term are meaningful.
	entries []Entry

	// configurations begins with the one at the base or a later one in the snapshot. The last
	// one is in effect as soon as it is appended (§6).
	configurations []configurationAt

	unsaved uint64
}

// entryOverhead makes entries without data count, too.
const entryOverhead = 64

type configurationAt struct {
	index uint64
	Configuration
}

func newLog(s State) *raftLog {
	base, entries := Entry{Index: s.Snapshot.LastIncludedIndex, Term: s.Snapshot.LastIncludedTerm}, s.Entries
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

func (l *raftLog) configurationIndex() uint64 {
	return l.configurations[len(l.configurations)-1].index
}

// previousConfiguration is certain only while the latest one is not known to be committed.
func (l *raftLog) previousConfiguration() Configuration {
	return l.configurations[len(l.configurations)-2].Configuration
}

func (l *raftLog) at(index uint64) (Entry, bool) {
	if index < l.base() || index > l.last().Index {
		return Entry{}, false
	}
	return l.entries[index-l.base()], true
}

func (l *raftLog) between(first, last uint64) []Entry {
	lo, hi := first-l.base(), last+1-l.base()
	return l.entries[lo:hi:hi]
}

// from stops after the entry that reaches maxBytes, but returns at least one if there is any.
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

func (l *raftLog) truncate(index uint64) {
	// Entries handed out earlier share the old array, so it must not be reused.
	n := index - l.base()
	l.entries = l.entries[:n:n]
	for l.configurations[len(l.configurations)-1].index >= index {
		l.configurations = l.configurations[:len(l.configurations)-1]
	}
	l.unsaved = min(l.unsaved, index)
}

func (l *raftLog) configurationAt(index uint64) Configuration {
	i := len(l.configurations) - 1
	for l.configurations[i].index > index {
		i--
	}
	return l.configurations[i].Configuration
}

// baseFor returns where a log that ends at last and holds at most maxBytes starts.
func (l *raftLog) baseFor(last uint64, maxBytes int) uint64 {
	base := last
	for base > l.base() {
		maxBytes -= entryOverhead + len(l.entries[base-l.base()].Data)
		if maxBytes < 0 {
			break
		}
		base--
	}
	return base
}

func (l *raftLog) compact(base uint64) {
	l.entries = slices.Clone(l.entries[base-l.base():])
	for len(l.configurations) > 1 && l.configurations[1].index <= base {
		l.configurations = l.configurations[1:]
	}
}

func (l *raftLog) firstOfTerm(index uint64) uint64 {
	term := l.entries[index-l.base()].Term
	for index > l.base()+1 && l.entries[index-1-l.base()].Term == term {
		index--
	}
	return index
}

func (l *raftLog) lastOfTerm(term uint64) uint64 {
	for i := len(l.entries) - 1; i >= 0 && l.entries[i].Term >= term; i-- {
		if l.entries[i].Term == term {
			return l.entries[i].Index
		}
	}
	return 0
}
