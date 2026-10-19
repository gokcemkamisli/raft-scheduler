package raft

import (
	"encoding/binary"
	"errors"
	"slices"
)

// Member is one member of a configuration. A learner counts in no quorum.
type Member struct {
	ID      MemberID
	Address string
	Learner bool
}

type Configuration struct {
	Members []Member
}

func (c Configuration) IsVoter(id MemberID) bool {
	return slices.ContainsFunc(c.Members, func(m Member) bool {
		return m.ID == id && !m.Learner
	})
}

func (c Configuration) HasQuorum(satisfies func(MemberID) bool) bool {
	voters, count := 0, 0
	for _, m := range c.Members {
		if m.Learner {
			continue
		}
		voters++
		if satisfies(m.ID) {
			count++
		}
	}
	return count > voters/2
}

func (c Configuration) Encode() []byte {
	var b []byte
	for _, m := range c.Members {
		b = binary.AppendUvarint(b, uint64(m.ID))
		if m.Learner {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		b = binary.AppendUvarint(b, uint64(len(m.Address)))
		b = append(b, m.Address...)
	}
	return b
}

func DecodeConfiguration(b []byte) (Configuration, error) {
	errMalformed := errors.New("malformed configuration")
	var c Configuration
	for len(b) > 0 {
		id, n := binary.Uvarint(b)
		if n <= 0 || n >= len(b) || b[n] > 1 {
			return Configuration{}, errMalformed
		}
		learner := b[n] == 1
		b = b[n+1:]
		size, n := binary.Uvarint(b)
		if n <= 0 || size > uint64(len(b)-n) {
			return Configuration{}, errMalformed
		}
		end := n + int(size)
		c.Members = append(c.Members, Member{ID: MemberID(id), Address: string(b[n:end]), Learner: learner})
		b = b[end:]
	}
	return c, nil
}
