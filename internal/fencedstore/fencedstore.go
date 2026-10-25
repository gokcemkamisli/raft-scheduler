// Package fencedstore is an outside resource that respects fencing tokens.
package fencedstore

import (
	"fmt"
	"sync"
)

type Store struct {
	mu      sync.Mutex
	records map[string]Record
}

type Record struct {
	Token uint64
	Value string
}

func New() *Store { return &Store{records: map[string]Record{}} }

// Write refuses a token lower than one it has seen. The same token may write again, because an
// attempt may repeat a write whose answer was lost.
func (s *Store) Write(key string, r Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seen := s.records[key].Token; r.Token < seen {
		return fmt.Errorf("token %d is older than %d", r.Token, seen)
	}
	s.records[key] = r
	return nil
}

func (s *Store) Read(key string) Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.records[key]
}
