package fencedstore

import "testing"

// Worker 1 has lost its lease with token 5, and worker 2 holds the task with token 9.
func TestTheNewerWriterWins(t *testing.T) {
	old, current := Record{5, "old"}, Record{9, "current"}

	t.Run("the old worker writes second", func(t *testing.T) {
		s := New()
		if err := s.Write("k", current); err != nil {
			t.Fatal(err)
		}
		if err := s.Write("k", old); err == nil {
			t.Error("the old write was accepted")
		}
		if got := s.Read("k"); got != current {
			t.Errorf("the store has %+v", got)
		}
	})

	t.Run("the old worker writes first", func(t *testing.T) {
		s := New()
		if err := s.Write("k", old); err != nil {
			t.Errorf("the store cannot know that the lease was lost, but refused: %v", err)
		}
		if err := s.Write("k", current); err != nil {
			t.Fatal(err)
		}
		if got := s.Read("k"); got != current {
			t.Errorf("the store has %+v", got)
		}
	})
}
