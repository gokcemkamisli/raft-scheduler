package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

func TestIdentityBelongsToTheDirectory(t *testing.T) {
	dir := store.Dir(t.TempDir())
	first, err := loadIdentity(dir)
	if err != nil || first.Member == 0 || first.Cluster != 0 {
		t.Fatalf("new identity = %+v, %v", first, err)
	}
	first.Cluster = 7
	if err := first.save(dir); err != nil {
		t.Fatal(err)
	}
	if again, err := loadIdentity(dir); err != nil || again != first {
		t.Errorf("identity = %+v, %v; want %+v", again, err, first)
	}
	if other, err := loadIdentity(store.Dir(t.TempDir())); err != nil || other.Member == first.Member {
		t.Errorf("another directory has identity %+v, %v", other, err)
	}
}

func TestDamagedIdentityIsNotReplaced(t *testing.T) {
	dir := t.TempDir()
	for _, content := range []string{"", "{", "{}"} {
		if err := os.WriteFile(filepath.Join(dir, identityFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if id, err := loadIdentity(store.Dir(dir)); err == nil {
			t.Errorf("%q was accepted as %+v", content, id)
		}
	}
}
