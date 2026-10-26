package server

import (
	"os"
	"path/filepath"
	"slices"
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

// recorder notes what happens to files, in order.
type recorder struct {
	store.Dir
	log []string
}

type recordedFile struct {
	store.File
	r *recorder
}

func (r *recorder) Create(name string) (store.File, error) {
	f, err := r.Dir.Create(name)
	return recordedFile{f, r}, err
}

func (f recordedFile) Sync() error {
	f.r.log = append(f.r.log, "sync")
	return f.File.Sync()
}

func (r *recorder) Rename(from, to string) error {
	r.log = append(r.log, "rename")
	return r.Dir.Rename(from, to)
}

func (r *recorder) SyncDir() error {
	r.log = append(r.log, "sync directory")
	return r.Dir.SyncDir()
}

func TestIdentityIsDurable(t *testing.T) {
	r := &recorder{Dir: store.Dir(t.TempDir())}
	want := []string{"sync", "rename", "sync directory"}
	for _, start := range []string{"first", "second"} {
		r.log = nil
		if _, err := loadIdentity(r); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(r.log, want) {
			t.Errorf("the %s start does %v, want %v", start, r.log, want)
		}
	}
}
