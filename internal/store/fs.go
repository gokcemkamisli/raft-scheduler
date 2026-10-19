// Package store keeps the durable state of a member in files.
package store

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

// FS is one flat directory. Creating, renaming and removing are durable only after SyncDir,
// content only after File.Sync.
type FS interface {
	List() ([]string, error)
	ReadFile(name string) ([]byte, error)
	// Create replaces an existing file.
	Create(name string) (File, error)
	Rename(from, to string) error
	Remove(name string) error
	SyncDir() error
}

type File interface {
	io.WriteCloser
	Sync() error
}

type Dir string

func (d Dir) List() ([]string, error) {
	files, err := os.ReadDir(string(d))
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = f.Name()
	}
	return names, err
}

func (d Dir) ReadFile(name string) ([]byte, error) { return os.ReadFile(d.path(name)) }

func (d Dir) Create(name string) (File, error) { return os.Create(d.path(name)) }

func (d Dir) Rename(from, to string) error { return os.Rename(d.path(from), d.path(to)) }

func (d Dir) Remove(name string) error { return os.Remove(d.path(name)) }

func (d Dir) SyncDir() error {
	f, err := os.Open(string(d))
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (d Dir) path(name string) string { return filepath.Join(string(d), name) }
