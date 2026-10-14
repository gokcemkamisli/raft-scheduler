// Package store keeps the durable state of a member in files.
package store

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

// FS is one flat directory. Creating and renaming a file is durable only after
// SyncDir, its content only after File.Sync.
type FS interface {
	// ReadFile returns an error that matches fs.ErrNotExist for a missing file.
	ReadFile(name string) ([]byte, error)
	// Create opens an empty file for appending and replaces an existing one.
	Create(name string) (File, error)
	Rename(from, to string) error
	SyncDir() error
}

// File is a file open for appending.
type File interface {
	io.Writer
	Sync() error
}

// Dir is an FS in a directory of the operating system.
type Dir string

// ReadFile implements FS.
func (d Dir) ReadFile(name string) ([]byte, error) { return os.ReadFile(d.path(name)) }

// Create implements FS.
func (d Dir) Create(name string) (File, error) { return os.Create(d.path(name)) }

// Rename implements FS.
func (d Dir) Rename(from, to string) error { return os.Rename(d.path(from), d.path(to)) }

// SyncDir implements FS.
func (d Dir) SyncDir() error {
	f, err := os.Open(string(d))
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (d Dir) path(name string) string { return filepath.Join(string(d), name) }
