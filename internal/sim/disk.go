package sim

import (
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"

	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

// diskOp is an operation at which a member can crash.
type diskOp string

const (
	opCreate  diskOp = "create"
	opWrite   diskOp = "write"
	opSync    diskOp = "sync"
	opRename  diskOp = "rename"
	opSyncDir diskOp = "syncdir"
)

const sectorSize = 512

// disk is a store.FS that knows what a power loss would leave.
type disk struct {
	// before runs before each operation and may crash the member.
	before func(op diskOp, name string)
	// synced runs after a file sync with the bytes that have become durable.
	synced func(added []byte)

	files map[string]*file // what the process sees
	// durable is the directory at the last SyncDir, pending the changes since.
	durable map[string]*file
	pending []func(dir map[string]*file)
}

type file struct {
	disk    *disk
	name    string
	content []byte
	durable int // the length that is certain to survive
}

func newDisk() *disk { return &disk{files: map[string]*file{}, durable: map[string]*file{}} }

func (d *disk) ReadFile(name string) ([]byte, error) {
	f, ok := d.files[name]
	if !ok {
		return nil, fmt.Errorf("read %s: %w", name, fs.ErrNotExist)
	}
	return append([]byte(nil), f.content...), nil
}

func (d *disk) Create(name string) (store.File, error) {
	d.before(opCreate, name)
	f := &file{disk: d, name: name}
	d.change(func(dir map[string]*file) { dir[name] = f })
	return f, nil
}

func (d *disk) Rename(from, to string) error {
	d.before(opRename, from)
	d.change(func(dir map[string]*file) {
		if f, ok := dir[from]; ok {
			dir[to] = f
			delete(dir, from)
		}
	})
	return nil
}

func (d *disk) SyncDir() error {
	d.before(opSyncDir, "")
	d.durable, d.pending = maps.Clone(d.files), nil
	return nil
}

func (d *disk) change(apply func(dir map[string]*file)) {
	apply(d.files)
	d.pending = append(d.pending, apply)
}

func (f *file) Write(p []byte) (int, error) {
	f.disk.before(opWrite, f.name)
	f.content = append(f.content, p...)
	return len(p), nil
}

func (f *file) Sync() error {
	f.disk.before(opSync, f.name)
	added := f.content[f.durable:]
	f.durable = len(f.content)
	f.disk.synced(added)
	return nil
}

// losePower keeps a random subset of the unsynced directory changes and sectors.
func (d *disk) losePower(r *rand.Rand) {
	for _, change := range d.pending {
		if r.IntN(2) == 0 {
			change(d.durable)
		}
	}
	d.files, d.pending = maps.Clone(d.durable), nil
	for _, name := range sortedKeys(d.files) {
		d.files[name].tear(r)
	}
}

func (f *file) tear(r *rand.Rand) {
	kept := f.durable
	for at := f.durable; at < len(f.content); at += sectorSize {
		if r.IntN(2) == 0 {
			clear(f.content[at : at+sectorSize])
		} else {
			kept = at + sectorSize
		}
	}
	// The file size may or may not have grown over the lost sectors at the end.
	if r.IntN(2) == 0 {
		f.content = f.content[:kept]
	}
	f.durable = len(f.content)
}
