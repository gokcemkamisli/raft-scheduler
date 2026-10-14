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
	opFinish  diskOp = "write the rest"
	opSync    diskOp = "sync"
	opRename  diskOp = "rename"
	opRemove  diskOp = "remove"
	opSyncDir diskOp = "syncdir"
)

const sectorSize = 512

// disk is a store.FS that knows what a power loss would leave.
type disk struct {
	// before runs before each operation and may crash the member.
	before func(op diskOp, name string)
	// synced runs when content has become durable, together with the file's name.
	synced func(name string, added []byte)

	files map[string]*file // what the process sees
	// durable is the directory at the last SyncDir, pending the changes since.
	durable map[string]*file
	pending []change
}

// change is a change of the directory that concerns one file.
type change struct {
	file  *file
	apply func(dir map[string]*file)
}

type file struct {
	disk    *disk
	name    string
	content []byte
	durable int // the length that is certain to survive
	// reported is the length that synced has been told about.
	reported int
}

func newDisk() *disk { return &disk{files: map[string]*file{}, durable: map[string]*file{}} }

// certain returns a disk with nothing but what is certain to survive.
func (d *disk) certain() *disk {
	c := newDisk()
	for name, f := range d.durable {
		c.files[name] = &file{content: f.content[:f.durable]}
	}
	return c
}

func (d *disk) List() ([]string, error) { return sortedKeys(d.files), nil }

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
	d.change(f, func(dir map[string]*file) { dir[name] = f })
	return f, nil
}

func (d *disk) Rename(from, to string) error {
	d.before(opRename, from)
	f, ok := d.files[from]
	if !ok {
		return fmt.Errorf("rename %s: %w", from, fs.ErrNotExist)
	}
	f.name = to
	// The change concerns this file, not whatever has the name after a crash.
	d.change(f, func(dir map[string]*file) {
		dir[to] = f
		delete(dir, from)
	})
	return nil
}

func (d *disk) Remove(name string) error {
	d.before(opRemove, name)
	f := d.files[name]
	d.change(f, func(dir map[string]*file) {
		if dir[name] == f {
			delete(dir, name)
		}
	})
	return nil
}

func (d *disk) SyncDir() error {
	d.before(opSyncDir, "")
	for _, c := range d.pending {
		c.apply(d.durable)
	}
	for _, c := range d.pending {
		c.file.report()
	}
	d.pending = nil
	return nil
}

func (d *disk) change(f *file, apply func(dir map[string]*file)) {
	apply(d.files)
	d.pending = append(d.pending, change{f, apply})
}

func (f *file) Write(p []byte) (int, error) {
	// A process can stop in the middle of a write, and not only between sectors.
	half := len(p) * 2 / 5
	f.disk.before(opWrite, f.name)
	f.content = append(f.content, p[:half]...)
	f.disk.before(opFinish, f.name)
	f.content = append(f.content, p[half:]...)
	return len(p), nil
}

func (f *file) Sync() error {
	f.disk.before(opSync, f.name)
	f.durable = len(f.content)
	f.report()
	return nil
}

func (f *file) Close() error { return nil }

func (f *file) report() {
	if f.disk.durable[f.name] == f && f.reported < f.durable {
		added := f.content[f.reported:f.durable]
		f.reported = f.durable
		f.disk.synced(f.name, added)
	}
}

// losePower keeps a random subset of the unsynced directory changes and sectors.
func (d *disk) losePower(r *rand.Rand) {
	for _, c := range d.pending {
		if r.IntN(2) == 0 {
			c.apply(d.durable)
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
		end := min(at+sectorSize, len(f.content))
		if r.IntN(2) == 0 {
			clear(f.content[at:end])
		} else {
			kept = end
		}
	}
	// The file may end anywhere after the last sector that was kept.
	f.content = f.content[:kept+r.IntN(len(f.content)-kept+1)]
	f.durable, f.reported = len(f.content), len(f.content)
}
