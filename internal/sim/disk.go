package sim

import (
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"strings"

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

const (
	sectorSize = 512
	pageSize   = 4096
)

// disk is a store.FS that knows what a power loss would leave.
type disk struct {
	// before runs before each operation. It may crash the member, or return an error
	// with which the operation fails.
	before func(op diskOp, name string) error
	// rand decides what a failed directory sync has made durable.
	rand *rand.Rand
	// synced runs when content has become durable, together with the file's name.
	synced func(name string, added []byte)

	files  map[string]*file // what the process sees
	newest *file            // the last one synced under its name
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
	// syncFailed is set forever by a failed sync. The kernel may have marked the pages
	// clean, so later syncs succeed without writing them.
	syncFailed bool
	// reported is the length that synced has been told about, under this name.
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
	if err := d.before(opCreate, name); err != nil {
		return nil, err
	}
	f := &file{disk: d, name: name}
	d.change(f, func(dir map[string]*file) { dir[name] = f })
	return f, nil
}

func (d *disk) Rename(from, to string) error {
	if err := d.before(opRename, from); err != nil {
		return err
	}
	f, ok := d.files[from]
	if !ok {
		return fmt.Errorf("rename %s: %w", from, fs.ErrNotExist)
	}
	f.name, f.reported = to, 0
	// The change concerns this file, not whatever has the name after a crash.
	d.change(f, func(dir map[string]*file) {
		dir[to] = f
		delete(dir, from)
	})
	return nil
}

func (d *disk) Remove(name string) error {
	if err := d.before(opRemove, name); err != nil {
		return err
	}
	f := d.files[name]
	d.change(f, func(dir map[string]*file) {
		if dir[name] == f {
			delete(dir, name)
		}
	})
	return nil
}

func (d *disk) SyncDir() error {
	if err := d.before(opSyncDir, ""); err != nil {
		for _, c := range d.pending {
			if d.rand.IntN(2) == 0 {
				c.apply(d.durable)
			}
		}
		d.pending = nil
		return err
	}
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
	if err := f.disk.before(opWrite, f.name); err != nil {
		return 0, err
	}
	f.content = append(f.content, p[:half]...)
	if err := f.disk.before(opFinish, f.name); err != nil {
		return half, err
	}
	f.content = append(f.content, p[half:]...)
	return len(p), nil
}

func (f *file) Sync() error {
	if err := f.disk.before(opSync, f.name); err != nil {
		f.syncFailed = true
		return err
	}
	if !f.syncFailed {
		f.durable = len(f.content)
		f.report()
	}
	return nil
}

func (f *file) Close() error { return nil }

func (f *file) report() {
	if f.disk.durable[f.name] == f && f.reported < f.durable {
		added := f.content[f.reported:f.durable]
		f.reported = f.durable
		if strings.HasPrefix(f.name, "log-") {
			f.disk.newest = f
		}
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

// damage changes a bit of something that was synced. Half of the time it is in the last
// page of the newest segment, where damage is easily mistaken for a torn write.
func (d *disk) damage(r *rand.Rand) {
	f, from := d.newest, 0
	if f != nil {
		from = max(0, f.durable-pageSize)
	}
	if names := sortedKeys(d.durable); r.IntN(2) == 0 && len(names) > 0 {
		f, from = d.durable[names[r.IntN(len(names))]], 0
	}
	if f != nil && f.durable > from {
		f.content[from+r.IntN(f.durable-from)] ^= 1 << r.IntN(8)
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
	f.durable, f.reported, f.syncFailed = len(f.content), len(f.content), false
}
