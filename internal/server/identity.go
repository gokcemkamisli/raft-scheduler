package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"

	"github.com/gokcemkamisli/raft-scheduler/internal/raft"
	"github.com/gokcemkamisli/raft-scheduler/internal/store"
)

const identityFile = "identity.json"

// identity belongs to a data directory, not to a host: a member with an empty disk has
// forgotten its votes and must not come back under its old ID.
type identity struct {
	Member  raft.MemberID `json:"member"`
	Cluster uint64        `json:"cluster"` // 0 until the member joins one, then for good
}

// loadIdentity creates the identity of a new directory. It writes an old one again, because after
// a failed sync it may be only in the page cache.
func loadIdentity(dir store.FS) (identity, error) {
	var id identity
	data, err := dir.ReadFile(identityFile)
	if errors.Is(err, fs.ErrNotExist) {
		id.Member = raft.MemberID(1 + rand.Uint64N(1<<63))
		return id, id.save(dir)
	}
	if err != nil {
		return id, err
	}
	if err := json.Unmarshal(data, &id); err != nil || id.Member == 0 {
		return id, fmt.Errorf("%s is damaged: %q", identityFile, data)
	}
	return id, id.save(dir)
}

func (id identity) save(dir store.FS) error {
	data, err := json.Marshal(id)
	if err != nil {
		return err
	}
	const temporary = identityFile + ".tmp"
	f, err := dir.Create(temporary)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := dir.Rename(temporary, identityFile); err != nil {
		return err
	}
	return dir.SyncDir()
}
