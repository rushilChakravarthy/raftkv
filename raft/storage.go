package raft

import (
	"encoding/gob"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

// HardState is everything besides the snapshot that must survive a crash.
//
// Forgetting VotedFor could let a node vote twice in one term and elect two
// leaders. Forgetting log entries could lose data the client was told is safe.
type HardState struct {
	Term     uint64
	VotedFor int
	Entries  []Entry // entries after the snapshot
}

// Storage must not return from a Save until the data would survive power loss.
type Storage interface {
	Load() (HardState, Snapshot, error)
	SaveState(HardState) error
	SaveSnapshot(Snapshot) error
}

// FileStorage keeps two files in a directory. Each save writes a new file and
// renames it over the old one, so a crash leaves either the old version or the
// new version, never half of each.
//
// Rewriting the whole log on each save is simple but not fast. Snapshots keep
// the log short, which keeps the cost bounded.
type FileStorage struct{ dir string }

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &FileStorage{dir: dir}, nil
}

func (s *FileStorage) Load() (HardState, Snapshot, error) {
	var hs HardState
	var snap Snapshot
	if err := s.read("snapshot", &snap); err != nil {
		return hs, snap, err
	}
	err := s.read("state", &hs)
	return hs, snap, err
}

func (s *FileStorage) SaveState(hs HardState) error     { return s.write("state", hs) }
func (s *FileStorage) SaveSnapshot(snap Snapshot) error { return s.write("snapshot", snap) }

func (s *FileStorage) read(name string, into any) error {
	f, err := os.Open(filepath.Join(s.dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil // first start
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err := gob.NewDecoder(f).Decode(into); err != nil {
		return fmt.Errorf("reading %s: %w", f.Name(), err)
	}
	return nil
}

func (s *FileStorage) write(name string, v any) error {
	path := filepath.Join(s.dir, name)
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	defer f.Close()
	if err := gob.NewEncoder(f).Encode(v); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	// The rename itself must also reach the disk.
	d, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// MemoryStorage stands in for a disk in tests and the demo: it outlives a
// simulated crash of the node using it.
type MemoryStorage struct {
	mu   sync.Mutex
	hs   HardState
	snap Snapshot
}

func (s *MemoryStorage) Load() (HardState, Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hs := s.hs
	hs.Entries = slices.Clone(hs.Entries)
	return hs, s.snap, nil
}

func (s *MemoryStorage) SaveState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	hs.Entries = slices.Clone(hs.Entries)
	s.hs = hs
	return nil
}

func (s *MemoryStorage) SaveSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap = snap
	return nil
}
