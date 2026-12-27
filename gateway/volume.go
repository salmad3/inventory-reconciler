package main

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

var errStoragePlacement = errors.New("expected the SQLite index and reference directory on distinct filesystems")

// Device IDs distinguish filesystems, not independent hardware or I/O paths.
// As with the other private files, the operator controls all parent directories.
type storageGuard struct {
	index, other        string
	original, reference os.FileInfo
}

func distinctDevices(a, b os.FileInfo) bool {
	left, ok := a.Sys().(*syscall.Stat_t)
	right, valid := b.Sys().(*syscall.Stat_t)
	return ok && valid && left.Dev != right.Dev
}

func guardStorage(state, other string) (*storageGuard, error) {
	if !filepath.IsAbs(other) || filepath.Clean(other) != other {
		return nil, errStoragePlacement
	}
	index := filepath.Join(state, "index.db")
	file, err := os.Lstat(index)
	if err != nil || !file.Mode().IsRegular() {
		return nil, errStoragePlacement
	}
	dir, err := os.Lstat(other)
	if err != nil || !dir.IsDir() || !distinctDevices(file, dir) {
		return nil, errStoragePlacement
	}
	return &storageGuard{index: index, other: other, original: file, reference: dir}, nil
}

// Refuse to dispatch a new group if either mount has been replaced since
// startup. These checks cannot fence an already running transaction.
func (g *storageGuard) current() bool {
	if g == nil {
		return true
	}
	file, err := os.Lstat(g.index)
	if err != nil || !os.SameFile(file, g.original) {
		return false
	}
	dir, err := os.Lstat(g.other)
	return err == nil && os.SameFile(dir, g.reference)
}
