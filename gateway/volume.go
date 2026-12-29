package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"unicode/utf8"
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

// A receiver can share a host with more than one competing workload.
// Pin each directory independently, even if two share the same device.
type storageChecks []storageGuard

func guardStorage(state string, others ...string) (storageChecks, error) {
	index := filepath.Join(state, "index.db")
	file, err := os.Lstat(index)
	if err != nil || !file.Mode().IsRegular() || len(others) == 0 {
		return nil, errStoragePlacement
	}
	var guards storageChecks
	for _, other := range others {
		if !filepath.IsAbs(other) || filepath.Clean(other) != other {
			return nil, errStoragePlacement
		}
		dir, err := os.Lstat(other)
		if err != nil || !dir.IsDir() || !distinctDevices(file, dir) {
			return nil, errStoragePlacement
		}
		for _, g := range guards {
			if os.SameFile(g.reference, dir) {
				return nil, errStoragePlacement
			}
		}
		guards = append(guards, storageGuard{index: index, other: other, original: file, reference: dir})
	}
	return guards, nil
}

func (guards storageChecks) current() bool {
	for i := range guards {
		if !guards[i].current() {
			return false
		}
	}
	return true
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

// Store the stable reference path and inode in the route. Device numbers
// can change on remount, so compare the live filesystems on every open.
const maxPlacement = 4096 + 8

var errQueuePlacement = errors.New("expected the source directory and queue on distinct filesystems with the original private source directory")

func queuePlacement(parent, reference string) ([]byte, error) {
	if !filepath.IsAbs(reference) || filepath.Clean(reference) != reference || len(reference) > maxPlacement-8 || !utf8.ValidString(reference) {
		return nil, errQueuePlacement
	}
	dir, err := os.Lstat(reference)
	if err != nil || !privateInfo(dir, true) {
		return nil, errQueuePlacement
	}
	dst, err := os.Stat(parent)
	if err != nil || !distinctDevices(dst, dir) {
		return nil, errQueuePlacement
	}
	inode := dir.Sys().(*syscall.Stat_t).Ino
	return append(binary.BigEndian.AppendUint64(nil, uint64(inode)), reference...), nil
}

func (b *outbox) guardQueue(pin []byte) error {
	if len(pin) <= 8 || len(pin) > maxPlacement {
		return errQueuePlacement
	}
	other := string(pin[8:])
	expected, err := queuePlacement(b.root, other)
	if err != nil || !bytes.Equal(expected, pin) {
		return errQueuePlacement
	}
	ref, err := os.Lstat(other)
	if err != nil || !privateInfo(ref, true) || !distinctDevices(b.journalFile, ref) ||
		uint64(ref.Sys().(*syscall.Stat_t).Ino) != binary.BigEndian.Uint64(pin) {
		return errQueuePlacement
	}
	b.placement = bytes.Clone(pin)
	b.volumes = &storageGuard{index: filepath.Join(b.root, groupFile), original: b.journalFile, other: other, reference: ref}
	return nil
}

// For a redirected file the kernel identifies the storage behind stdin.
// For a pipe only the producer can check the backing source.
func (g *storageGuard) acceptsInput(file *os.File) bool {
	info, err := file.Stat()
	if err != nil {
		return false
	}
	if info.Mode()&os.ModeNamedPipe != 0 {
		return true
	}
	return privateInfo(info, false) && !distinctDevices(info, g.reference)
}

func (b *outbox) storageCurrent() bool {
	return b.volumes == nil || b.volumes.current() && private(b.volumes.other, true)
}
