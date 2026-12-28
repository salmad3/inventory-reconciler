package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadStoragePlacement(t *testing.T) {
	for _, tc := range []struct {
		mode, profile, journal string
		writer, senders, valid bool
	}{
		{"", "faults", "", false, false, true},
		{"writer", "faults", "persist", true, false, true},
		{"senders", "durable-faults", "wal", false, true, true},
		{"all", "producers", "delete", true, true, true},
		{"all", "checkpoint", "persist", true, true, true},
		{"split-all", "checkpoint-cutover", "replicated", false, true, true},
		{"candidate", "pressure", "replicated", false, false, true},
		{"pair", "cutover", "replicated", false, false, true},
		{"split", "pressure-long", "replicated", false, false, true},
		{"split-all", "cutover", "replicated", false, true, true},
		{"split-all", "outbox", "wal", false, false, false},
		{"split", "faults", "persist", false, false, false},
		{"candidate", "pressure", "wal", false, false, false},
		{"pair", "outbox", "", false, false, false},
		{"writer", "pressure", "replicated", false, false, true},
		{"all", "pressure", "replicated", false, true, true},
		{"followers", "producers", "wal", false, false, false},
		{"writer", "faults", "postgres", false, false, false},
		{"senders", "faults", "persist", false, false, false},
		{"all", "smoke", "", false, false, false},
		{"invalid", "outbox", "", false, false, false},
	} {
		w, s, err := placement(tc.mode, tc.profile, tc.journal)
		if (err == nil) != tc.valid || w != tc.writer || s != tc.senders {
			t.Errorf("%+v got %v %v %v", tc, w, s, err)
		}
	}
}

func TestLoadRejectsInvalidStorageRoot(t *testing.T) {
	root := t.TempDir()
	child := t.TempDir()
	check(t, os.Chmod(child, 0700))
	link := filepath.Join(root, "alias")
	check(t, os.Symlink(child, link))
	for _, alt := range []string{"", ".", child, link, filepath.Join(root, "absent")} {
		if err := checkVolume(root, alt); err == nil {
			t.Fatalf("accepted %q", alt)
		}
	}
}

// Replicated profiles place the database through the PostgreSQL lab.
// A SQLite writer owns the entire receiver state, including registers.
func placement(mode, profile, journal string) (writer, senders bool, err error) {
	if mode == "" {
		return false, false, nil
	}
	if journal == "replicated" {
		switch mode {
		case "bootstrap", "writer", "candidate", "pair", "followers", "database", "split":
			return false, false, nil
		case "senders", "all", "split-all":
			return false, true, nil
		}
	}
	hasQueues := checkpointProfile(profile) || profile == "outbox" || profile == "durable-faults" || profile == "contention" || profile == "producers"
	sqlite := journal == "" || journal == "delete" || journal == "persist" || journal == "wal"
	switch {
	case mode == "writer" && sqlite:
		return true, false, nil
	case mode == "senders" && hasQueues:
		return false, true, nil
	case mode == "all" && sqlite && hasQueues:
		return true, true, nil
	default:
		return false, false, errors.New("invalid LAB_STORAGE for this profile and journal")
	}
}

func checkVolume(root, alt string) error {
	if !filepath.IsAbs(alt) || !private(alt, true) {
		return errors.New("storage root must be an absolute private directory")
	}
	a, err := os.Stat(root)
	if err != nil {
		return err
	}
	b, err := os.Stat(alt)
	if err != nil {
		return err
	}
	if !distinctDevices(a, b) {
		return errors.New("expected a second filesystem")
	}
	return nil
}

type loadStorage struct{ writer, senders, source, volume string }

func loadPaths(t *testing.T, profile string) loadStorage {
	t.Helper()
	paths := loadStorage{writer: t.TempDir(), senders: t.TempDir(), source: t.TempDir(), volume: "default"}
	mode := os.Getenv("LAB_STORAGE")
	if mode == "" {
		return paths
	}
	writer, senders, err := placement(mode, profile, os.Getenv("LOAD_JOURNAL"))
	check(t, err)
	alt := os.Getenv("LAB_STORAGE_ROOT")
	check(t, checkVolume(paths.source, alt))
	if mode == "split" || mode == "split-all" {
		standby := os.Getenv("LAB_STANDBY_ROOT")
		check(t, checkVolume(paths.source, standby))
		check(t, checkVolume(alt, standby))
		if senders {
			queues := os.Getenv("LAB_SENDER_ROOT")
			for _, root := range []string{paths.source, alt, standby} {
				check(t, checkVolume(root, queues))
			}
			alt = queues
		}
	}
	paths.volume = mode
	fresh := func(prefix string) string {
		dir, err := os.MkdirTemp(alt, prefix)
		check(t, err)
		t.Cleanup(func() { check(t, os.RemoveAll(dir)) })
		return dir
	}
	if writer {
		paths.writer = fresh("inv-receiver-")
	}
	if senders {
		paths.senders = fresh("inv-outbox-")
	}
	return paths
}
