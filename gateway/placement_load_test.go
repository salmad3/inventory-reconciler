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
		{"isolated", "checkpoint", "persist", true, true, true},
		{"isolated", "checkpoint", "replicated", false, true, true},
		{"isolated", "checkpoint-cutover", "replicated", false, true, true},
		{"isolated", "checkpoint", "postgres", false, false, false},
		{"isolated", "producers", "persist", false, false, false},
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
		case "isolated":
			if checkpointProfile(profile) {
				return false, true, nil
			}
		case "senders", "all", "split-all":
			return false, true, nil
		}
	}
	hasQueues := checkpointProfile(profile) || profile == "outbox" || profile == "durable-faults" || profile == "contention" || profile == "producers"
	sqlite := journal == "" || journal == "delete" || journal == "persist" || journal == "wal"
	switch {
	case mode == "isolated" && sqlite && checkpointProfile(profile):
		return true, true, nil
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

type loadStorage struct {
	writer, senders, source, volume string
	exclusions                      storageChecks
}

func writerExclusions(state, journal, raw string) (storageChecks, error) {
	if raw == "" {
		return nil, nil
	}
	if journal != "delete" && journal != "persist" && journal != "wal" {
		return nil, errors.New("LAB_WRITER_EXCLUDES requires a SQLite receiver")
	}
	return guardStorage(state, filepath.SplitList(raw)...)
}

func sourceRoot(mode, src, writer string) error {
	if src == "" {
		return nil
	}
	if mode != "isolated" {
		return errors.New("LAB_SOURCE_ROOT requires LAB_STORAGE=isolated")
	}
	return checkVolume(writer, src)
}

func loadPaths(t *testing.T, profile string) loadStorage {
	t.Helper()
	paths := loadStorage{writer: t.TempDir(), senders: t.TempDir(), source: t.TempDir(), volume: "default"}
	check(t, os.Chmod(paths.source, 0700))
	mode := os.Getenv("LAB_STORAGE")
	source := os.Getenv("LAB_SOURCE_ROOT")
	alt := os.Getenv("LAB_STORAGE_ROOT")
	check(t, sourceRoot(mode, source, alt))
	if mode == "" {
		return paths
	}
	writer, senders, err := placement(mode, profile, os.Getenv("LOAD_JOURNAL"))
	check(t, err)
	sourceDevice := paths.source
	if source != "" {
		sourceDevice = source
	}
	check(t, checkVolume(sourceDevice, alt))
	roots := []string{sourceDevice, alt}
	requireRoot := func(name string) string {
		dir := os.Getenv(name)
		for _, other := range roots {
			check(t, checkVolume(other, dir))
		}
		roots = append(roots, dir)
		return dir
	}
	if mode == "split" || mode == "split-all" || mode == "isolated" && !writer {
		requireRoot("LAB_STANDBY_ROOT")
		if mode == "isolated" {
			requireRoot("LAB_CASCADE_ROOT")
		}
	}
	senderRoot := alt
	if mode == "split-all" || mode == "isolated" {
		senderRoot = requireRoot("LAB_SENDER_ROOT")
	}
	paths.volume = mode
	fresh := func(root, prefix string) string {
		dir, err := os.MkdirTemp(root, prefix)
		check(t, err)
		t.Cleanup(func() { check(t, os.RemoveAll(dir)) })
		return dir
	}
	if source != "" {
		paths.source = fresh(source, "inv-source-")
	}
	if writer {
		paths.writer = fresh(alt, "inv-receiver-")
	}
	if senders {
		paths.senders = fresh(senderRoot, "inv-outbox-")
	}
	return paths
}

func TestSourceRootRequiresDistinctPrivateDirectory(t *testing.T) {
	root := t.TempDir()
	check(t, os.Chmod(root, 0700))
	for _, mode := range []string{"", "split-all", "isolated"} {
		if err := sourceRoot(mode, root, root); err == nil {
			t.Fatal("source co-located with the writer", mode)
		}
	}
	if sourceRoot("isolated", "", root) != nil {
		t.Fatal("source directory should be optional")
	}
}

// Per-drill placement cannot see another drill's database. Keep explicit
// references through restarts so a promoted node stays protected too.
func TestCompetingWriterRoots(t *testing.T) {
	state := t.TempDir()
	put(t, filepath.Join(state, "index.db"), []byte("fixture"))
	for _, raw := range []string{".", state, filepath.Join(state, "missing"), state + string(os.PathListSeparator)} {
		if _, err := writerExclusions(state, "persist", raw); err == nil {
			t.Fatal("accepted", raw)
		}
	}
	if _, err := writerExclusions(state, "replicated", state); err == nil {
		t.Fatal("supported non-SQLite receiver")
	}
	if paths, err := writerExclusions(state, "replicated", ""); err != nil || len(paths) != 0 {
		t.Fatal(paths, err)
	}
	alt := os.Getenv("TEST_QUEUE_VOLUME")
	if alt == "" {
		alt = "/dev/shm"
		if info, err := os.Stat(alt); err != nil || !info.IsDir() {
			t.Skip("set TEST_QUEUE_VOLUME")
		}
	}
	first, err := os.MkdirTemp(alt, "competing-")
	check(t, err)
	defer os.RemoveAll(first)
	second, err := os.MkdirTemp(alt, "competing-")
	check(t, err)
	defer os.RemoveAll(second)
	sep := string(os.PathListSeparator)
	for _, extra := range []string{"", first, state, "relative"} {
		if _, err := writerExclusions(state, "wal", first+sep+extra); err == nil {
			t.Fatal("ignored bad secondary root")
		}
	}
	got, err := writerExclusions(state, "persist", first+sep+second)
	check(t, err)
	if len(got) != 2 || got[0].other != first || got[1].other != second {
		t.Fatal("lost competing writer", got)
	}
	check(t, os.Rename(first, first+".old"))
	defer os.RemoveAll(first + ".old")
	check(t, os.Mkdir(first, 0700))
	if got.current() {
		t.Fatal("accepted a replacement across restarts")
	}
}
