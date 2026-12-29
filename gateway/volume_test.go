package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServeSeparateStorage(t *testing.T) {
	state := t.TempDir()
	check(t, os.Chmod(state, 0700))
	put(t, filepath.Join(state, "index.db"), []byte("synthetic"))
	alias := filepath.Join(state, "link")
	check(t, os.Symlink(state, alias))
	for _, base := range []string{"", ".", t.TempDir(), alias, filepath.Join(state, "missing"), filepath.Join(state, "index.db")} {
		args := []string{"-state", state, "-python", "/unused", "-separate-from", base}
		err := serve(t.Context(), args)
		if err == nil || !strings.Contains(err.Error(), "distinct filesystems") {
			t.Fatalf("expected storage rejection for %q, got %v", base, err)
		}
	}
}

func TestStorageGuardRejectsReplacement(t *testing.T) {
	s := setup(t)
	index := filepath.Join(s.state, "index.db")
	first, err := os.Lstat(index)
	check(t, err)
	other := filepath.Join(t.TempDir(), "reference")
	check(t, os.Mkdir(other, 0700))
	info, err := os.Lstat(other)
	check(t, err)
	w := s.g.backend
	w.volumes = storageChecks{{index: index, original: first, other: other, reference: info}}
	if !w.volumes.current() {
		t.Fatal("unchanged paths")
	}
	check(t, os.Rename(index, index+".old"))
	put(t, index, read(t, index+".old"))
	if w.ready(t.Context()) {
		t.Fatal("preflight accepted replacement")
	}
	d := s.g.pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	if d.Status != 503 || deliveryCause(d) != "storage_placement" || d.Receipt != "" {
		t.Fatal("replacement index", d.Status, deliveryCause(d))
	}
	check(t, os.Rename(index, index+".new"))
	check(t, os.Rename(index+".old", index))
	check(t, os.Rename(other, filepath.Join(filepath.Dir(other), "before")))
	check(t, os.Mkdir(other, 0700))
	if w.volumes.current() {
		t.Fatal("accepted replacement reference")
	}
	d = s.g.pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	if d.Status != 503 || deliveryCause(d) != "storage_placement" || d.Receipt != "" {
		t.Fatal("replacement reference", d.Status, deliveryCause(d))
	}
}

func TestSourceIsolationRefusesSharedOrUnknownPaths(t *testing.T) {
	root := t.TempDir()
	check(t, os.Chmod(root, 0700))
	alias := filepath.Join(root, "alias")
	check(t, os.Symlink(root, alias))
	for _, separate := range []string{".", root, alias, filepath.Join(root, "absent")} {
		dst := filepath.Join(root, "queue")
		if _, err := createSeparatedBox(dst, fingerprint(nil), true, 16, uuid(999), separate); err == nil {
			t.Fatal("shared storage accepted")
		}
		if _, err := os.Lstat(dst); !os.IsNotExist(err) {
			t.Fatal("failed setup left queue state behind")
		}
	}
}

func TestIsolatedSourceRestart(t *testing.T) {
	alt := os.Getenv("TEST_QUEUE_VOLUME")
	if alt == "" {
		if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
			alt = "/dev/shm"
		} else {
			t.Skip("set TEST_QUEUE_VOLUME to a second filesystem")
		}
	}
	root, err := os.MkdirTemp(alt, "inv-queue-*")
	check(t, err)
	defer os.RemoveAll(root)
	source := filepath.Join(t.TempDir(), "retained")
	check(t, os.Mkdir(source, 0700))
	if err := checkVolume(source, root); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "queue")
	base, pin := "https://example.test", fingerprint([]byte("original"))
	binding := routeFor(base, pin)
	for _, grouped := range []bool{true, false} {
		if _, err := createSeparatedBox(dir, binding, grouped, 16, "", source); err == nil {
			t.Fatal("unguarded source")
		}
	}
	b, err := createSeparatedBox(dir, binding, true, 16, uuid(999), source)
	check(t, err)
	data := sourceLines(t, 1, 2)
	ingestFile := func(base string) error {
		name := filepath.Join(base, "reviews.ndjson")
		put(t, name, data)
		file, err := os.Open(name)
		check(t, err)
		return b.ingestSource(t.Context(), file, io.Discard, defaultGroupWait, 0, uuid(999))
	}
	if err := ingestFile(root); err != errQueuePlacement {
		t.Fatalf("redirect from the queue volume: %v", err)
	}
	reader, writer, err := os.Pipe()
	check(t, err)
	check(t, writer.Close())
	check(t, b.ingestSource(t.Context(), reader, io.Discard, defaultGroupWait, 0, uuid(999)))
	check(t, ingestFile(source))
	confirmLine(t, b, 1)
	check(t, rotateSender(dir, base, pin, routeFor(base, fingerprint(nil))))
	b, err = openBox(dir)
	check(t, err)
	expectCursor(t, b, data, 1)
	check(t, os.Rename(source, source+".held"))
	check(t, os.Mkdir(source, 0700))
	if _, err := b.advanceCheckpoint(); err == nil {
		t.Fatal("active queue accepted a replacement source")
	}
	if _, err := openBox(dir); err == nil {
		t.Fatal("restart accepted a replacement source")
	}
	check(t, os.Rename(source, source+".replacement"))
	check(t, os.Rename(source+".held", source))
	restored, err := openBox(dir)
	check(t, err)
	expectCursor(t, restored, data, 1)
	check(t, writeRoute(dir, binding, binding, true, true, 16))
	bypass, err := openBox(dir)
	check(t, err)
	if _, err = bypass.checkpoint(); err == nil {
		t.Fatal("unguarded route opened an isolated journal")
	}
}

func TestServeChecksEveryStorageReference(t *testing.T) {
	alt := os.Getenv("TEST_QUEUE_VOLUME")
	if alt == "" {
		alt = "/dev/shm"
		if info, err := os.Stat(alt); err != nil || !info.IsDir() {
			t.Skip("set TEST_QUEUE_VOLUME to a second filesystem")
		}
	}
	state := t.TempDir()
	put(t, filepath.Join(state, "index.db"), []byte("synthetic"))
	alt = filepath.Clean(alt)
	first, err := os.MkdirTemp(alt, "source-")
	check(t, err)
	defer os.RemoveAll(first)
	second, err := os.MkdirTemp(alt, "queue-")
	check(t, err)
	defer os.RemoveAll(second)
	guards, err := guardStorage(state, first, second)
	check(t, err)
	if !guards.current() {
		t.Fatal("rejected distinct SQLite volume")
	}
	for _, bad := range []string{first, state, filepath.Join(second, "absent")} {
		if _, err := guardStorage(state, first, bad); err == nil {
			t.Fatal("accepted duplicate, shared or absent directory")
		}
	}
	check(t, os.Rename(second, second+".old"))
	defer os.RemoveAll(second + ".old")
	check(t, os.Mkdir(second, 0700))
	if guards.current() {
		t.Fatal("did not detect replacement of second directory")
	}
}
