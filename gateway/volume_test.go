package main

import (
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
	w.volumes = &storageGuard{index: index, original: first, other: other, reference: info}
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
