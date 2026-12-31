package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func testBox(t *testing.T) *outbox {
	t.Helper()
	b, err := newBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte("route")))
	check(t, err)
	return b
}

func TestScanClockBoundsIdleAndRetryPolling(t *testing.T) {
	var clock scanClock
	now := time.Now()
	for _, row := range []struct {
		ms       int
		grouped  bool
		progress progress
		delay    int
	}{
		{0, true, progress{}, 250},
		{100, true, progress{Sent: 1}, 40},
		{140, true, progress{}, 40},
		{1100, true, progress{}, 250},
		{1200, true, progress{Sent: groupSize}, 0},
		{1200, true, progress{}, 40},
		{1240, true, progress{Pending: 1, Sent: groupSize}, 250},
		{1490, true, progress{}, 250},
		{1800, true, progress{Held: 1, Sent: 1}, 250},
		{2100, false, progress{Sent: 1}, 250},
	} {
		if got := clock.delay(now.Add(time.Duration(row.ms)*time.Millisecond), row.grouped, row.progress); got != time.Duration(row.delay)*time.Millisecond {
			t.Fatal(row, got)
		}
	}
}

func TestDurableIdempotency(t *testing.T) {
	b := testBox(t)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			_, err := b.enqueue(sampleID, []byte{byte(i % 2)})
			if err != nil && !errors.Is(err, errReuse) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	old, err := b.get(sampleID, false)
	check(t, err)
	if _, err := b.enqueue(sampleID, []byte{old.Body[0] ^ 1}); err != errReuse {
		t.Fatal("allowed ID reuse")
	}
	// Crash after a receipt was synced and before pending was unlinked.
	saved := old
	saved.Body, saved.State, saved.Receipt = nil, "confirmed", fingerprint([]byte("ack"))
	check(t, b.save(b.done, saved))
	reopened, err := openBox(b.root)
	check(t, err)
	e, err := reopened.enqueue(sampleID, old.Body)
	check(t, err)
	if len(e.Body) != 0 || e.Receipt != saved.Receipt {
		t.Fatal("lost receipt")
	}
	if _, err = os.Stat(filepath.Join(b.jobs, sampleID)); !os.IsNotExist(err) {
		t.Fatal("retained confirmed body")
	}
	if _, err = reopened.enqueue(sampleID, []byte("changed")); err != errReuse {
		t.Fatal("accepted mutation")
	}
}

func TestOutboxNeverForgetsUnacknowledgedBytes(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	tr := sender(t, s.clientDir)
	b, err := newBox(filepath.Join(t.TempDir(), "queue"), binding(base, tr.TLSClientConfig))
	check(t, err)
	_, err = b.enqueue(sampleID, s.data)
	check(t, err)
	// Receiver commits. Sender disappears without recording the reply.
	first := post(t.Context(), tr, base+path, sampleID, s.data)
	check(t, first.err)
	check(t, os.Remove(filepath.Join(s.state, "registers", partnerID, sampleID+".json")))
	// A changed destination or certificate must fail before sending.
	args := []string{"drain", "-dir", b.root, "-identity", s.clientDir, "-to", "https://127.0.0.1:1"}
	if err := runOutbox(t.Context(), args); err != errBound {
		t.Fatal("changed destination", err)
	}
	args[6] = base
	second := filepath.Join(t.TempDir(), "new")
	s.clients.issue(t, second, false, s.servers)
	args[4] = second
	if err := runOutbox(t.Context(), args); err != errBound {
		t.Fatal("changed sender", err)
	}
	args[4] = s.clientDir
	check(t, runOutbox(t.Context(), args))
	rec, err := b.get(sampleID, false)
	check(t, err)
	if rec.State != "confirmed" || rec.Code != 200 || rec.Receipt != first.ack.Receipt {
		t.Fatal("failed replay")
	}
}

func TestDurableBackoffAndQuarantine(t *testing.T) {
	b := testBox(t)
	data := []byte("private")
	_, err := b.enqueue(sampleID, data)
	check(t, err)
	var calls int
	d := consumer{box: b, target: "https://receiver.invalid" + path, transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		body, err := io.ReadAll(req.Body)
		check(t, err)
		if !bytes.Equal(body, data) {
			t.Fatal("changed input")
		}
		res := reply(503, "")
		res.Header.Set("Retry-After", "1")
		return res, nil
	})}
	before := time.Now()
	if err = d.run(t.Context(), false, io.Discard); err == nil {
		t.Fatal("succeeded during outage")
	}
	e, err := b.get(sampleID, false)
	check(t, err)
	if e.Next < before.Add(time.Second).UnixMilli() || e.State != "pending" || e.Attempts != 1 {
		t.Fatal("lost retry state")
	}
	d.box, err = openBox(b.root)
	check(t, err)
	d.next = time.Time{}
	if err = d.run(t.Context(), false, io.Discard); err == nil || calls != 1 {
		t.Fatal("ignored durable backoff")
	}
	e.Next = 0
	check(t, b.save(b.jobs, e))
	d.transport = roundTrip(func(*http.Request) (*http.Response, error) {
		calls++
		return reply(409, ""), nil
	})
	for range 2 {
		if err = d.run(t.Context(), false, io.Discard); err == nil {
			t.Fatal("permanent failure reported as confirmed")
		}
	}
	if calls != 2 {
		t.Fatal("held delivery retried")
	}
	e, err = b.get(sampleID, true)
	check(t, err)
	if e.State != "pending" || !bytes.Equal(e.Body, data) {
		t.Fatal("lost held body")
	}
	if err = b.finish(e, attempt{ack: acknowledgment{uuid(12), fingerprint(data)}}); err != errReply {
		t.Fatal("accepted mismatched receipt")
	}
}

func TestQueuedDeliverySurvivesExplicitCertificateRollover(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	path := filepath.Join(t.TempDir(), "queue")
	origin := []string{"-to", base, "-dir", path}
	check(t, runOutbox(t.Context(), append([]string{"init", "-identity", s.clientDir}, origin...)))
	old, err := openBox(path)
	check(t, err)
	file := filepath.Join(t.TempDir(), "private")
	put(t, file, s.data)
	check(t, runOutbox(t.Context(), []string{"enqueue", "-dir", path, "-batch", file, "-id", sampleID}))
	next := filepath.Join(t.TempDir(), "next")
	pin := s.clients.issue(t, next, false, s.servers)
	put(t, filepath.Join(s.state, "partners", pin+".json"), []byte(enrollment))
	args := append([]string{"rotate", "-identity", next, "-previous", s.pin}, origin...)
	wrong := append([]string(nil), args...)
	wrong[6] = "https://127.0.0.1:1"
	if err = runOutbox(t.Context(), wrong); err != errBound {
		t.Fatal("changed destination during rotation", err)
	}
	lease, err := lockDir(path, true)
	check(t, err)
	if err = runOutbox(t.Context(), args); err != errDraining {
		t.Fatal("rotated under a running consumer")
	}
	check(t, lease.Close())
	check(t, runOutbox(t.Context(), args))
	stale := consumer{box: old}
	if err = stale.run(t.Context(), false, io.Discard); err != errBound {
		t.Fatal("accepted stale lease")
	}
	if err = runOutbox(t.Context(), args); err != errBound {
		t.Fatal("previous certificate accepted twice")
	}
	check(t, os.Remove(s.grant))
	check(t, runOutbox(t.Context(), append([]string{"drain", "-identity", next}, origin...)))
	current, err := openBox(path)
	check(t, err)
	e, err := current.get(sampleID, false)
	check(t, err)
	if e.State != "confirmed" || e.Code != 201 {
		t.Fatal("pending item lost after rollover")
	}
}

func TestReceiptWriteFailureRetainsPendingEvidence(t *testing.T) {
	b := testBox(t)
	raw := []byte("unchanged")
	e, err := b.enqueue(sampleID, raw)
	check(t, err)
	result := attempt{code: 201, ack: acknowledgment{sampleID, fingerprint([]byte("receipt"))}}
	// Make the receipt destination unavailable only in this disposable queue.
	check(t, os.Rename(b.done, b.done+".offline"))
	if err = b.finish(e, result); err == nil {
		t.Fatal("acknowledged a failed local write")
	}
	check(t, os.Rename(b.done+".offline", b.done))
	restored, err := b.get(sampleID, false)
	check(t, err)
	if restored.State != "pending" || !bytes.Equal(restored.Body, raw) {
		t.Fatal("lost retry input")
	}
	result.code = 200
	check(t, b.finish(restored, result))
	confirmed, err := b.get(sampleID, false)
	check(t, err)
	if confirmed.Receipt != result.ack.Receipt || len(confirmed.Body) > 0 {
		t.Fatal("invalid recovery")
	}
}

func TestOutboxIsolation(t *testing.T) {
	b := testBox(t)
	lease, err := lockDir(b.root, true)
	check(t, err)
	defer lease.Close()
	d := consumer{box: b}
	if err = d.run(t.Context(), false, io.Discard); err != errDraining {
		t.Fatal("concurrent consumers")
	}
	_, err = b.enqueue(sampleID, []byte("private"))
	check(t, err)
	file := filepath.Join(b.jobs, sampleID)
	original := read(t, file)
	check(t, os.Chmod(file, 0644))
	if _, err = b.get(sampleID, false); err == nil {
		t.Fatal("world-readable evidence accepted")
	}
	check(t, os.Chmod(file, 0600))
	original[len(original)-2] ^= 1
	put(t, file, original)
	if _, err = b.get(sampleID, false); err == nil {
		t.Fatal("changed evidence accepted")
	}
	check(t, os.Remove(file))
	check(t, os.Symlink(filepath.Join(b.root, "route"), file))
	if _, err = b.enqueue(sampleID, []byte("again")); err == nil {
		t.Fatal("symlink followed")
	}
}

func TestUnavailableAttemptsSurviveOtherRepliesAndReopen(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		dir := filepath.Join(t.TempDir(), "queue")
		b, err := createBox(dir, fingerprint([]byte("route")), grouped, groupSize)
		check(t, err)
		e, err := b.enqueue(uuid(1), []byte("review"))
		check(t, err)
		for i, code := range []int{503, 429, 0, 503, 200} {
			result := attempt{code: code, err: errReply, retry: true}
			if code == 200 {
				result = attempt{code: code, ack: acknowledgment{e.ID, fingerprint([]byte("ack"))}}
			}
			check(t, b.finish(e, result))
			b, err = openBox(dir)
			check(t, err)
			e, err = b.get(e.ID, false)
			check(t, err)
			want := 1
			if i >= 3 {
				want = 2
			}
			if e.Unavailable != want || e.Attempts != i+1 || e.Code != code {
				t.Fatal(grouped, i, e.Unavailable, e.Attempts, e.Code)
			}
		}
		if e.State != "confirmed" {
			t.Fatal("missing receipt")
		}
	}
}

func TestUnavailableCountRequiresRoomForFinalReply(t *testing.T) {
	box := testBox(t)
	e, err := box.enqueue(uuid(1), []byte("review"))
	check(t, err)
	check(t, box.finish(e, attempt{code: 201, ack: acknowledgment{e.ID, fingerprint([]byte("ack"))}}))
	e, err = box.get(e.ID, false)
	check(t, err)
	if e.Unavailable != 0 {
		t.Fatal("unexpected 503")
	}
	for _, incorrect := range []int{-1, e.Attempts, e.Attempts + 1} {
		e.Unavailable = incorrect
		check(t, box.save(box.done, e))
		if _, err := box.get(e.ID, false); !errors.Is(err, errBox) {
			t.Fatalf("accepted %d unavailable attempts", incorrect)
		}
	}
}
