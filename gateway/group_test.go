package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func groupedBox(t *testing.T, route string) *outbox {
	t.Helper()
	b, err := createBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte(route)), true, 256)
	check(t, err)
	return b
}

func TestAtomicEnqueueAndFinish(t *testing.T) {
	b := groupedBox(t, "first")
	rows := []evidence{{uuid(1), []byte("one")}, {uuid(2), []byte("two")}}
	prior, err := b.enqueue(rows[1].ID, rows[1].Body)
	check(t, err)
	if saved, err := b.enqueueGroup([]evidence{rows[0], {prior.ID, []byte("other")}}); err != errReuse || saved != nil {
		t.Fatal("accepted changed bytes")
	}
	if _, err := b.get(rows[0].ID, false); !os.IsNotExist(err) {
		t.Fatal("partial enqueue")
	}
	saved, err := b.enqueueGroup(rows)
	check(t, err)
	if saved[1].Created != prior.Created {
		t.Fatal("duplicate replaced original")
	}
	results := make([]outcome, 2)
	for i, e := range saved {
		results[i] = outcome{e, attempt{code: 201, ack: acknowledgment{e.ID, e.Digest}}}
	}
	results[1].result.ack.Message = saved[0].ID
	if err = b.finishGroup(results); err != errReply {
		t.Fatal("bad reply accepted")
	}
	b, err = openBox(b.root)
	check(t, err)
	for _, row := range rows {
		e, err := b.get(row.ID, false)
		check(t, err)
		if e.State != "pending" || e.Attempts != 0 || !bytes.Equal(e.Body, row.Body) {
			t.Fatal("partial finish")
		}
	}
	results[1].result.ack.Message = saved[1].ID
	check(t, b.finishGroup(results))
	if err := b.finishGroup(results); err == nil {
		t.Fatal("applied stale result")
	}
	replay, err := b.enqueueGroup(rows)
	check(t, err)
	for _, e := range replay {
		if e.State != "confirmed" || len(e.Body) != 0 || e.Receipt != e.Digest || e.Attempts != 1 {
			t.Fatal("lost confirmation")
		}
	}
}

func TestGroupManifestBounds(t *testing.T) {
	id := uuid(1)
	row := `{"message_id":"` + id + `","body":"AQ=="}`
	for _, s := range []string{"[]", "null", "[" + row + "]true", "[" + row + ",{}]", `[{"message_id":"` + id + `","body":[1]}]`,
		`[{"message_id":"` + id + `","Body":"AQ=="}]`, `[{"message_id":"` + id + `","body":"AB=="}]`,
		`[{"message_id":"` + id + `","body":"AQ==","body":"AQ=="}]`, `[{"body":"AQ==","body":"AQ=="}]`,
		`[{"message_id":"` + id + `","body":"AQ==","state":"confirmed"}]`} {
		if _, err := parseGroup([]byte(s)); err == nil {
			t.Fatal("accepted invalid manifest")
		}
	}
	rows, err := parseGroup([]byte("[" + row + "]"))
	check(t, err)
	if len(rows) != 1 || rows[0].ID != id || !bytes.Equal(rows[0].Body, []byte{1}) {
		t.Fatal("lost bytes")
	}
	if _, err = testBox(t).enqueueGroup(rows); err == nil {
		t.Fatal("group sent to plain queue")
	}
	b := groupedBox(t, "limits")
	oversized := make([]evidence, 5)
	for i := range oversized {
		oversized[i] = evidence{uuid(i + 1), make([]byte, maxBody)}
	}
	for _, invalid := range [][]evidence{nil, {rows[0], rows[0]}, oversized, {{id, make([]byte, maxBody+1)}}, make([]evidence, groupSize+1)} {
		if _, err = b.enqueueGroup(invalid); err == nil {
			t.Fatal("accepted invalid group")
		}
	}
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 0 {
		t.Fatal("invalid groups left records")
	}
}

func TestGroupConcurrentProducers(t *testing.T) {
	b := groupedBox(t, "concurrent")
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			_, err := b.enqueueGroup([]evidence{{uuid(i + 1), []byte("body")}, {sampleID, []byte("same")}})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 13 {
		t.Fatal("duplicate or lost submission")
	}
}

func TestGroupDeliveryFailures(t *testing.T) {
	b := groupedBox(t, "faults")
	var rows []evidence
	for i := range 4 {
		rows = append(rows, evidence{uuid(i + 1), []byte{byte(i)}})
	}
	_, err := b.enqueueGroup(rows)
	check(t, err)
	calls := 0
	d := consumer{box: b, target: "https://receiver.invalid" + path, transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		id := r.Header.Get("Idempotency-Key")
		switch id {
		case uuid(2):
			return reply(409, ""), nil
		case uuid(4):
			return reply(503, ""), nil
		}
		raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
		check(t, err)
		return reply(201, string(raw)), nil
	})}
	if err = d.run(t.Context(), false, io.Discard); err == nil || calls != 4 {
		t.Fatal("failure reported as complete")
	}
	for i, state := range []string{"confirmed", "held", "confirmed", "pending"} {
		e, err := b.get(rows[i].ID, false)
		check(t, err)
		if e.State != state || e.Attempts != 1 || state == "pending" && e.Next == 0 {
			t.Fatal("wrong durable state", i, e.State)
		}
	}
	released, err := b.get(uuid(2), true)
	check(t, err)
	if released.State != "pending" || released.Code != 0 || !bytes.Equal(released.Body, rows[1].Body) {
		t.Fatal("lost held body")
	}
	if _, err = b.get(uuid(1), true); err == nil {
		t.Fatal("released confirmed entry")
	}
}

func TestGroupFailsClosed(t *testing.T) {
	b := groupedBox(t, "corrupt")
	_, err := b.enqueue(sampleID, []byte("first"))
	check(t, err)
	p := filepath.Join(b.root, groupFile)
	db, err := bolt.Open(p, 0600, nil)
	check(t, err)
	check(t, db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("pending")).Put([]byte(sampleID), []byte("truncated"))
	}))
	check(t, db.Close())
	if _, err = b.get(sampleID, false); err == nil {
		t.Fatal("corrupt value accepted")
	}
	other := groupedBox(t, "other")
	check(t, os.Rename(filepath.Join(other.root, groupFile), p))
	if _, err = b.enqueue(sampleID, []byte("first")); err == nil {
		t.Fatal("wrong namespace accepted")
	}
	check(t, os.Remove(p))
	if _, err = openBox(b.root); err == nil {
		t.Fatal("fell back to file queue")
	}
	if _, err = b.enqueue(sampleID, []byte("first")); err == nil {
		t.Fatal("recreated missing store")
	}
	if _, err = os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("replaced lost store")
	}
}

func TestGroupCLIAndLostReplies(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	dir := filepath.Join(t.TempDir(), "queue")
	origin := []string{"-identity", s.clientDir, "-to", base, "-dir", dir}
	check(t, runOutbox(t.Context(), append([]string{"init", "-grouped"}, origin...)))
	manifest := filepath.Join(t.TempDir(), "manifest")
	rows := []evidence{{sampleID, s.data}, {uuid(82), s.data}}
	put(t, filepath.Join(s.state, "registers", partnerID, rows[1].ID+".json"), read(t, "../fixtures/register.json"))
	raw, err := json.Marshal(rows)
	check(t, err)
	put(t, manifest, raw)
	check(t, runOutbox(t.Context(), []string{"enqueue-group", "-dir", dir, "-batch", manifest}))
	// The receiver commits the first item before the consumer can persist any receipts.
	first := post(t.Context(), sender(t, s.clientDir), base+path, sampleID, s.data)
	check(t, first.err)
	next := filepath.Join(t.TempDir(), "next")
	pin := s.clients.issue(t, next, false, s.servers)
	put(t, filepath.Join(s.state, "partners", pin+".json"), []byte(enrollment))
	origin[1] = next
	check(t, runOutbox(t.Context(), append([]string{"rotate", "-previous", s.pin}, origin...)))
	check(t, runOutbox(t.Context(), append([]string{"drain"}, origin...)))
	reopened, err := openBox(dir)
	check(t, err)
	if !reopened.grouped {
		t.Fatal("lost storage type on rotation")
	}
	e, err := reopened.get(sampleID, false)
	check(t, err)
	if e.Receipt != first.ack.Receipt || e.Code != 200 {
		t.Fatal("lost committed receipt")
	}
	ids, err := reopened.pendingIDs()
	check(t, err)
	if len(ids) != 0 {
		t.Fatal("failed drain")
	}
}

func TestGroupedCancelFlushesCompletedRequests(t *testing.T) {
	b := groupedBox(t, "cancel")
	_, err := b.enqueueGroup([]evidence{{uuid(1), []byte("1")}, {uuid(2), []byte("2")}})
	check(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := consumer{box: b, target: "https://receiver.invalid" + path, interval: time.Second, transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		cancel()
		raw, err := json.Marshal(acknowledgment{uuid(1), fingerprint([]byte("one"))})
		check(t, err)
		return reply(201, string(raw)), nil
	})}
	if err := d.run(ctx, false, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatal("expected cancellation")
	}
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 1 || ids[0] != uuid(2) {
		t.Fatal("lost completed request or sent after cancellation")
	}
}

// Exit inside a real write transaction, skipping all deferred closes. If the
// caller lost its reply, it must see the prior committed state on reopening.
func TestGroupCrashBeforeCommit(t *testing.T) {
	const env = "OUTBOX_TEST_CRASH_DIR"
	if path := os.Getenv(env); path != "" {
		b, err := openBox(path)
		check(t, err)
		if b.binding != fingerprint([]byte("crash-test")) {
			t.Fatal("wrong test box")
		}
		check(t, b.groupTx(true, func(j journal) error {
			for i := range 2 {
				e, err := j.current(uuid(i + 1))
				if err != nil {
					return err
				}
				e.State, e.Receipt, e.Body, e.Code = "confirmed", e.Digest, nil, 201
				if err := j.save(e); err != nil {
					return err
				}
			}
			os.Exit(71)
			return nil
		}))
		t.Fatal("expected abrupt exit")
	}
	b := groupedBox(t, "crash-test")
	rows := []evidence{{uuid(1), []byte("a")}, {uuid(2), []byte("b")}}
	_, err := b.enqueueGroup(rows)
	check(t, err)
	exe, err := os.Executable()
	check(t, err)
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestGroupCrashBeforeCommit$")
	cmd.Env = []string{env + "=" + b.root, "GOMAXPROCS=1"}
	var exit *exec.ExitError
	if !errors.As(cmd.Run(), &exit) || exit.ExitCode() != 71 {
		t.Fatal("child failed before crash point")
	}
	b, err = openBox(b.root)
	check(t, err)
	for _, row := range rows {
		e, err := b.get(row.ID, false)
		check(t, err)
		if e.State != "pending" || !bytes.Equal(e.Body, row.Body) {
			t.Fatal("uncommitted confirmation survived")
		}
	}
}

func TestSnapshotPreservesOrderAcrossLimits(t *testing.T) {
	for _, large := range []bool{false, true} {
		b := groupedBox(t, "snapshot")
		count, want := 2*prefetchLimit+3, prefetchLimit
		if large {
			// Two encoded records fit, three exceed the encoded limit.
			// Smaller records after the third must never shift into its slot.
			count, want = groupSize+3, 2
		}
		for start := 0; start < count; start += groupSize {
			var batch []evidence
			for i := start; i < min(start+groupSize, count); i++ {
				body := []byte("data")
				if large && i < 3 {
					body = bytes.Repeat([]byte("x"), prefetchBytes*5/16)
				}
				batch = append(batch, evidence{uuid(i + 1), body})
			}
			_, err := b.enqueueGroup(batch)
			check(t, err)
		}
		v, err := b.snapshot(true)
		check(t, err)
		if len(v.prefix) != want || len(v.ids) != count {
			t.Fatalf("snapshot sizes %d %d", len(v.prefix), len(v.ids))
		}
		_, err = b.enqueue(uuid(count+1), []byte("late"))
		check(t, err)
		i := 0
		for len(v.ids) > 0 {
			rows, err := v.next(b)
			check(t, err)
			for _, e := range rows {
				if e.ID != uuid(i+1) || e.State != "pending" {
					t.Fatal("snapshot reordered")
				}
				i++
			}
		}
		if i != count {
			t.Fatal("snapshot membership changed")
		}
	}
}

func TestSnapshotOversizeAtWindowBoundary(t *testing.T) {
	b := groupedBox(t, "boundary")
	for i := 1; i <= prefetchLimit+groupSize; i++ {
		body := []byte("small")
		if i == prefetchLimit+1 {
			body = bytes.Repeat([]byte("b"), maxBody)
		}
		_, err := b.enqueue(uuid(i), body)
		check(t, err)
	}
	v, err := b.snapshot(true)
	check(t, err)
	// Unmap the old file and change the tree before using decoded entries.
	_, err = b.enqueue(uuid(200), []byte("late"))
	check(t, err)
	for start := 1; start <= prefetchLimit+1; start += groupSize {
		rows, err := v.next(b)
		check(t, err)
		for j, row := range rows {
			if row.ID != uuid(start+j) || fingerprint(row.Body) != row.Digest || (len(row.Body) == maxBody) != (start+j == prefetchLimit+1) {
				t.Fatal("decoded entry did not survive journal reopen")
			}
		}
	}
	if len(v.prefix) != 0 || len(v.ids) != 0 {
		t.Fatal("view retained consumed entries")
	}
}

func TestSnapshotRevalidatesRowsAtRefill(t *testing.T) {
	b := groupedBox(t, "refill")
	for i := 1; i <= prefetchLimit+1; i++ {
		_, err := b.enqueue(uuid(i), []byte("data"))
		check(t, err)
	}
	v, err := b.snapshot(true)
	check(t, err)
	for range prefetchLimit / groupSize {
		if _, err := v.next(b); err != nil {
			t.Fatal(err)
		}
	}
	check(t, b.groupTx(true, func(j journal) error {
		return j.confirmed.Put([]byte(uuid(prefetchLimit+1)), []byte("duplicate"))
	}))
	if _, err := v.next(b); err != errBox {
		t.Fatal("refill accepted ambiguous state")
	}
}

func TestSnapshotRejectsAmbiguousOrCorruptRows(t *testing.T) {
	b := groupedBox(t, "snapshot")
	id := uuid(1)
	_, err := b.enqueue(id, []byte("data"))
	check(t, err)
	check(t, b.groupTx(true, func(j journal) error {
		raw := bytes.Clone(j.pending.Get([]byte(id)))
		raw[0] ^= 1
		return j.pending.Put([]byte(id), raw)
	}))
	if _, err = b.snapshot(true); err != errBox {
		t.Fatal("accepted corrupt data")
	}
	check(t, b.groupTx(true, func(j journal) error {
		raw := bytes.Clone(j.pending.Get([]byte(id)))
		raw[0] ^= 1
		if err := j.pending.Put([]byte(id), raw); err != nil {
			return err
		}
		return j.confirmed.Put([]byte(id), []byte("duplicate"))
	}))
	if _, err = b.snapshot(true); err != errBox {
		t.Fatal("accepted duplicate")
	}
}

func TestSnapshotReadsDuringProducerLockAndRejectsStaleOutcome(t *testing.T) {
	b := groupedBox(t, "contention")
	e, err := b.enqueue(uuid(1), []byte("original"))
	check(t, err)
	v, err := b.snapshot(true)
	check(t, err)
	// Hold the same lock as a producer stalled inside a journal commit.
	lock, err := lockDir(b.jobs, false)
	check(t, err)
	var rows []entry
	var readErr error
	read := make(chan struct{})
	go func() {
		defer close(read)
		rows, readErr = v.next(b)
	}()
	select {
	case <-read:
		check(t, lock.Close())
	case <-time.After(3 * time.Second):
		check(t, lock.Close())
		<-read
		t.Fatal("copied read blocked on a producer")
	}
	check(t, readErr)
	if len(rows) != 1 || rows[0].Digest != e.Digest {
		t.Fatal("lost pending entry")
	}
	// Force the stored attempt ahead of the snapshot. A valid old
	// acknowledgment must not overwrite the current retry state.
	check(t, b.finish(e, attempt{code: 503, err: errReply, retry: true}))
	stale := outcome{rows[0], attempt{code: 201, ack: acknowledgment{e.ID, e.Digest}}}
	if err := b.finishGroup([]outcome{stale}); err != errBox {
		t.Fatal("accepted stale outcome")
	}
	current, err := b.get(e.ID, false)
	check(t, err)
	if current.State != "pending" || current.Code != 503 || current.Attempts != 1 || !bytes.Equal(current.Body, e.Body) {
		t.Fatal("stale confirmation damaged retry state")
	}
}

// Hold the entries, verification and group size constant. This measures
// reopen and decoding overhead, with no HTTP or writes.
func BenchmarkPendingRead(b *testing.B) {
	box, err := createBox(filepath.Join(b.TempDir(), "outbox"), fingerprint([]byte("read")), true, 256)
	if err != nil {
		b.Fatal(err)
	}
	payload, err := os.ReadFile("../fixtures/matched.json")
	if err != nil {
		b.Fatal(err)
	}
	const records = 128
	for first := 1; first <= records; first += groupSize {
		group := make([]evidence, groupSize)
		for i := range group {
			group[i] = evidence{uuid(first + i), payload}
		}
		if _, err := box.enqueueGroup(group); err != nil {
			b.Fatal(err)
		}
	}
	for _, variant := range []struct {
		name     string
		copyRows bool
	}{{"reopen", false}, {"snapshot", true}} {
		b.Run(variant.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				v, err := box.snapshot(variant.copyRows)
				if err != nil || len(v.ids) != records {
					b.Fatal("incomplete scan", err)
				}
				for len(v.ids) > 0 {
					rows, err := v.next(box)
					if err != nil || len(rows) != groupSize {
						b.Fatal("incomplete batch", err)
					}
				}
			}
		})
	}
}

func TestGroupReplayDoesNotWriteJournal(t *testing.T) {
	b := groupedBox(t, "duplicate")
	q, err := b.producerWindow(1)
	check(t, err)
	r := evidence{uuid(1), []byte("input")}
	ids, err := b.enqueueGroup([]evidence{r})
	check(t, err)
	version := func() int {
		var tx int
		check(t, b.groupTx(false, func(j journal) error { tx = j.pending.Tx().ID(); return nil }))
		return tx
	}
	for _, state := range []string{"pending", "confirmed"} {
		before := version()
		rows := []evidence{r}
		if state == "pending" {
			rows = append(rows, evidence{uuid(2), []byte("still full")})
		}
		saved, err := q.storeRows(rows, true)
		check(t, err)
		if len(saved) != 1 || saved[0].ID != r.ID || saved[0].State != state || saved[0].Created != ids[0].Created {
			t.Fatal("bad replay")
		}
		_, err = b.enqueueGroup([]evidence{r})
		check(t, err)
		if after := version(); after != before {
			t.Fatal("read-only replay committed a new journal revision", before, after)
		}
		if state == "pending" {
			check(t, b.finish(ids[0], attempt{code: 201, ack: acknowledgment{r.ID, ids[0].Digest}}))
		}
	}
}

func TestGroupRejectsReplacementJournal(t *testing.T) {
	for _, replaceDuringCommit := range []bool{false, true} {
		b := groupedBox(t, "same sender")
		row, err := b.enqueue(uuid(1), []byte("first"))
		check(t, err)
		other := groupedBox(t, "same sender")
		_, err = other.enqueue(row.ID, row.Body)
		check(t, err)
		path := filepath.Join(b.root, groupFile)
		swap := func() {
			check(t, os.Rename(path, path+".original"))
			check(t, os.Rename(filepath.Join(other.root, groupFile), path))
		}
		if replaceDuringCommit {
			err = b.groupTx(true, func(j journal) error {
				swap()
				return j.save(row)
			})
			if !errors.Is(err, errBox) {
				t.Fatal("second journal appeared during write", err)
			}
		} else {
			swap()
		}
		if _, err := b.pendingIDs(); !errors.Is(err, errBox) {
			t.Fatal("read a replacement journal", err)
		}
		if _, err := b.enqueue(uuid(2), []byte("second")); !errors.Is(err, errBox) {
			t.Fatal("accepted into replacement", err)
		}
		if err := b.finishGroup([]outcome{{row, attempt{ack: acknowledgment{row.ID, fingerprint([]byte("ack"))}}}}); !errors.Is(err, errBox) {
			t.Fatal("confirmed another queue", err)
		}
		reopened, err := openBox(b.root)
		check(t, err)
		ids, err := reopened.pendingIDs()
		check(t, err)
		if len(ids) != 1 || ids[0] != row.ID {
			t.Fatal(ids)
		}
	}
}
