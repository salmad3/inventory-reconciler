package main

import (
	"bytes"
	"encoding/json"
	"io"
	"path/filepath"
	"strconv"
	"testing"
)

// Populate durable entries in one transaction so the benchmark measures
// polling the actual store, excluding delivery and fixture construction.
func receiptHistory(t testing.TB, n int) *outbox {
	t.Helper()
	b, err := createSourceBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte("route")), true, 16, uuid(999))
	if err != nil {
		t.Fatal(err)
	}
	err = b.groupTx(true, func(j journal) error {
		prefix, err := j.prefix()
		if err != nil {
			return err
		}
		var file bytes.Buffer
		for i := 1; i <= n; i++ {
			id := uuid(i)
			body := []byte("review")
			if err = json.NewEncoder(&file).Encode(evidence{id, body}); err != nil {
				return err
			}
			e := entry{ID: id, Digest: fingerprint(body), Created: 1, State: "confirmed", Receipt: fingerprint([]byte(id)), ReceivedAt: 2, SourceLine: int64(i)}
			if err = j.indexLine(e); err != nil {
				return err
			}
			if err = j.save(e); err != nil {
				return err
			}
		}
		prefix.Lines = int64(n)
		prefix.Bytes = int64(file.Len())
		prefix.Digest = fingerprint(file.Bytes())
		return j.savePrefix(prefix)
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func BenchmarkCheckpointHistory(b *testing.B) {
	for _, n := range []int{128, 16384} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			box := receiptHistory(b, n)
			b.ReportAllocs()
			for b.Loop() {
				s, err := box.checkpoint()
				if err != nil || s.Confirmed != int64(n) {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAdvanceBoundAndReopen(t *testing.T) {
	b := receiptHistory(t, 2*checkpointPage+1)
	for _, want := range []int64{checkpointPage, 2 * checkpointPage, 2*checkpointPage + 1, 2*checkpointPage + 1} {
		reopened, err := openBox(b.root)
		check(t, err)
		got, err := reopened.advanceCheckpoint()
		check(t, err)
		if got.Confirmed != want || got.Lines != 2*checkpointPage+1 {
			t.Fatal("skipped a page", got)
		}
	}
}

func TestAdvanceRespectsHoldsAndFullAudit(t *testing.T) {
	b := sourceBox(t, 4)
	data := sourceLines(t, 1, 2, 3)
	check(t, feed(t, b, data, io.Discard))
	confirmLine(t, b, 1)
	confirmLine(t, b, 3)
	e, err := b.get(uuid(2), false)
	check(t, err)
	check(t, b.finish(e, attempt{code: 422, err: errReply}))
	for range 2 {
		s, err := b.advanceCheckpoint()
		check(t, err)
		if s.Confirmed != 1 {
			t.Fatal("jumped a hold")
		}
	}
	_, err = b.get(uuid(2), true)
	check(t, err)
	confirmLine(t, b, 2)
	s, err := b.advanceCheckpoint()
	check(t, err)
	if s.Confirmed != 3 {
		t.Fatal(s)
	}
	check(t, b.groupTx(true, func(j journal) error { return j.confirmed.Delete([]byte(uuid(1))) }))
	if _, err = b.checkpoint(); err == nil {
		t.Fatal("full audit trusted a cached position")
	}
	if err = feed(t, b, data, io.Discard); err == nil {
		t.Fatal("producer resumed without full audit")
	}
}

func TestAdvanceRejectsDamage(t *testing.T) {
	for _, damage := range []string{"saved", "line", "anchor", "next", "index"} {
		t.Run(damage, func(t *testing.T) {
			b := receiptHistory(t, checkpointPage+1)
			_, err := b.advanceCheckpoint()
			check(t, err)
			check(t, b.groupTx(true, func(j journal) error {
				switch damage {
				case "saved":
					return j.meta.Put([]byte("checked"), []byte("changed"))
				case "line":
					return j.lines.Put(lineKey(checkpointPage+1), []byte(uuid(1)))
				case "anchor":
					return j.confirmed.Delete([]byte(uuid(checkpointPage)))
				case "next":
					return j.confirmed.Delete([]byte(uuid(checkpointPage + 1)))
				default:
					return j.meta.DeleteBucket([]byte("lines"))
				}
			}))
			if _, err = b.advanceCheckpoint(); err == nil {
				t.Fatal("advanced over damage")
			}
			if _, err = b.checkpoint(); err == nil {
				t.Fatal("accepted damaged state")
			}
		})
	}
}

func TestLegacySourceStillSupportsFullAudit(t *testing.T) {
	b := sourceBox(t, 4)
	check(t, b.groupTx(true, func(j journal) error {
		if err := j.meta.DeleteBucket([]byte("lines")); err != nil {
			return err
		}
		if err := j.meta.Delete([]byte("checked")); err != nil {
			return err
		}
		return j.meta.Put([]byte("namespace"), []byte(b.binding))
	}))
	data := sourceLines(t, 1, 2)
	check(t, feed(t, b, data, io.Discard))
	confirmLine(t, b, 1)
	expectCursor(t, b, data, 1)
	if _, err := b.advanceCheckpoint(); err == nil {
		t.Fatal("legacy queue lacks a line index")
	}
	if b.enableReceiptCheckpoint() == nil {
		t.Fatal("allowed legacy checkpoint writer")
	}
}

func TestAdvanceStopsBeforeCorruptNextPage(t *testing.T) {
	b := receiptHistory(t, checkpointPage+2)
	check(t, b.groupTx(true, func(j journal) error { return j.confirmed.Put([]byte(uuid(checkpointPage+2)), []byte("torn")) }))
	first, err := b.advanceCheckpoint()
	check(t, err)
	if !first.More || first.After != 0 || first.Confirmed != checkpointPage {
		t.Fatal(first)
	}
	if _, err = b.advanceCheckpoint(); err == nil {
		t.Fatal("ignored a torn record")
	}
	check(t, b.groupTx(false, func(j journal) error {
		mark, err := j.prefix()
		if err != nil {
			return err
		}
		after, err := j.checked(mark)
		if err != nil || after != first.Confirmed {
			return errBox
		}
		return nil
	}))
}

func BenchmarkCheckpointPoll(b *testing.B) {
	for _, n := range []int{128, 16384} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			box := receiptHistory(b, n)
			for {
				page, err := box.advanceCheckpoint()
				if err != nil {
					b.Fatal(err)
				}
				if !page.More {
					break
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				page, err := box.advanceCheckpoint()
				if err != nil || page.Confirmed != int64(n) || page.After != page.Confirmed {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAuditRejectsExtraLineKeys(t *testing.T) {
	b := receiptHistory(t, 2)
	check(t, b.groupTx(true, func(j journal) error {
		return j.lines.Put(lineKey(0), []byte(uuid(2)))
	}))
	if _, err := b.checkpoint(); err == nil {
		t.Fatal("accepted a line outside the recorded prefix")
	}
}

// Time full pages separately from idle polls. Only reset the saved cursor
// between passes. No fixture creation or cursor reset is on the clock.
func BenchmarkCheckpointAdvance(b *testing.B) {
	const n = 16384
	box := receiptHistory(b, n)
	var after int64
	b.ReportAllocs()
	for b.Loop() {
		if after == n {
			b.StopTimer()
			err := box.groupTx(true, func(j journal) error {
				return j.meta.Put([]byte("checked"), j.seal(uuid(999), entry{}))
			})
			if err != nil {
				b.Fatal(err)
			}
			after = 0
			b.StartTimer()
		}
		page, err := box.advanceCheckpoint()
		if err != nil || page.After != after || page.Confirmed != after+checkpointPage {
			b.Fatalf("invalid page after line %d: %v", after, err)
		}
		after = page.Confirmed
	}
}

func TestReceiptCarriesCheckpoint(t *testing.T) {
	b := sourceBox(t, 4)
	check(t, b.enableReceiptCheckpoint())
	data := sourceLines(t, 1, 2, 3)
	check(t, feed(t, b, data, io.Discard))
	confirmLine(t, b, 2)
	confirmLine(t, b, 3)
	check(t, b.groupTx(false, func(j journal) error {
		mark, err := j.prefix()
		if err != nil {
			return err
		}
		if n, err := j.checked(mark); err != nil || n != 0 {
			return errBox
		}
		return nil
	}))
	before := journalVersion(t, b)
	confirmLine(t, b, 1)
	reopened, err := openBox(b.root)
	check(t, err)
	page, err := reopened.advanceCheckpoint()
	check(t, err)
	if page.After != 3 || page.Confirmed != 3 {
		t.Fatal("receipt write left a second checkpoint commit", page)
	}
	if journalVersion(t, reopened) != before+1 {
		t.Fatal("extra journal write")
	}
	expectCursor(t, reopened, data, 3)
}

func journalVersion(t *testing.T, b *outbox) int {
	t.Helper()
	var version int
	check(t, b.groupTx(false, func(j journal) error {
		version = j.meta.Tx().ID()
		return nil
	}))
	return version
}

func TestReceiptCheckpointFailsClosed(t *testing.T) {
	b := sourceBox(t, 4)
	check(t, feed(t, b, sourceLines(t, 1, 2), io.Discard))
	check(t, b.enableReceiptCheckpoint())
	confirmLine(t, b, 1)
	e, err := b.get(uuid(2), false)
	check(t, err)
	check(t, b.groupTx(true, func(j journal) error {
		return j.meta.Put([]byte("checked"), []byte("damaged"))
	}))
	if b.finish(e, attempt{code: 201, ack: acknowledgment{e.ID, e.Digest}}) == nil {
		t.Fatal("saved a receipt past a corrupt anchor")
	}
	after, err := b.get(e.ID, false)
	check(t, err)
	if after.State != "pending" || after.Attempts != 0 {
		t.Fatal("partial receipt committed")
	}
	if b.enableReceiptCheckpoint() == nil {
		t.Fatal("ignored damaged anchor at startup")
	}
	plain := groupedBox(t, fingerprint([]byte("plain")))
	if plain.enableReceiptCheckpoint() == nil {
		t.Fatal("allowed untracked queue")
	}
}

func TestReceiptCheckpointStopsAtPageBoundary(t *testing.T) {
	b := receiptHistory(t, checkpointPage+1)
	check(t, b.groupTx(true, func(j journal) error {
		// Only the first receipt is missing in this synthetic history.
		e, err := j.atLine(1)
		if err != nil {
			return err
		}
		if err := j.confirmed.Delete([]byte(e.ID)); err != nil {
			return err
		}
		e.State, e.Body, e.Receipt, e.ReceivedAt = "pending", []byte("review"), "", 0
		return j.save(e)
	}))
	check(t, b.enableReceiptCheckpoint())
	confirmLine(t, b, 1)
	page, err := b.advanceCheckpoint()
	check(t, err)
	if page.After != checkpointPage || page.Confirmed != checkpointPage+1 || page.More {
		t.Fatal("unbounded receipt scan", page)
	}
	s, err := b.checkpoint()
	check(t, err)
	if s != page.sourceStatus {
		t.Fatal("independent audit disagrees", s)
	}
}
