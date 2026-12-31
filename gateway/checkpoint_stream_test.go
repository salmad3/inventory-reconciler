package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
)

// Read from a second handle while the consumer is writing to stdout.
// A progress record must never precede the durable boundary it describes.
type pageReader struct {
	t      *testing.T
	box    *outbox
	pages  []checkpointPageResult
	failAt int
}

func (w *pageReader) Write(raw []byte) (int, error) {
	var page checkpointPageResult
	check(w.t, json.Unmarshal(raw, &page))
	if page.Source != uuid(999) || page.Confirmed < page.After || bytes.Count(raw, []byte("\n")) != 1 {
		w.t.Fatal("expected one source checkpoint")
	}
	check(w.t, w.box.groupTx(false, func(j journal) error {
		disk, err := j.checkpointStart()
		if err != nil || disk.sourceStatus != page.sourceStatus {
			return errBox
		}
		return nil
	}))
	w.pages = append(w.pages, page)
	if len(w.pages) == w.failAt {
		return 0, io.ErrClosedPipe
	}
	return len(raw), nil
}

func TestCheckpointStreamResumesAfterOutputFailure(t *testing.T) {
	b := sourceBox(t, 4)
	check(t, b.enableReceiptCheckpoint())
	input := sourceLines(t, 1, 2, 3)
	check(t, feed(t, b, input, io.Discard))
	confirmLine(t, b, 2)
	confirmLine(t, b, 3)
	calls := 0
	d := consumer{box: b, emitCheckpoints: true, target: "https://receiver.invalid" + path, transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Header.Get("Idempotency-Key") != uuid(1) {
			t.Fatal("sent a confirmed review")
		}
		raw, err := json.Marshal(acknowledgment{uuid(1), fingerprint([]byte("original"))})
		check(t, err)
		return reply(201, string(raw)), nil
	})}
	sink := &pageReader{t: t, box: b, failAt: 2}
	if err := d.run(t.Context(), false, sink); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	expectCursor(t, b, input, 3)
	reopened, err := openBox(b.root)
	check(t, err)
	check(t, reopened.enableReceiptCheckpoint())
	restarted := consumer{box: reopened, emitCheckpoints: true, transport: d.transport}
	check(t, restarted.run(t.Context(), false, sink))
	if calls != 1 || len(sink.pages) != 3 || sink.pages[0].Confirmed != 0 || sink.pages[1].Confirmed != 3 || sink.pages[2].After != 3 {
		t.Fatal(calls, sink.pages)
	}
}

func TestCheckpointStreamBoundaries(t *testing.T) {
	b := receiptHistory(t, 2*checkpointPage+1)
	check(t, b.enableReceiptCheckpoint())
	sink := &pageReader{t: t, box: b}
	d := consumer{box: b, emitCheckpoints: true}
	check(t, d.run(t.Context(), false, sink))
	if len(sink.pages) != 3 || !sink.pages[0].More || !sink.pages[1].More || sink.pages[2].Confirmed != 2*checkpointPage+1 || sink.pages[2].More {
		t.Fatal(sink.pages)
	}
	for _, args := range [][]string{{"drain", "-emit-checkpoints"}, {"drain", "-watch", "-emit-checkpoints"}} {
		if err := runOutbox(t.Context(), args); err == nil || err.Error() != "-emit-checkpoints requires -advance" {
			t.Fatal(err)
		}
	}
}

func TestCheckpointStreamRejectsFailedCommit(t *testing.T) {
	b := sourceBox(t, 4)
	check(t, b.enableReceiptCheckpoint())
	check(t, feed(t, b, sourceLines(t, 1), io.Discard))
	d := consumer{box: b, emitCheckpoints: true, target: "https://receiver.invalid" + path, transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		check(t, b.groupTx(true, func(j journal) error { return j.meta.Delete([]byte("checked")) }))
		raw, err := json.Marshal(acknowledgment{uuid(1), fingerprint([]byte("original"))})
		check(t, err)
		return reply(201, string(raw)), nil
	})}
	sink := &pageReader{t: t, box: b}
	if err := d.run(t.Context(), false, sink); err == nil || len(sink.pages) != 1 || sink.pages[0].Confirmed != 0 {
		t.Fatal(err, sink.pages)
	}
	e, err := b.get(uuid(1), false)
	check(t, err)
	if e.State != "pending" {
		t.Fatal("failed anchor write saved a receipt")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = d.run(ctx, false, sink); !errors.Is(err, context.Canceled) || len(sink.pages) != 1 {
		t.Fatal(err)
	}
}

func TestCheckpointWatchRejectsInvalidPriorityIndex(t *testing.T) {
	for _, target := range []int{1, 5} {
		b := sourceBox(t, 4)
		check(t, b.enableReceiptCheckpoint())
		check(t, feed(t, b, sourceLines(t, 1, 2, 3), io.Discard))
		// A duplicate or absent key must not turn into a second POST.
		check(t, b.groupTx(true, func(j journal) error {
			return j.lines.Put(lineKey(2), []byte(uuid(target)))
		}))
		if _, err := b.snapshot(true); !errors.Is(err, errBox) {
			t.Fatal("accepted corrupt source index", err)
		}
	}
}
