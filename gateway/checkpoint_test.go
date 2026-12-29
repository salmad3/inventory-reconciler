package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func sourceBox(t *testing.T, window int) *outbox {
	t.Helper()
	b, err := createSourceBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte("route")), true, 16, uuid(999))
	check(t, err)
	b, err = b.producerWindow(window)
	check(t, err)
	return b
}

func sourceLines(t *testing.T, ids ...int) []byte {
	t.Helper()
	var data bytes.Buffer
	for _, id := range ids {
		check(t, json.NewEncoder(&data).Encode(evidence{uuid(id), []byte("original")}))
	}
	return data.Bytes()
}

func feed(t *testing.T, b *outbox, input []byte, output io.Writer) error {
	t.Helper()
	return b.ingestSource(t.Context(), io.NopCloser(bytes.NewReader(input)), output, defaultGroupWait, 0, uuid(999))
}

func expectCursor(t *testing.T, b *outbox, data []byte, confirmed int64) {
	t.Helper()
	state, err := b.checkpoint()
	check(t, err)
	if state.Source != uuid(999) || state.Lines != int64(bytes.Count(data, []byte("\n"))) || state.Bytes != int64(len(data)) || state.Digest != fingerprint(data) || state.Confirmed != confirmed {
		t.Fatal("incorrect source position")
	}
}

func confirmLine(t *testing.T, b *outbox, n int) {
	t.Helper()
	e, err := b.get(uuid(n), false)
	check(t, err)
	check(t, b.finish(e, attempt{code: 201, ack: acknowledgment{e.ID, e.Digest}}))
}

func TestCheckpointResumeThroughOutOfOrderReceipts(t *testing.T) {
	b := sourceBox(t, 2)
	data := sourceLines(t, 1, 2, 3)
	expectCursor(t, b, nil, 0)
	if err := feed(t, b, data, io.Discard); err != errFull {
		t.Fatal("expected partial admission", err)
	}
	expectCursor(t, b, sourceLines(t, 1, 2), 0)
	confirmLine(t, b, 2)
	restarted, err := openBox(b.root)
	check(t, err)
	var output bytes.Buffer
	check(t, feed(t, restarted, data, &output))
	var saved []entry
	check(t, json.Unmarshal(output.Bytes(), &saved))
	if len(saved) != 1 || saved[0].ID != uuid(3) || saved[0].SourceLine != 3 || saved[0].Body != nil {
		t.Fatal("replayed a committed prefix")
	}
	confirmLine(t, b, 3)
	e, err := b.get(uuid(1), false)
	check(t, err)
	check(t, b.finish(e, attempt{code: 422, err: errReply}))
	expectCursor(t, b, data, 0)
	_, err = b.get(uuid(1), true)
	check(t, err)
	confirmLine(t, b, 1)
	expectCursor(t, b, data, 3)
	output.Reset()
	check(t, feed(t, b, data, &output))
	if output.Len() != 0 {
		t.Fatal("unchanged stream emitted another acknowledgment")
	}
}

func TestCheckpointLostOutputAndDivergentSource(t *testing.T) {
	b := sourceBox(t, 4)
	data := sourceLines(t, 1, 2)
	if err := feed(t, b, data, brokenSourceOutput{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	expectCursor(t, b, data, 0)
	for _, bad := range [][]byte{nil, data[:len(data)-1], sourceLines(t, 2, 1, 3), append([]byte(" "), data...), sourceLines(t, 1, 2, 1), append(bytes.Clone(data), 'x')} {
		if err := feed(t, b, bad, io.Discard); err == nil {
			t.Fatal("accepted rewritten, duplicate or incomplete input")
		}
		expectCursor(t, b, data, 0)
	}
	if err := b.ingestSource(t.Context(), io.NopCloser(bytes.NewReader(data)), io.Discard, time.Second, 0, uuid(500)); err == nil {
		t.Fatal("accepted different source")
	}
	if _, err := b.enqueue(uuid(4), []byte("unexpected")); err == nil {
		t.Fatal("untracked append")
	}
	check(t, feed(t, b, sourceLines(t, 1, 2, 3), io.Discard))
	if err := feed(t, groupedBox(t, "normal"), data, io.Discard); err == nil {
		t.Fatal("bound a legacy queue")
	}
}

type brokenSourceOutput struct{}

func (brokenSourceOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestCheckpointConcurrentWriters(t *testing.T) {
	b := sourceBox(t, 2)
	gate := make(chan struct{})
	ready := make(chan struct{}, 2)
	results := make(chan error, 2)
	for i := 1; i <= 2; i++ {
		input := sourceLines(t, i)
		go func() {
			results <- b.ingestSource(context.Background(), &gatedInput{bytes.NewReader(input), ready, gate}, io.Discard, time.Second, 0, uuid(999))
		}()
	}
	<-ready
	<-ready
	close(gate)
	a, c := <-results, <-results
	if (a == nil) == (c == nil) {
		t.Fatal("expected exactly one writer to commit")
	}
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 1 {
		t.Fatal("orphaned append")
	}
}

type gatedInput struct {
	*bytes.Reader
	ready chan struct{}
	gate  chan struct{}
}

func (g *gatedInput) Read(p []byte) (int, error) {
	if g.gate != nil {
		g.ready <- struct{}{}
		<-g.gate
		g.gate = nil
	}
	return g.Reader.Read(p)
}
func (*gatedInput) Close() error { return nil }

func TestCheckpointRejectsMissingRowsAndBadMetadata(t *testing.T) {
	for _, damage := range []string{"pending", "confirmed", "cursor", "namespace"} {
		t.Run(damage, func(t *testing.T) {
			b := sourceBox(t, 4)
			check(t, feed(t, b, sourceLines(t, 1, 2), io.Discard))
			confirmLine(t, b, 1)
			expectCursor(t, b, sourceLines(t, 1, 2), 1)
			check(t, b.groupTx(true, func(j journal) error {
				switch damage {
				case "pending":
					return j.pending.Delete([]byte(uuid(2)))
				case "confirmed":
					return j.confirmed.Delete([]byte(uuid(1)))
				case "cursor":
					return j.meta.Put([]byte("source"), []byte("truncated"))
				default:
					return j.meta.Delete([]byte("source"))
				}
			}))
			if _, err := b.checkpoint(); err == nil {
				t.Fatal("reported progress with missing state")
			}
			if err := feed(t, b, sourceLines(t, 1, 2, 3), io.Discard); err == nil {
				t.Fatal("accepted a suffix without its prior state")
			}
		})
	}
}

func TestCheckpointRejectsUnboundStreamBeforeReading(t *testing.T) {
	b := sourceBox(t, 4)
	if err := b.ingest(t.Context(), io.NopCloser(bytes.NewReader(nil)), io.Discard, time.Second, 0); err == nil {
		t.Fatal("missing source accepted")
	}
	for _, grouped := range []bool{true, false} {
		_, err := createSourceBox(filepath.Join(t.TempDir(), "queue"), fingerprint(nil), grouped, defaultPending, "invalid")
		if err == nil {
			t.Fatal("invalid binding")
		}
	}
	if _, err := createSourceBox(filepath.Join(t.TempDir(), "queue"), fingerprint(nil), false, defaultPending, uuid(1)); err == nil {
		t.Fatal("file queue cannot commit a checkpoint")
	}
}

func TestCheckpointCollisionRollsBackWholeGroup(t *testing.T) {
	b := sourceBox(t, 4)
	check(t, feed(t, b, sourceLines(t, 1), io.Discard))
	if err := feed(t, b, sourceLines(t, 1, 2, 1), io.Discard); err == nil {
		t.Fatal("duplicate ID accepted")
	}
	expectCursor(t, b, sourceLines(t, 1), 0)
	if ids, err := b.pendingIDs(); err != nil || len(ids) != 1 {
		t.Fatal("orphan row after cursor rollback")
	}
}

func TestCheckpointValidatesReceiptsAndPositions(t *testing.T) {
	for _, damage := range []string{"torn", "duplicate", "missing binding"} {
		t.Run(damage, func(t *testing.T) {
			b := sourceBox(t, 4)
			check(t, feed(t, b, sourceLines(t, 1, 2), io.Discard))
			confirmLine(t, b, 1)
			check(t, b.groupTx(true, func(j journal) error {
				key := []byte(uuid(1))
				switch damage {
				case "torn":
					return j.confirmed.Put(key, []byte("damaged"))
				case "duplicate":
					e, err := j.current(uuid(1))
					if err != nil {
						return err
					}
					e.SourceLine = 2
					return j.save(e)
				default:
					return j.meta.Delete([]byte("source"))
				}
			}))
			if _, err := b.enqueue(uuid(3), []byte("outside source")); err == nil {
				t.Fatal("source fell back to ordinary enqueue")
			}
			if _, err := b.checkpoint(); err == nil {
				t.Fatal("reported an unverifiable confirmation")
			}
		})
	}
}

func TestCheckpointRouteSurvivesRotation(t *testing.T) {
	base, pin := "https://example.test", fingerprint([]byte("original"))
	b, err := createSourceBox(filepath.Join(t.TempDir(), "queue"), routeFor(base, pin), true, 16, uuid(999))
	check(t, err)
	data := sourceLines(t, 1)
	check(t, feed(t, b, data, io.Discard))
	check(t, rotateSender(b.root, base, pin, routeFor(base, fingerprint(nil))))
	route, err := readPrivate(filepath.Join(b.root, "route"), 197)
	check(t, err)
	if len(route) != 197 || route[128] != 'S' {
		t.Fatal("older writers could interpret a checkpoint queue as untracked")
	}
	reopened, err := openBox(b.root)
	check(t, err)
	expectCursor(t, reopened, data, 0)
}

func TestCheckpointRejectsEmptySourceFlag(t *testing.T) {
	b := groupedBox(t, "untracked")
	if err := runOutbox(t.Context(), []string{"ingest", "-dir", b.root, "-source-id", ""}); err == nil {
		t.Fatal("empty source ID disabled checkpointing")
	}
}

// A busy consumer frees one slot at a time. A burst already waiting
// upstream should cost one enqueue commit when the next receipts follow.
func TestSourceRefillCoalescesFreedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := sourceBox(t, 4)
		check(t, feed(t, b, sourceLines(t, 1, 2, 3), io.Discard))
		data := sourceLines(t, 1, 2, 3, 4, 5, 6, 7)
		var output bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- b.ingestSource(t.Context(), io.NopCloser(bytes.NewReader(data)), &output, defaultGroupWait, 2*time.Second, uuid(999))
		}()
		for i := 1; i <= 3; i++ {
			time.Sleep(10 * time.Millisecond)
			confirmLine(t, b, i)
		}
		check(t, <-done)
		var ack []entry
		if json.Unmarshal(output.Bytes(), &ack) != nil || len(ack) != 4 || ack[0].SourceLine != 4 || ack[3].SourceLine != 7 {
			t.Fatal("split the refill across multiple journal commits")
		}
		expectCursor(t, b, data, 3)
	})
}

func TestSourceRefillFallsBackWithHeldWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := sourceBox(t, 2)
		check(t, feed(t, b, sourceLines(t, 1), io.Discard))
		e, err := b.get(uuid(1), false)
		check(t, err)
		check(t, b.finish(e, attempt{code: 422, err: errReply}))
		var output bytes.Buffer
		start := time.Now()
		err = b.ingestSource(t.Context(), io.NopCloser(bytes.NewReader(sourceLines(t, 1, 2, 3))), &output, defaultGroupWait, time.Second, uuid(999))
		if err != errFull || time.Since(start) != time.Second {
			t.Fatal("partial progress changed the capacity deadline", err, time.Since(start))
		}
		var ack []entry
		check(t, json.Unmarshal(output.Bytes(), &ack))
		if len(ack) != 1 || ack[0].SourceLine != 2 || ack[0].Created-start.UnixMilli() > 200 {
			t.Fatal("lost or postponed the fitting prefix")
		}
		expectCursor(t, b, sourceLines(t, 1, 2), 0)
	})
}

func TestSourceRefillCancellationLeavesOriginalPosition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := sourceBox(t, 2)
		original := sourceLines(t, 1)
		check(t, feed(t, b, original, io.Discard))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
		defer cancel()
		var output bytes.Buffer
		err := b.ingestSource(ctx, io.NopCloser(bytes.NewReader(sourceLines(t, 1, 2, 3))), &output, defaultGroupWait, time.Second, uuid(999))
		if !errors.Is(err, context.DeadlineExceeded) || output.Len() != 0 {
			t.Fatal("acknowledged cancelled refill", err)
		}
		expectCursor(t, b, original, 0)
	})
}
