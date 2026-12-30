package main

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// Even with one held entry the ordinary pending count can stay at one
// while the verified source prefix falls arbitrarily far behind.
func TestSourceLimitCountsReceiptsBeyondAGap(t *testing.T) {
	b := sourceBox(t, 2)
	data := sourceLines(t, 1, 2, 3, 4, 5)
	check(t, b.enableReceiptCheckpoint())
	check(t, b.limitAhead(3))
	if err := feed(t, b, data, io.Discard); !errors.Is(err, errFull) {
		t.Fatal(err)
	}
	e, err := b.get(uuid(1), false)
	check(t, err)
	check(t, b.finish(e, attempt{code: 422, err: errReply}))
	confirmLine(t, b, 2)
	if err := feed(t, b, data, io.Discard); !errors.Is(err, errFull) {
		t.Fatal(err)
	}
	confirmLine(t, b, 3)
	if err := feed(t, b, data, io.Discard); !errors.Is(err, errFull) {
		t.Fatal(err)
	}
	expectCursor(t, b, sourceLines(t, 1, 2, 3), 0)
	_, err = b.get(uuid(1), true)
	check(t, err)
	confirmLine(t, b, 1)
	check(t, feed(t, b, data, io.Discard))
	expectCursor(t, b, data, 3)
}

func TestSourceLimitExplainsAnEmptyQueueAtCapacity(t *testing.T) {
	b := sourceBox(t, 2)
	check(t, b.limitAhead(2))
	check(t, feed(t, b, sourceLines(t, 1, 2), io.Discard))
	confirmLine(t, b, 1)
	confirmLine(t, b, 2)
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 0 {
		t.Fatal("expected an empty pending queue")
	}
	data := sourceLines(t, 1, 2, 3)
	err = b.ingestSource(t.Context(), io.NopCloser(bytes.NewReader(data)), io.Discard, defaultGroupWait, 50*time.Millisecond, uuid(999))
	if !errors.Is(err, errFull) || !strings.Contains(err.Error(), "checkpoint -advance") {
		t.Fatal("lost checkpoint guidance at the capacity deadline", err)
	}
}

func TestSourceLimitOnlyUsesCheckedProgress(t *testing.T) {
	b := sourceBox(t, 2)
	for _, n := range []int{-1, 0, 1, maxPending + 1} {
		if b.limitAhead(n) == nil {
			t.Fatalf("accepted %d", n)
		}
	}
	if groupedBox(t, "legacy").limitAhead(4) == nil {
		t.Fatal("accepted ordinary queue")
	}
	check(t, b.limitAhead(3))
	check(t, feed(t, b, sourceLines(t, 1, 2), io.Discard))
	confirmLine(t, b, 1)
	confirmLine(t, b, 2)
	data := sourceLines(t, 1, 2, 3, 4)
	if err := feed(t, b, data, io.Discard); !errors.Is(err, errFull) {
		t.Fatal("granted progress without a checkpoint", err)
	}
	expectCursor(t, b, sourceLines(t, 1, 2, 3), 2)
	_, err := b.advanceCheckpoint()
	check(t, err)
	check(t, feed(t, b, data, io.Discard))
	expectCursor(t, b, data, 2)
}

func TestSourceLimitValidatesAnchorDuringEnqueue(t *testing.T) {
	b := sourceBox(t, 2)
	check(t, b.limitAhead(4))
	check(t, b.groupTx(true, func(j journal) error { return j.meta.Put([]byte("checked"), []byte("damaged")) }))
	_, err := b.storeSourceRows([]evidence{{uuid(1), []byte("body")}}, true, sourcePrefix{Source: uuid(999), Digest: fingerprint(nil)}, []inputRow{{prefix: sourcePrefix{Source: uuid(999), Lines: 1, Bytes: 99, Digest: fingerprint(nil)}}}, nil)
	if !errors.Is(err, errBox) {
		t.Fatal("missed damage between open and commit", err)
	}
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 0 {
		t.Fatal("accepted without a validated boundary")
	}
}
