package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestIngestDeadlineAndFinalPartialGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := make(chan time.Time)
		started := time.Now()
		go func() {
			ch <- started
			time.Sleep(90 * time.Millisecond)
			ch <- time.Now()
			time.Sleep(80 * time.Millisecond)
			ch <- time.Now()
			close(ch)
		}()
		batch, err := collect(t.Context(), ch, 8, 125*time.Millisecond, func(v time.Time) time.Time { return v })
		check(t, err)
		if len(batch) != 2 || time.Since(started) != 125*time.Millisecond {
			t.Fatal("clock restarted with later arrival")
		}
		final, err := collect(t.Context(), ch, 8, 125*time.Millisecond, func(v time.Time) time.Time { return v })
		check(t, err)
		if len(final) != 1 || time.Since(started) != 170*time.Millisecond {
			t.Fatal("lost partial group")
		}
	})
}

func TestStreamPreservesCommittedInput(t *testing.T) {
	b := groupedBox(t, "stream")
	var input, output bytes.Buffer
	for i := range 11 {
		check(t, json.NewEncoder(&input).Encode(evidence{uuid(i + 1), []byte("private")}))
	}
	raw := input.String()
	run := func(ctx context.Context, s string) error {
		return b.ingest(ctx, io.NopCloser(strings.NewReader(s)), &output, time.Second, 0)
	}
	check(t, run(t.Context(), raw))
	check(t, run(t.Context(), raw))
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 11 || strings.Contains(output.String(), "\"body\"") {
		t.Fatal("duplicate or leaked records")
	}
	if err = run(t.Context(), strings.TrimSpace(raw)); err == nil {
		t.Fatal("accepted torn last line")
	}
	if err = run(t.Context(), "{}\n"); err == nil {
		t.Fatal("accepted malformed input")
	}
	if err = b.ingest(t.Context(), io.NopCloser(strings.NewReader(raw)), io.Discard, 0, 0); err == nil {
		t.Fatal("accepted zero dwell")
	}
}

func TestOverdueBacklogUsesAvailableBatch(t *testing.T) {
	for range 32 {
		items := make(chan time.Time, groupSize)
		for range groupSize {
			items <- time.Now().Add(-time.Second)
		}
		batch, err := collect(t.Context(), items, groupSize, time.Millisecond, func(v time.Time) time.Time { return v })
		check(t, err)
		if len(batch) != groupSize {
			t.Fatal("flushed partial group despite full backlog")
		}
	}
}

func TestStreamRetriesWithinOneWindow(t *testing.T) {
	b := groupedBox(t, "duplicates")
	var in, out bytes.Buffer
	for range 2 {
		check(t, json.NewEncoder(&in).Encode(evidence{sampleID, []byte("once")}))
	}
	check(t, b.ingest(t.Context(), io.NopCloser(&in), &out, time.Second, 0))
	dec := json.NewDecoder(&out)
	var a, c []entry
	check(t, dec.Decode(&a))
	check(t, dec.Decode(&c))
	if len(a) != 1 || len(c) != 1 || a[0].Created != c[0].Created || a[0].Digest != c[0].Digest {
		t.Fatal("duplicate changed admission")
	}
}
