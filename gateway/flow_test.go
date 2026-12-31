package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

func TestProducerWindowPreservesAtomicGroupsAndReplays(t *testing.T) {
	b := groupedBox(t, "window")
	hard := b.limit
	for _, n := range []int{-1, 0, b.limit + 1} {
		if _, err := b.producerWindow(n); err == nil {
			t.Fatal("invalid source window")
		}
	}
	small, err := b.producerWindow(2)
	check(t, err)
	row := func(i int) evidence { return evidence{uuid(i), []byte("source")} }
	if got, err := small.enqueueGroup([]evidence{row(1), row(2), row(3)}); err != errFull || got != nil {
		t.Fatal("oversize atomic group admitted")
	}
	if ids, err := b.pendingIDs(); err != nil || len(ids) != 0 {
		t.Fatal("partial write")
	}
	var in, out bytes.Buffer
	for i := 1; i <= 5; i++ {
		check(t, json.NewEncoder(&in).Encode(row(i)))
	}
	err = small.ingest(t.Context(), io.NopCloser(&in), &out, defaultGroupWait, 0)
	if !errors.Is(err, errFull) {
		t.Fatal("expected source backpressure", err)
	}
	dec := json.NewDecoder(&out)
	var seen int
	for dec.More() {
		var got []entry
		check(t, dec.Decode(&got))
		for _, e := range got {
			seen++
			if e.ID != uuid(seen) || len(e.Body) != 0 {
				t.Fatal("wrong acknowledgement")
			}
		}
	}
	if seen != 2 {
		t.Fatal("window overrun or stalled group", seen)
	}
	first, err := small.enqueue(uuid(1), row(1).Body)
	check(t, err)
	check(t, b.finish(first, attempt{code: 422, err: errReply}))
	if _, err = small.enqueue(uuid(3), row(3).Body); err != errFull {
		t.Fatal("held row released capacity")
	}
	if _, err = small.enqueue(first.ID, []byte("changed")); err != errReuse {
		t.Fatal("missed conflict")
	}
	if b.limit != hard {
		t.Fatal("soft window changed durable route")
	}
	_, err = b.enqueue(uuid(3), row(3).Body)
	check(t, err)
	if _, err = small.enqueue(uuid(4), row(4).Body); err != errFull {
		t.Fatal("overcommitted when competing producer exceeded soft window")
	}
	_, err = small.enqueue(uuid(3), row(3).Body)
	check(t, err)
}

func TestProducerWindowStopsParsingAhead(t *testing.T) {
	b := groupedBox(t, "credits")
	small, err := b.producerWindow(1)
	check(t, err)
	_, err = small.enqueue(uuid(1), []byte("in flight"))
	check(t, err)
	// One prospective row can be a replay. Do not consume the next line
	// until the first has a complete outcome, even on a blocked writer.
	src := &countedInput{}
	err = small.ingest(t.Context(), src, io.Discard, defaultGroupWait, 0)
	if err != errFull || src.reads != 1 {
		t.Fatal("read beyond the source window", src.reads, err)
	}
}

type countedInput struct{ reads int }

func (c *countedInput) Read(data []byte) (int, error) {
	c.reads++
	if c.reads > 5 {
		return 0, io.EOF
	}
	return copy(data, `{"message_id":"`+uuid(c.reads+1)+`","body":"aW4="}`+"\n"), nil
}
func (*countedInput) Close() error { return nil }

func TestProducerWindowResumesAfterConfirmation(t *testing.T) {
	b := groupedBox(t, "time")
	small, err := b.producerWindow(1)
	check(t, err)
	before, err := b.enqueue(uuid(1), []byte("busy"))
	check(t, err)
	var in, out bytes.Buffer
	check(t, json.NewEncoder(&in).Encode(evidence{uuid(2), []byte("new")}))
	done := make(chan error, 1)
	go func() { done <- small.ingest(t.Context(), io.NopCloser(&in), &out, time.Second, 2*time.Second) }()
	check(t, b.finish(before, attempt{code: 201, ack: acknowledgment{before.ID, before.Digest}}))
	check(t, <-done)
	var entries []entry
	check(t, json.Unmarshal(out.Bytes(), &entries))
	if len(entries) != 1 || entries[0].ID != uuid(2) {
		t.Fatal("missing resumed input")
	}
}

func TestProducerWindowCommitsOnlyFittingPrefix(t *testing.T) {
	b := groupedBox(t, "prefix")
	source, err := b.producerWindow(3)
	check(t, err)
	row := func(n int) evidence { return evidence{uuid(n), []byte("row")} }
	_, err = b.enqueueGroup([]evidence{row(1), row(2)})
	check(t, err)
	for _, ids := range [][]int{{1, 3, 4}, {2, 4}} {
		var in, out bytes.Buffer
		for _, id := range ids {
			check(t, json.NewEncoder(&in).Encode(row(id)))
		}
		if err = source.ingest(t.Context(), io.NopCloser(&in), &out, defaultGroupWait, 0); err != errFull {
			t.Fatal("missing suffix refusal", err)
		}
		var saved []entry
		check(t, json.Unmarshal(out.Bytes(), &saved))
		if len(saved) != len(ids)-1 {
			t.Fatal("blocked replay or overcommitted", len(saved))
		}
		for i, e := range saved {
			if e.ID != uuid(ids[i]) {
				t.Fatal("out of order")
			}
		}
	}
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 3 {
		t.Fatal("prefix overrun", ids)
	}
}

// The journal can commit just before the producer loses its output pipe.
// Retain every input without a complete response, including an unseen suffix.
func TestProducerWindowReplaysAfterBrokenAcknowledgment(t *testing.T) {
	b := groupedBox(t, "interrupted")
	q, err := b.producerWindow(2)
	check(t, err)
	var input bytes.Buffer
	for i := 1; i <= 3; i++ {
		check(t, json.NewEncoder(&input).Encode(evidence{uuid(i), []byte("review")}))
	}
	ingest := func(w io.Writer) error {
		return q.ingest(t.Context(), io.NopCloser(bytes.NewReader(input.Bytes())), w, time.Second, 0)
	}
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() { defer writer.Close(); done <- ingest(writer) }()
	defer reader.Close()
	var one [1]byte
	_, err = io.ReadFull(reader, one[:])
	check(t, err)
	check(t, reader.Close())
	if err = <-done; !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("lost output error", err)
	}
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 2 {
		t.Fatal("read past the broken acknowledgment", ids)
	}
	before, err := b.get(uuid(1), false)
	check(t, err)
	var out bytes.Buffer
	if err = ingest(&out); err != errFull {
		t.Fatal("full queue should still accept the replay", err)
	}
	var ack []entry
	check(t, json.Unmarshal(out.Bytes(), &ack))
	if len(ack) != 2 || ack[0].Created != before.Created || ack[0].Digest != before.Digest || ack[1].ID != uuid(2) {
		t.Fatal("did not recover original entries")
	}
	check(t, b.finish(before, attempt{code: 201, ack: acknowledgment{before.ID, before.Digest}}))
	out.Reset()
	check(t, ingest(&out))
	third, err := b.get(uuid(3), false)
	check(t, err)
	if third.State != "pending" || third.Digest != before.Digest {
		t.Fatal("unconfirmed suffix lost")
	}
}

func TestProducerWindowSharesOneRetryBudgetAcrossPrefixes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		w := newCapacityWait(time.Second)
		n := 0
		count, err := w.run(t.Context(), func() error {
			n++
			if n <= 3 {
				return errFull
			}
			return nil
		})
		if count != 3 || err != nil {
			t.Fatal("first prefix", count, err)
		}
		next := time.Now()
		count, err = w.run(t.Context(), func() error { return errFull })
		if err != errFull || time.Since(start) != time.Second || count > 5 || time.Since(next) < 200*time.Millisecond {
			t.Fatal("partial acceptance restarted backoff or deadline", count, err, time.Since(start))
		}
		// A response can be lost after a local commit. Never turn that into
		// a fresh capacity retry or conceal an uncertain storage error.
		calls := 0
		count, err = w.run(t.Context(), func() error { calls++; return errBox })
		if count != 0 || err != errBox || calls != 1 {
			t.Fatal(count, err, calls)
		}
	})
}

func TestProducerWindowDetectsShortLivedCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := groupedBox(t, "short-budget").producerWindow(1)
		check(t, err)
		row, err := q.enqueue(uuid(1), []byte("busy"))
		check(t, err)
		var input, out bytes.Buffer
		check(t, json.NewEncoder(&input).Encode(evidence{uuid(2), []byte("next")}))
		done := make(chan error, 1)
		go func() {
			time.Sleep(5 * time.Millisecond)
			done <- q.finish(row, attempt{code: 201, ack: acknowledgment{row.ID, row.Digest}})
		}()
		started := time.Now()
		err = q.ingest(t.Context(), io.NopCloser(&input), &out, time.Second, 20*time.Millisecond)
		check(t, <-done)
		check(t, err)
		if time.Since(started) >= 20*time.Millisecond || out.Len() == 0 {
			t.Fatal("missed capacity before deadline")
		}
	})
}

func TestProducerWindowNoticesAnEarlierCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := groupedBox(t, "wake").producerWindow(1)
		check(t, err)
		row, err := q.enqueue(uuid(1), []byte("busy"))
		check(t, err)
		w := q.capacityWait(time.Second)
		// Make the write observable even on coarse timestamp filesystems.
		then := time.Unix(1600000000, 0)
		check(t, os.Chtimes(w.journal, then, then))
		w.step = 200 * time.Millisecond
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			time.Sleep(60 * time.Millisecond)
			done <- q.finish(row, attempt{code: 201, ack: acknowledgment{row.ID, row.Digest}})
		}()
		count, err := w.run(t.Context(), func() error {
			_, err := q.enqueue(uuid(2), []byte("next"))
			return err
		})
		check(t, <-done)
		check(t, err)
		if count != 1 || time.Since(start) > 150*time.Millisecond {
			t.Fatal(count, time.Since(start))
		}
	})
}

func TestProducerWindowNoticesReceiptBeforePause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := groupedBox(t, "release").producerWindow(1)
		check(t, err)
		row, err := q.enqueue(uuid(1), []byte("busy"))
		check(t, err)
		w := q.capacityWait(time.Second)
		w.step = 200 * time.Millisecond
		then := time.Unix(1600000000, 0)
		check(t, os.Chtimes(w.journal, then, then))
		start := time.Now()
		rows := []evidence{{ID: uuid(2), Body: []byte("next")}}
		count, err := w.run(t.Context(), func() error {
			_, err := q.storeSourceRows(rows, true, sourcePrefix{}, nil, w)
			if err == errFull {
				// The consumer wins the lock between refusal and sleep.
				check(t, q.finish(row, attempt{code: 201, ack: acknowledgment{row.ID, row.Digest}}))
			}
			return err
		})
		check(t, err)
		if count != 1 || time.Since(start) > 2*capacityStep {
			t.Fatal(count, time.Since(start))
		}
	})
}

func TestProducerWindowHintsCannotGrantCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := groupedBox(t, "credit").producerWindow(1)
		check(t, err)
		_, err = q.enqueue(uuid(1), []byte("busy"))
		check(t, err)
		w := q.capacityWait(450 * time.Millisecond)
		w.step = 200 * time.Millisecond
		start := time.Now()
		done := make(chan error, 1)
		go func() {
			time.Sleep(60 * time.Millisecond)
			then := time.Unix(1600000000, 0)
			done <- os.Chtimes(w.journal, then, then)
		}()
		count, err := w.run(t.Context(), func() error {
			_, err := q.enqueue(uuid(2), []byte("blocked"))
			return err
		})
		check(t, <-done)
		if err != errFull || count < 2 || time.Since(start) != 450*time.Millisecond {
			t.Fatal(count, err, time.Since(start))
		}
		ids, err := q.pendingIDs()
		check(t, err)
		if len(ids) != 1 || ids[0] != uuid(1) {
			t.Fatal(ids)
		}
	})
}

func TestProducerWindowFallbackAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := groupedBox(t, "fallback").producerWindow(1)
		check(t, err)
		w := q.capacityWait(time.Second)
		for _, journal := range []string{w.journal, w.journal + ".missing", ""} {
			w.journal = journal
			end := time.Now().Add(300 * time.Millisecond)
			check(t, w.pause(t.Context(), end))
			if !time.Now().Equal(end) {
				t.Fatal("changed regular backoff")
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		go func() { time.Sleep(10 * time.Millisecond); cancel() }()
		err = q.capacityWait(time.Second).pause(ctx, time.Now().Add(300*time.Millisecond))
		if err != context.Canceled {
			t.Fatal(err)
		}
	})
}

func TestProducerWindowShortWaitDoesNotSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		w := newCapacityWait(20 * time.Millisecond)
		calls, err := w.run(t.Context(), func() error { return errFull })
		if calls != 2 || err != errFull || time.Since(start) != 20*time.Millisecond {
			t.Fatal(calls, err, time.Since(start))
		}
		w = newCapacityWait(time.Second)
		w.step = 200 * time.Millisecond
		start = time.Now()
		// With only one initial probe, a permanently full queue can fit
		// at most five attempts at intervals of at least 200 ms.
		calls, err = w.run(t.Context(), func() error { return errFull })
		if calls > 5 || err != errFull || time.Since(start) != time.Second {
			t.Fatal(calls, err, time.Since(start))
		}
	})
}
