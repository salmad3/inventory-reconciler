package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestRetainedLineMustMatchJournal(t *testing.T) {
	body := []byte("original")
	line, err := json.Marshal(evidence{uuid(12), body})
	check(t, err)
	e := entry{ID: uuid(12), Digest: fingerprint(body)}
	if !matchesRetainedLine(e, line) || matchesRetainedLine(e, line[:len(line)-1]) {
		t.Fatal("failed to distinguish a complete source line from a truncated one")
	}
	e.ID = uuid(13)
	if matchesRetainedLine(e, line) {
		t.Fatal("accepted the wrong message ID")
	}
	e.ID, e.Digest = uuid(12), fingerprint([]byte("other payload"))
	if matchesRetainedLine(e, line) {
		t.Fatal("accepted a receipt for different input bytes")
	}
}

// Six lines missing from the last poll can represent four different states.
// Build all four using real mTLS requests, a lost reply and an interrupted file.
func TestRecoverInterruptedCheckpoint(t *testing.T) {
	t.Run("poll", func(t *testing.T) { recoverInterruptedCheckpoint(t, false) })
	t.Run("stream", func(t *testing.T) { recoverInterruptedCheckpoint(t, true) })
}

func recoverInterruptedCheckpoint(t *testing.T, stream bool) {
	d := &service{site: setup(t), storage: loadStorage{source: t.TempDir(), senders: t.TempDir()}, binary: filepath.Join(t.TempDir(), "gateway")}
	d.site.source = d.storage.source
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	d.addr = listener.Addr().String()
	check(t, listener.Close())
	check(t, exec.CommandContext(t.Context(), "go", "build", "-trimpath", "-o", d.binary, ".").Run())
	ids := identitiesForTest(t, d.site)
	plan := stage{"interrupted", 1, 6 * participants}
	helper(t, d.site, "generate", plan.rate)
	srcs := d.retainedSources(t, plan, bytes.NewReader(read(t, filepath.Join(d.site.source, "messages"))))
	d.start(t)
	t.Cleanup(func() { d.stop(t, true) })
	var senders []*loadSender
	for i, src := range srcs {
		src.started = time.Now().Add(-2 * time.Second)
		tr := sender(t, ids[i])
		base := "https://" + d.addr
		box, err := createSourceBox(src.queue, binding(base, tr.TLSClientConfig), true, 16, src.source)
		check(t, err)
		peer := &loadSender{dir: ids[i], box: box}
		senders = append(senders, peer)
		t.Cleanup(func() { peer.stop(t, true) })
		data := read(t, src.path)
		n := src.rows
		if i == 11 {
			n = 4
			data = bytes.Join(bytes.SplitAfter(data, []byte("\n"))[:n], nil)
		}
		check(t, box.ingestSource(t.Context(), io.NopCloser(bytes.NewReader(data)), io.Discard, defaultGroupWait, 0, src.source))
		if i == 11 {
			src.last, err = box.checkpoint()
			check(t, err)
		}
		for line := 0; line < n; line++ {
			if i == 11 && line == 3 {
				continue // Still waiting for dispatch.
			}
			e, err := box.get(uuid(line*participants+i+1), false)
			check(t, err)
			a := post(t.Context(), tr, base+path, e.ID, e.Body)
			check(t, a.err)
			if i == 11 && line == 1 {
				continue // Drop the reply before the journal sees it.
			}
			check(t, box.finish(e, a))
		}
		if i != 11 {
			src.last, err = box.checkpoint()
			check(t, err)
		}
	}
	d.stop(t, false)
	before := d.inventoryAtStop(t, srcs, senders)
	if before.Observed != 90 || before.Receipts != 92 || before.StoredPending != 1 || before.QueuedOnly != 1 || before.SourceOnly != 2 {
		t.Fatalf("misclassified interrupted deliveries: %+v", before)
	}
	// This producer must replay from byte zero with only four credits.
	// Without a concurrent observer the fifth line would never be offered.
	window, err := newFeedWindow("4")
	check(t, err)
	srcs[11].feed = window
	if stream {
		srcs[11].fold = true
		srcs[11].events = make(chan checkpointPageResult, checkpointPage)
		senders[11].events = srcs[11].events
		senders[11].fold = true
	}
	d.replayRetained(t, srcs, senders)
	if stream && (srcs[11].folded != 6 || len(srcs[11].events) > 0) {
		t.Fatal("missed recovery stream")
	}
	if window.peak > window.limit || window.through.Load() != 6 {
		t.Fatal("did not recover the full bounded source")
	}
	after := d.inventoryAtStop(t, srcs, senders)
	if after.Receipts != plan.rate || after.StoredPending+after.QueuedOnly+after.SourceOnly != 0 {
		t.Fatalf("incomplete recovery: %+v", after)
	}
}

// Freeze senders and receivers before this read. The observer is a lower
// bound. Only the receiver can distinguish a lost reply from an absent row.
type stopInventory struct {
	Observed      int `json:"observed_confirmations"`
	Receipts      int `json:"acknowledged"`
	StoredPending int `json:"uncertain_commit"`
	QueuedOnly    int `json:"uncommitted"`
	SourceOnly    int `json:"source_only"`
}

// A confirmed entry no longer contains the body. Check its saved digest
// against the retained line independently of the receiver's receipt.
func matchesRetainedLine(e entry, line []byte) bool {
	var row evidence
	return json.Unmarshal(line, &row) == nil && row.ID == e.ID && fingerprint(row.Body) == e.Digest
}

func (d *service) inventoryAtStop(t *testing.T, srcs []*checkpointTrace, senders []*loadSender) stopInventory {
	t.Helper()
	total := 0
	for _, src := range srcs {
		total += src.rows
	}
	answers := make([]*string, total)
	var observed, queued, receipts int
	for i, src := range srcs {
		b := senders[i].box
		state, err := b.checkpoint()
		check(t, err)
		if state.Source != src.source || state.Lines < src.last.Lines || state.Confirmed < src.last.Confirmed || state.Lines > int64(src.rows) {
			t.Fatal("checkpoint regressed after stop")
		}
		input := read(t, src.path)
		if int64(len(input)) != src.bytes || fingerprint(input) != src.digest ||
			state.Bytes > src.bytes || fingerprint(input[:state.Bytes]) != state.Digest {
			t.Fatal("retained file mismatch")
		}
		observed += int(src.last.Confirmed)
		queued += int(state.Lines)
		check(t, b.groupTx(false, func(j journal) error {
			prefix := input[:state.Bytes]
			for n := range int(state.Lines) {
				index := n*participants + i
				e, err := j.current(uuid(index + 1))
				if err != nil || e.SourceLine != int64(n+1) || e.State == "held" {
					return errBox
				}
				line, rest, ok := bytes.Cut(prefix, []byte{'\n'})
				if !ok || !matchesRetainedLine(e, line) {
					return errSource
				}
				prefix = rest
				if e.State == "confirmed" {
					receipts++
				}
				receipt := e.Receipt
				answers[index] = &receipt
			}
			if len(prefix) != 0 {
				return errSource
			}
			return nil
		}))
	}
	encoded, err := json.Marshal(answers)
	check(t, err)
	put(t, filepath.Join(d.site.source, "answers"), encoded)
	var state stopInventory
	check(t, json.Unmarshal(helper(t, d.site, "interrupted", total), &state))
	state.Observed = observed
	if state.Receipts != receipts || state.SourceOnly != total-queued || state.StoredPending+state.QueuedOnly != queued-receipts {
		t.Fatal("interrupted submission counts disagree")
	}
	if d.lab != nil {
		_, replicated, _ := d.lab.change(t, "compare")
		if replicated != state.Receipts+state.StoredPending {
			t.Fatal("replicated entries disagree")
		}
	}
	return state
}

// Start fresh clients from byte zero. Never move the original deadline or
// turn recovery after a missed deadline into a successful load result.
func (d *service) replayRetained(t *testing.T, srcs []*checkpointTrace, senders []*loadSender) {
	t.Helper()
	d.start(t)
	if d.lab != nil {
		d.lab.other.start(t)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 240*time.Second)
	defer cancel()
	done := make(chan error, 2*len(srcs))
	workers := len(srcs)
	for _, s := range senders {
		s.start(t, d)
	}
	for _, src := range srcs {
		if src.feed != nil || src.events != nil {
			// A bounded producer needs progress while replaying the file.
			workers++
			go func() { done <- src.send(ctx) }()
			go func() { done <- src.waitForReceipts(ctx) }()
			continue
		}
		go func() {
			if err := src.send(ctx); err != nil {
				done <- err
				return
			}
			done <- src.waitForReceipts(ctx)
		}()
	}
	var failure error
	for range workers {
		if err := <-done; err != nil && failure == nil {
			failure = err
			cancel()
		}
	}
	check(t, failure)
	for _, s := range senders {
		s.stop(t, false)
	}
	d.stop(t, false)
	if d.lab != nil {
		d.lab.other.stop(t, false)
	}
}

func (p *checkpointTrace) waitForReceipts(ctx context.Context) error {
	if p.events != nil {
		// A restarted watch republishes the saved position. Keep reading
		// while the producer replays, including when the file is unbounded.
		return p.poll(ctx)
	}
	for {
		raw, err := p.command(ctx, "checkpoint", "-advance").Output()
		if err != nil {
			return err
		}
		var page checkpointPageResult
		if json.Unmarshal(raw, &page) != nil || page.Source != p.source {
			return errSource
		}
		full := page.Lines == int64(p.rows)
		if full && (page.Bytes != p.bytes || page.Digest != p.digest) {
			return errSource
		}
		if p.feed != nil {
			if err := p.observe(page.sourceStatus, time.Now()); err != nil {
				return err
			}
		} else if !full {
			return errSource
		}
		if full && page.Confirmed == page.Lines {
			return nil
		}
		if !page.More {
			if err = waitUntil(ctx, time.Now().Add(time.Second)); err != nil {
				return err
			}
		}
	}
}

// A second pass is evidence of recoverability only. Emit the stopped state
// first so even a failed replay leaves a useful record.
func (d *service) auditInterruption(t *testing.T, p stage, srcs []*checkpointTrace, senders []*loadSender, start time.Time) {
	t.Helper()
	before := d.inventoryAtStop(t, srcs, senders)
	report := map[string]any{"profile": p.name, "scheduled": p.rate * p.seconds, "before": before}
	if d.lab != nil {
		report["events"] = d.lab.events
		report["writer_5s"] = d.lab.waits
		report["storage_5s"] = d.lab.storage
	}
	if os.Getenv("LOAD_TIMINGS") == "1" {
		// Keep the receipt audit available even if a process died before
		// writing a complete set of timings.
		t.Run("interrupted timings", func(t *testing.T) {
			d.handlerReport(t, start, report)
			report["sender_timings"] = phaseSummary(t, senders, start, p.seconds)
		})
	}
	encoded, err := json.Marshal(report)
	check(t, err)
	fmt.Printf("INTERRUPTED %s\n", encoded)
	begin := time.Now()
	d.replayRetained(t, srcs, senders)
	after := d.inventoryAtStop(t, srcs, senders)
	if after.Receipts != p.seconds*p.rate {
		t.Fatal("missing receipts after replay")
	}
	fmt.Printf("RECOVERED confirmed=%d elapsed_ms=%d\n", after.Receipts, time.Since(begin).Milliseconds())
}
