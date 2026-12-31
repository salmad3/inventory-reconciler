package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"time"
)

const defaultGroupWait = 500 * time.Millisecond

// Bound dwell time from the first item. Later arrivals never restart the clock.
func collect[T any](ctx context.Context, src <-chan T, limit int, wait time.Duration, arrival func(T) time.Time) ([]T, error) {
	var first T
	var ok bool
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case first, ok = <-src:
		if !ok {
			return nil, nil
		}
	}
	batch := []T{first}
	if limit == 1 {
		return batch, nil
	}
	timer := time.NewTimer(time.Until(arrival(first).Add(wait)))
	defer timer.Stop()
	for len(batch) < limit {
		// A slow disk can leave several already overdue items waiting. Drain
		// ready work first to avoid a series of one-item commits under pressure.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case job, open := <-src:
			if !open {
				return batch, nil
			}
			batch = append(batch, job)
			continue
		default:
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case job, open := <-src:
			if !open {
				return batch, nil
			}
			batch = append(batch, job)
		case <-timer.C:
			return batch, nil
		}
	}
	return batch, nil
}

type inputRow struct {
	row    evidence
	prefix sourcePrefix
	at     time.Time
}

// A stream may choose a smaller high-water mark without changing the
// durable route or granting other producers any additional capacity.
func (b outbox) producerWindow(n int) (*outbox, error) {
	if !b.grouped || n < 1 || n > b.limit {
		return nil, errBox
	}
	b.limit = n
	b.windowed = true
	return &b, nil
}

func readStream(ctx context.Context, src io.Reader, items chan<- inputRow, outstanding chan struct{}) error {
	return readSource(ctx, src, items, outstanding, sourcePrefix{})
}

func readSource(ctx context.Context, src io.Reader, items chan<- inputRow, outstanding chan struct{}, mark sourcePrefix) error {
	defer close(items)
	input := bufio.NewReaderSize(src, 2*maxBody)
	var h hash.Hash
	if mark.Source != "" {
		var err error
		h, err = verifyPrefix(ctx, input, mark)
		if err != nil {
			return err
		}
	}
	bad := errors.New("invalid or incomplete input line")
	for {
		// Count decoded rows through the complete acknowledgment. The
		// buffered reader and the pipe may still hold undecoded bytes.
		select {
		case outstanding <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		raw, err := input.ReadSlice('\n')
		if err == io.EOF && len(raw) == 0 {
			return nil
		}
		if err != nil {
			return bad
		}
		line := make([]byte, 0, len(raw)+2)
		line = append(line, '[')
		line = append(line, raw...)
		rows, err := parseGroup(append(line, ']'))
		if err != nil || len(rows) != 1 || len(rows[0].Body) > maxBody {
			return bad
		}
		if h != nil {
			h.Write(raw)
			mark.Lines++
			mark.Bytes += int64(len(raw))
			mark.Digest = hex.EncodeToString(h.Sum(nil))
		}
		select {
		case items <- inputRow{row: rows[0], at: time.Now(), prefix: mark}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// All durations exclude collection. A refusal never counts as a commit.
type ingestSample struct {
	End      int64 `json:"ended_unix_us"`
	Rows     int   `json:"rows"`
	Refusals int   `json:"refusals"`
	Prior    int64 `json:"prior_us"`
	Access   int64 `json:"access_us"`
	Commit   int64 `json:"commit_us"`
}

// A windowed producer may commit several prefixes of one collected
// batch. Share one retry budget and backoff across all those commits.
type capacityWaiter struct {
	attempt, opened, prepared time.Time
	end                       time.Time
	step                      time.Duration
	journal                   string
	observed                  time.Time
	refill                    time.Time
}

const capacityStep = 25 * time.Millisecond

// Allow one short pause for a partially open source window. Consecutive
// receipts can release the rest of a batch without one sync per slot.
// A hold or a slow consumer must not strand the fitting prefix.
const refillWait = 200 * time.Millisecond

func (w *capacityWaiter) waitForBatch() bool {
	if w == nil || w.journal == "" {
		return false
	}
	now := time.Now()
	if w.refill.IsZero() {
		if w.end.Sub(now) < 2*refillWait {
			return false
		}
		w.refill = now.Add(refillWait)
	}
	return now.Before(w.refill)
}

func newCapacityWait(budget time.Duration) *capacityWaiter {
	return &capacityWaiter{end: time.Now().Add(budget), step: capacityStep}
}

func (b *outbox) capacityWait(budget time.Duration) *capacityWaiter {
	w := newCapacityWait(budget)
	if b.grouped && b.windowed {
		w.journal = filepath.Join(b.root, groupFile)
	}
	return w
}

// A change to the grouped journal can wake a stalled producer early.
// It conveys no credit. Only storeRows can admit work, and an unchanged
// timestamp or failed stat never postpones the regular retry.
func (w *capacityWaiter) pause(ctx context.Context, resume time.Time) error {
	if w.journal == "" || !resume.Before(w.end) || time.Until(resume) < 100*time.Millisecond {
		return waitUntil(ctx, resume)
	}
	before := w.observed
	if before.IsZero() {
		info, err := os.Lstat(w.journal)
		if err != nil || !info.Mode().IsRegular() {
			return waitUntil(ctx, resume)
		}
		before = info.ModTime()
	}
	for {
		next := time.Now().Add(capacityStep + rand.N(capacityStep))
		if !next.Before(resume) {
			return waitUntil(ctx, resume)
		}
		if err := waitUntil(ctx, next); err != nil {
			return err
		}
		info, err := os.Lstat(w.journal)
		if err != nil || !info.Mode().IsRegular() {
			return waitUntil(ctx, resume)
		}
		if !info.ModTime().Equal(before) {
			return nil
		}
	}
}

// An explicit capacity refusal guarantees no new entry was written.
// Never infer that from a disk error. Sleep outside the transaction and
// report a completed commit even if the deadline passed during its sync.
func (w *capacityWaiter) run(ctx context.Context, write func() error) (int, error) {
	var refusal error
	for n := 0; ; n++ {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		if n > 0 && !time.Now().Before(w.end) {
			return n, refusal
		}
		w.observed = time.Time{}
		refusal = write()
		if refusal != errFull && refusal != errCheckpointLimit {
			return n, refusal
		}
		if !time.Now().Before(w.end) {
			return n + 1, refusal
		}
		step := w.step
		w.step = min(2*step, 200*time.Millisecond)
		// Give a short budget one retry. After that, keep the ordinary
		// backoff even when the deadline falls between two attempts.
		now := time.Now()
		resume := now.Add(step + rand.N(step))
		if w.refill.After(now) && w.refill.Before(resume) {
			resume = w.refill
		}
		if !resume.Before(w.end) {
			resume = w.end
			if left := w.end.Sub(now); step == capacityStep && left >= 2*time.Millisecond {
				resume = w.end.Add(-left / 4)
			}
		}
		if err := w.pause(ctx, resume); err != nil {
			return n + 1, err
		}
	}
}

// Only a complete response line transfers responsibility for its entries.
// On a broken pipe, replay every unconfirmed ID using its original bytes.
func (b *outbox) ingest(ctx context.Context, src io.ReadCloser, out io.Writer, wait, capacityWait time.Duration) error {
	return b.ingestSource(ctx, src, out, wait, capacityWait, "")
}

func (b *outbox) ingestSource(ctx context.Context, src io.ReadCloser, out io.Writer, wait, capacityWait time.Duration, source string) error {
	defer src.Close()
	if file, ok := src.(*os.File); ok && b.volumes != nil && !b.volumes.acceptsInput(file) {
		return errQueuePlacement
	}
	if !b.grouped || wait < time.Millisecond || wait > time.Second || capacityWait < 0 || capacityWait > time.Minute {
		return errBox
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var position sourcePrefix
	if source != "" {
		status, err := b.checkpoint()
		if err != nil {
			return err
		}
		if source != status.Source {
			return errSource
		}
		position = status.sourcePrefix
	} else if b.tracked {
		return errSource
	}
	size := min(groupSize, b.limit)
	items := make(chan inputRow, size)
	outstanding := make(chan struct{}, size)
	done := make(chan error, 1)
	go func(initial sourcePrefix) { done <- readSource(ctx, src, items, outstanding, initial) }(position)
	enc := json.NewEncoder(out)
	for {
		itemsToWrite, err := collect(ctx, items, size, wait, func(r inputRow) time.Time { return r.at })
		if err != nil {
			return err
		}
		if len(itemsToWrite) == 0 {
			return <-done
		}
		var retry *capacityWaiter
		for len(itemsToWrite) > 0 {
			var rows []evidence
			seen := make(map[string]bool)
			n := 0
			for _, item := range itemsToWrite {
				// Stream boundaries must not turn an ID retry into an invalid manifest.
				if n+len(item.row.Body) > groupBytes || seen[item.row.ID] {
					break
				}
				seen[item.row.ID] = true
				rows = append(rows, item.row)
				n += len(item.row.Body)
			}
			if retry == nil || !b.windowed {
				retry = b.capacityWait(capacityWait)
			}
			var saved []entry
			began := time.Now()
			refusals, err := retry.run(ctx, func() error {
				if b.ingestTimings != nil {
					retry.attempt = time.Now()
				}
				var err error
				saved, err = b.storeSourceRows(rows, b.windowed, position, itemsToWrite[:len(rows)], retry)
				return err
			})
			if err != nil {
				return err
			}
			if b.ingestTimings != nil {
				now := time.Now()
				// The queue is unlocked before diagnostics reach the pipe.
				_ = b.ingestTimings.Encode(ingestSample{End: now.UnixMicro(), Rows: len(saved), Refusals: refusals,
					Prior: retry.attempt.Sub(began).Microseconds(), Access: retry.opened.Sub(retry.attempt).Microseconds(),
					Commit: now.Sub(retry.prepared).Microseconds()})
			}
			position = itemsToWrite[len(saved)-1].prefix
			for i := range saved {
				saved[i].Body = nil
			}
			if err := enc.Encode(saved); err != nil {
				return err
			}
			for range saved {
				<-outstanding
			}
			itemsToWrite = itemsToWrite[len(saved):]
		}
	}
}
