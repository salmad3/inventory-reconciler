package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestStreamKeepsCompletePagesAcrossRestarts(t *testing.T) {
	events := make(chan checkpointPageResult, 3)
	page := checkpointPageResult{sourceStatus: sourceStatus{sourcePrefix{Source: uuid(9), Lines: 3, Bytes: 20, Digest: fingerprint(nil)}, 1}}
	encoded, err := json.Marshal(page)
	check(t, err)
	old := &checkpointPipe{events: events}
	_, err = old.Write(encoded[:16])
	check(t, err)
	if len(events) != 0 {
		t.Fatal("partial page granted credit")
	}
	_, err = old.Write(append(append(bytes.Clone(encoded[16:]), '\n'), encoded[:5]...))
	check(t, err)
	fresh := &checkpointPipe{events: events}
	_, err = fresh.Write(bytes.Repeat(append(encoded, '\n'), 2))
	check(t, err)
	if len(events) != 3 {
		t.Fatal("restart lost a complete page")
	}
	for range 3 {
		if got := <-events; got != page {
			t.Fatal(got)
		}
	}
	for _, bad := range [][]byte{[]byte("invalid\n"), bytes.Repeat([]byte("x"), 2048)} {
		pipe := &checkpointPipe{events: events}
		if _, err = pipe.Write(bad); err == nil || len(events) > 0 {
			t.Fatal("accepted invalid update")
		}
	}
}

func TestStreamResumesFromNewerVerifiedPrefix(t *testing.T) {
	p := checkpointTrace{source: uuid(1), rate: 48, rows: 4, started: time.Now().Add(-10 * time.Second), fold: true, accepted: make([]time.Duration, 4), complete: make([]time.Duration, 4), events: make(chan checkpointPageResult, 1)}
	var err error
	p.feed, err = newFeedWindow("4")
	check(t, err)
	page := checkpointPageResult{sourceStatus: sourceStatus{sourcePrefix{Source: p.source, Lines: 4, Bytes: 12, Digest: fingerprint(nil)}, 2}, After: 2}
	p.events <- page
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got, err := p.nextPage(ctx)
	check(t, err)
	check(t, p.observePage(got, time.Now()))
	if p.feed.through.Load() != 2 || p.complete[1] <= 0 || p.complete[2] != 0 {
		t.Fatal("wrong prefix")
	}
	page.After = 0
	if err = p.observePage(page, time.Now()); err == nil {
		t.Fatal("stale page permitted")
	}
	cancel()
	if _, err = p.nextPage(ctx); err == nil {
		t.Fatal("stalled stream ignored cancellation")
	}
}

// Give each process a fresh decoder. Killing a watch can truncate its
// last line. Only a complete page can release another line of input.
type checkpointPipe struct {
	events  chan<- checkpointPageResult
	pending []byte
}

func (p *checkpointPipe) Write(raw []byte) (int, error) {
	const maxPageBytes = 1024
	n := len(raw)
	for len(raw) > 0 {
		part, rest, complete := bytes.Cut(raw, []byte{'\n'})
		if len(p.pending)+len(part) > maxPageBytes {
			return 0, errors.New("oversized checkpoint")
		}
		p.pending = append(p.pending, part...)
		if !complete {
			break
		}
		var page checkpointPageResult
		if err := json.Unmarshal(p.pending, &page); err != nil {
			return 0, err
		}
		select {
		case p.events <- page:
		default:
			return 0, errors.New("checkpoint observer fell behind")
		}
		p.pending = p.pending[:0]
		raw = rest
	}
	return n, nil
}

func (p *checkpointTrace) nextPage(ctx context.Context) (checkpointPageResult, error) {
	if p.events != nil {
		select {
		case page := <-p.events:
			return page, nil
		case <-ctx.Done():
			return checkpointPageResult{}, ctx.Err()
		}
	}
	raw, err := p.command(ctx, "checkpoint", "-advance").Output()
	if err != nil {
		return checkpointPageResult{}, fmt.Errorf("advance checkpoint: %w", err)
	}
	var page checkpointPageResult
	err = json.Unmarshal(raw, &page)
	return page, err
}

func TestCheckpointRouteOrder(t *testing.T) {
	for _, tc := range []struct {
		policy string
		peer   int
		want   string
	}{
		{"", 0, "a,b"}, {"split", 1, "b,a"}, {"shared", 0, "a,b"}, {"shared", 1, "a,b"}, {"random", 1, ""},
	} {
		got, err := checkpointRoutes(tc.policy, tc.peer, "a", "b")
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Fatal(tc, got, err)
		}
	}
}
