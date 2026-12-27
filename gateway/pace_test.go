package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestSenderPaceHonorsCeilingAndFeedback(t *testing.T) {
	for _, bad := range [][2]int{{-1, 3}, {5, 4}, {1, 0}, {1, 1001}} {
		if _, err := newPace(bad[0], bad[1]); err == nil {
			t.Fatal("wrong rate accepted")
		}
	}
	now := time.Now()
	good := attempt{code: 201, ack: acknowledgment{sampleID, fingerprint([]byte("ok"))}}
	fixed, err := newPace(0, 7)
	check(t, err)
	p, err := newPace(1, 4)
	check(t, err)
	if p.interval() != time.Second {
		t.Fatal("missed initial ceiling")
	}
	for i := 1; i <= 24; i++ {
		now = now.Add(p.interval())
		p.observe(now, good, true)
		if p.interval()*4 < time.Second {
			t.Fatal("exceeded ceiling")
		}
		if i == 1 && p.interval() != time.Second/2 {
			t.Fatal("ignored verified backlog")
		}
	}
	if p.interval() != time.Second/4 {
		t.Fatal("never reached cap")
	}
	for _, code := range []int{429, 503, 0} {
		now = now.Add(time.Second)
		refusal := attempt{code: code, err: errors.New("retry"), retry: true}
		p.observe(now, refusal, true)
		fixed.observe(now, refusal, true)
		if p.interval() < time.Second/2 || fixed.interval()*7 < time.Second || fixed.rate != 7 {
			t.Fatal("incorrect congestion response")
		}
	}
	if p.interval() != time.Second {
		t.Fatal("missing rate floor")
	}
	for _, a := range []attempt{{code: 200}, {code: 409, err: errReply}, {code: 201, err: errReply}} {
		p.observe(now, a, true)
		if p.rate != 1 {
			t.Fatal("unverified reply accelerated sender")
		}
	}
	p.observe(now, good, false)
	if p.rate != 1 {
		t.Fatal("no pending work")
	}
	p.observe(now, good, true)
	if p.rate != 2 {
		t.Fatal("failed to resume")
	}
	p.observe(now.Add(3*time.Second), good, false)
	if p.rate != 1 {
		t.Fatal("retained stale capacity")
	}
}

func TestSenderPacePreservesRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := groupedBox(t, "pace")
		var rows []evidence
		for i := range groupSize {
			rows = append(rows, evidence{uuid(i + 1), []byte("same")})
		}
		_, err := b.enqueueGroup(rows)
		check(t, err)
		p, err := newPace(1, 4)
		check(t, err)
		d := consumer{box: b, pace: p, interval: p.interval(), target: "https://receiver.invalid" + path}
		var calls []time.Time
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			if len(calls) == 4 {
				r := reply(503, "")
				r.Header.Set("Retry-After", "1")
				return r, nil
			}
			id := req.Header.Get("Idempotency-Key")
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		progress, err := d.pass(t.Context(), false)
		check(t, err)
		if progress.Pending != 1 || len(calls) != groupSize {
			t.Fatal("delivery accounting", progress)
		}
		for i := 1; i < len(calls); i++ {
			delta := calls[i].Sub(calls[i-1])
			if delta < time.Second/4 || i == 4 && delta < time.Second || i == 1 && delta != time.Second/2 {
				t.Fatal(i, delta)
			}
		}
	})
}

func TestSenderPaceCanGrowBeyondOneSnapshot(t *testing.T) {
	p, err := newPace(2, 12)
	check(t, err)
	good := attempt{code: 201, ack: acknowledgment{sampleID, fingerprint([]byte("ok"))}}
	now := time.Now()
	for range 32 {
		for i := range 4 {
			now = now.Add(p.interval())
			p.observe(now, good, i != 3)
		}
	}
	if p.rate != 12 {
		t.Fatal("small producer window capped a busy sender", p.rate)
	}
	for range 10 {
		p.observe(now, good, false)
	}
	if p.rate != 12 {
		t.Fatal("unexpected rate")
	}
}
