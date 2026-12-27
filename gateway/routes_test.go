package main

import (
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRoutesRestrictAddresses(t *testing.T) {
	for _, raw := range []string{"ex.invalid:443", "8.8.8.8:443", "127.0.0.1:0", "127.0.0.1", "127.0.0.1:1,127.0.0.1:1", "[::ffff:127.0.0.1]:443", "127.0.0.1:1,10.0.0.1:1,10.0.0.1:2,10.0.0.1:3,10.0.0.1:4"} {
		if _, err := deliveryRoutes(&tls.Config{}, raw); err == nil {
			t.Fatal("invalid address accepted", raw)
		}
	}
}

func TestPreferredRouteReturnsOnlyAfterSuccessfulFallback(t *testing.T) {
	start := time.Unix(100, 0)
	set := routes{pool: make([]*http.Transport, 2)}
	offline := attempt{err: errors.New("unavailable"), retry: true}
	set.observe(start, offline)
	probe := set.preferAfter
	if set.active != 1 || probe.Sub(start) < 12800*time.Millisecond || probe.Sub(start) >= 25600*time.Millisecond {
		t.Fatal("missing staggered recovery")
	}
	ok := attempt{code: 201}
	set.observe(probe.Add(-time.Nanosecond), ok)
	for _, r := range []attempt{{code: 429, retry: true, err: errors.New("capacity")}, {err: errIdentity}, {code: 409, err: errReply}} {
		set.observe(probe, r)
		if set.active != 1 {
			t.Fatal("changed route without success")
		}
	}
	set.observe(probe, ok)
	if set.active != 0 {
		t.Fatal("preferred gateway stayed idle")
	}
	set.observe(probe, offline)
	if set.active != 1 || set.preferAfter.Sub(probe) < 25600*time.Millisecond || set.preferAfter.Sub(probe) >= 51200*time.Millisecond {
		t.Fatal("failed return was not backed off")
	}
	set.observe(set.preferAfter, ok)
	set.observe(set.preferAfter, ok)
	if set.active != 0 || !set.preferAfter.IsZero() {
		t.Fatal("healthy origin was not restored")
	}
}

func TestReturnToPreferredListenerPreservesReceipt(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	backup, other := s.start(t)
	cfg, err := loadIdentity(s.clientDir, false)
	check(t, err)
	pool, err := deliveryRoutes(cfg, strings.TrimPrefix(base, "https://")+","+strings.TrimPrefix(backup, "https://"))
	check(t, err)
	defer pool.CloseIdleConnections()
	// Model a completed outage with an expired preference timer. The
	// fallback must first accept this request under the original authority.
	pool.active = 1
	pool.preferAfter = time.Unix(1, 0)
	first := post(t.Context(), pool, base+path, sampleID, s.data)
	if first.code != 201 || pool.active != 0 {
		t.Fatal("preferred address was not selected after the reply")
	}
	check(t, other.Close())
	again := post(t.Context(), pool, base+path, sampleID, s.data)
	if again.code != 200 || again.ack != first.ack || !pool.preferAfter.IsZero() {
		t.Fatal("return to preferred listener lost the receipt")
	}
}

func TestRouteFailoverKeepsOrigin(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	good := strings.TrimPrefix(base, "https://")
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	offline := ln.Addr().String()
	check(t, ln.Close())
	cfg, err := loadIdentity(s.clientDir, false)
	check(t, err)
	routes, err := deliveryRoutes(cfg, offline+","+good)
	check(t, err)
	defer routes.CloseIdleConnections()
	origin := "https://" + offline
	ack, err := deliver(t.Context(), routes, origin, sampleID, s.data)
	check(t, err)
	if routes.active != 1 || ack.Message != sampleID {
		t.Fatal("did not move to healthy gateway")
	}
	replay := post(t.Context(), routes, base+path, sampleID, s.data)
	if replay.code != 200 || replay.ack != ack {
		t.Fatal("changed receipt")
	}
	conflict := post(t.Context(), routes, base+path, sampleID, append(s.data, ' '))
	if conflict.code != 409 || routes.active != 1 {
		t.Fatal("routed around conflict")
	}
	bad, err := deliveryRoutes(cfg, good+","+offline)
	check(t, err)
	defer bad.CloseIdleConnections()
	failure := post(t.Context(), bad, "https://untrusted.invalid"+path, sampleID, s.data)
	if failure.retry || !errors.Is(failure.err, errIdentity) || bad.active != 0 {
		t.Fatal("routed around bad certificate")
	}
}

func TestRoutesRebalanceOnlyAfterTheEntireSetFailed(t *testing.T) {
	now := time.Unix(100, 0)
	down := attempt{retry: true, code: 503, err: errReply}
	success := attempt{code: 201}
	for _, size := range []int{2, 3, 4} {
		r := routes{pool: make([]*http.Transport, size)}
		for range size + 1 {
			r.observe(now, down)
		}
		old := r.preferAfter
		if r.active != 1 || r.failedRoutes != size {
			t.Fatal("incorrect failure history")
		}
		r.observe(now, attempt{code: 429, err: errReply, retry: true})
		if r.active != 1 || r.preferAfter != old {
			t.Fatal("rotated on overload")
		}
		r.observe(now, success)
		delay := r.preferAfter.Sub(now)
		if r.active != 1 || delay < 400*time.Millisecond || delay >= 800*time.Millisecond || r.failedRoutes != 0 {
			t.Fatal("missing bounded redistribution", delay)
		}
		r.observe(r.preferAfter, success)
		if r.active != 0 {
			t.Fatal("preferred route was not restored")
		}
		r.observe(now.Add(time.Second), down)
		old = r.preferAfter
		r.observe(now.Add(2*time.Second), success)
		if r.preferAfter != old || r.active != 1 {
			t.Fatal("single-route failure lost its cooldown")
		}
	}
}
