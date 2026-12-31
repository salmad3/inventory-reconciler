package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestWatchFinishesOnlyTheCurrentAttempt(t *testing.T) {
	for _, finish := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			b := groupedBox(t, "handoff")
			_, err := b.enqueueGroup([]evidence{{uuid(1), []byte("one")}, {uuid(2), []byte("two")}})
			check(t, err)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			calls := 0
			d := consumer{box: b, target: "https://receiver.invalid" + path, finishCurrent: finish}
			d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
				calls++
				stop()
				if req.Context().Err() != nil {
					return nil, req.Context().Err()
				}
				if !finish {
					t.Fatal("default no longer interrupts requests")
				}
				time.Sleep(250 * time.Millisecond)
				raw, err := json.Marshal(acknowledgment{uuid(1), fingerprint([]byte("one"))})
				check(t, err)
				return reply(201, string(raw)), nil
			})
			if err := d.run(ctx, true, io.Discard); !errors.Is(err, context.Canceled) || calls != 1 {
				t.Fatal("watch did not stop after one attempt", calls, err)
			}
			reopened, err := openBox(b.root)
			check(t, err)
			ids, err := reopened.pendingIDs()
			check(t, err)
			want := []string{uuid(1), uuid(2)}
			if finish {
				want = want[1:]
			}
			if !slices.Equal(ids, want) {
				t.Fatal("wrong pending entries after shutdown", ids)
			}
		})
	}
}

func TestWatchShutdownPreservesAttemptDeadline(t *testing.T) {
	for _, budget := range []time.Duration{2 * time.Second, time.Minute} {
		synctest.Test(t, func(t *testing.T) {
			b := groupedBox(t, "timeout")
			_, err := b.enqueueGroup([]evidence{{uuid(1), []byte("one")}})
			check(t, err)
			ctx, stop := context.WithTimeout(t.Context(), budget)
			defer stop()
			d := consumer{box: b, target: "https://receiver.invalid" + path, finishCurrent: true}
			d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
				stop()
				<-req.Context().Done()
				return nil, req.Context().Err()
			})
			at := time.Now()
			if err := d.run(ctx, true, io.Discard); !errors.Is(err, context.Canceled) || time.Since(at) != min(budget, attemptBudget) {
				t.Fatal("changed attempt budget", time.Since(at), err)
			}
			row, err := b.get(uuid(1), false)
			check(t, err)
			if row.State != "pending" || row.Attempts != 1 {
				t.Fatal("unverified attempt lost or retried at shutdown")
			}
		})
	}
	if err := runOutbox(t.Context(), []string{"drain", "-finish-current"}); err == nil || err.Error() != "-finish-current requires -watch" {
		t.Fatal("accepted one-shot drain", err)
	}
}

func TestUnavailablePacingIsBoundedAndResets(t *testing.T) {
	d := new(consumer)
	r := attempt{code: 503, retry: true, wait: time.Second, err: errors.New("unavailable")}
	for _, floor := range []time.Duration{time.Second, time.Second, 1500 * time.Millisecond, 1500 * time.Millisecond} {
		if got := d.routeDelay(r); got < floor || got >= floor+500*time.Millisecond {
			t.Fatal(got)
		}
	}
	if got := d.routeDelay(attempt{code: 201}); got != 0 || d.routeDelay(r) != time.Second {
		t.Fatal("success did not reset pause")
	}
	r.wait = 5 * time.Second
	if got := d.routeDelay(r); got != r.wait {
		t.Fatal("ignored retry minimum")
	}
	r.code = 429
	r.wait = time.Second
	if got := d.routeDelay(r); got != time.Second || d.failures != 1 {
		t.Fatal("overload extended outage")
	}
	for _, floor := range []time.Duration{time.Second, 1500 * time.Millisecond, 1500 * time.Millisecond} {
		if got := d.routeDelay(r); got < floor || got >= floor+500*time.Millisecond {
			t.Fatal("overload pacing", got)
		}
	}
	r.retry = false
	if d.routeDelay(r) != 0 {
		t.Fatal("delayed permanent refusal")
	}
}

func TestUnansweredRequestsSlowDownAcrossIDs(t *testing.T) {
	d := new(consumer)
	r := attempt{err: errors.New("no reply"), retry: true}
	for _, floor := range []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 800 * time.Millisecond} {
		if got := d.routeDelay(r); got < floor || got >= floor*2 {
			t.Fatal(got)
		}
	}
	d.routeDelay(attempt{code: 201})
	if d.routeDelay(r) != 200*time.Millisecond {
		t.Fatal("late route recovery")
	}
}

func TestWatchRechecksRefusedKeysAfterRecovery(t *testing.T) {
	for _, code := range []int{0, 429, 503, 504} {
		for _, watch := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				box := groupedBox(t, "recovery")
				for i := 1; i <= groupSize+1; i++ {
					_, err := box.enqueue(uuid(i), []byte("data"))
					check(t, err)
				}
				var seen []string
				var first time.Time
				d := consumer{box: box, target: "https://receiver.invalid" + path, interval: 80 * time.Millisecond}
				d.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
					id := r.Header.Get("Idempotency-Key")
					seen = append(seen, id)
					if len(seen) == 1 {
						first = time.Now()
						if code == 0 {
							return nil, errors.New("no reply")
						}
						res := reply(code, "")
						res.Header.Set("Retry-After", "1")
						return res, nil
					}
					if (code != 0 && time.Since(first) < time.Second) || time.Since(first) < 200*time.Millisecond {
						t.Fatal("route resumed too early")
					}
					if id == uuid(1) {
						stored, err := box.get(id, false)
						check(t, err)
						if stored.Attempts != 1 || stored.Next > time.Now().UnixMilli() {
							t.Fatal("skipped durable deadline")
						}
					}
					raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
					check(t, err)
					return reply(201, string(raw)), nil
				})
				p, err := d.pass(t.Context(), watch)
				check(t, err)
				if watch {
					if len(seen) != groupSize+2 || seen[groupSize] != uuid(1) || seen[groupSize+1] != uuid(groupSize+1) || p.Pending != 0 || p.Sent != groupSize+1 {
						t.Fatal(seen, p)
					}
				} else if len(seen) != groupSize+1 || p.Pending != 1 || p.Sent != groupSize || p.Oldest == 0 {
					t.Fatal(seen, p)
				}
			})
		}
	}

}

func TestRecoveryQueueDoesNotMultiplyAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		box := groupedBox(t, "sustained")
		const total = 3 * groupSize
		for i := 1; i <= total; i++ {
			_, err := box.enqueue(uuid(i), []byte("data"))
			check(t, err)
		}
		count := 0
		d := consumer{box: box, target: "https://receiver.invalid" + path}
		d.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
			count++
			if count == total {
				id := r.Header.Get("Idempotency-Key")
				raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
				check(t, err)
				return reply(201, string(raw)), nil
			}
			return reply(503, ""), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		if count != total+2*groupSize || p.Pending != total-1 || p.Sent != 1 || p.Oldest == 0 {
			t.Fatal(count, p)
		}
		for i := 1; i <= total; i++ {
			got, err := box.get(uuid(i), false)
			check(t, err)
			want := 1
			if i <= 2*groupSize {
				want = 2
			}
			if got.Attempts != want {
				t.Fatal("unexpected attempts", i, got.Attempts)
			}
		}
	})
}

func TestRecoveryKeepsAnOlderDurableDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		box := groupedBox(t, "long-backoff")
		for i := 1; i <= groupSize; i++ {
			_, err := box.enqueue(uuid(i), []byte("data"))
			check(t, err)
		}
		// This id has already failed during prior runs. Its next pause
		// must outlast the route pause and the arrival of a healthy reply.
		check(t, box.groupTx(true, func(j journal) error {
			e, err := j.current(uuid(1))
			if err != nil {
				return err
			}
			e.Attempts = 7
			return j.save(e)
		}))
		calls := 0
		d := consumer{box: box, target: "https://receiver.invalid" + path}
		d.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				res := reply(503, "")
				res.Header.Set("Retry-After", "1")
				return res, nil
			}
			id := r.Header.Get("Idempotency-Key")
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		e, err := box.get(uuid(1), false)
		check(t, err)
		if calls != groupSize || p.Pending != 1 || p.Oldest != e.Created || e.Attempts != 8 || e.Next <= time.Now().UnixMilli() {
			t.Fatal("recovery bypassed the durable retry deadline")
		}
		time.Sleep(time.Until(time.UnixMilli(e.Next)))
		p, err = d.pass(t.Context(), true)
		check(t, err)
		if calls != groupSize+1 || p.Pending != 0 || p.Sent != 1 {
			t.Fatal("eligible retry never sent")
		}
	})
}

func TestFirstHealthyReplyPrioritizesRefusedKeysWithoutLosingPrefetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		box := groupedBox(t, "restore")
		const n = prefetchLimit + groupSize + 3
		for i := 1; i <= n; i += groupSize {
			batch := make([]evidence, 0, groupSize)
			for j := i; j <= n && j < i+groupSize; j++ {
				batch = append(batch, evidence{uuid(j), []byte(uuid(j))})
			}
			_, err := box.enqueueGroup(batch)
			check(t, err)
		}
		seen := []string{}
		d := consumer{box: box, target: "https://receiver.invalid" + path}
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			id := req.Header.Get("Idempotency-Key")
			seen = append(seen, id)
			if len(seen) <= 2 {
				r := reply(503, "")
				r.Header.Set("Retry-After", "1")
				return r, nil
			}
			if len(seen) == 3 {
				time.Sleep(time.Second)
			}
			body, err := io.ReadAll(req.Body)
			check(t, err)
			if string(body) != id {
				t.Fatal("body changed on resumed scan")
			}
			raw, err := json.Marshal(acknowledgment{id, fingerprint(body)})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		want := []string{uuid(1), uuid(2), uuid(3), uuid(1), uuid(2)}
		for i := 4; i <= n; i++ {
			want = append(want, uuid(i))
		}
		if p.Sent != n || p.Pending != 0 || p.Held != 0 || !slices.Equal(seen, want) {
			t.Fatal(p, seen)
		}
	})
}

// A slow journal sync must not restart the receiver's wait from zero.
func TestWatchCountsPersistenceTowardRoutePause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := groupedBox(t, "pace-persist")
		_, err := b.enqueueGroup([]evidence{{uuid(1), []byte("one")}, {uuid(2), []byte("two")}})
		check(t, err)
		var calls []time.Time
		d := consumer{box: b, target: "https://receiver.invalid" + path, interval: 50 * time.Millisecond}
		d.timings = json.NewEncoder(persistDelay{})
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			if len(calls) == 1 {
				a := reply(429, "")
				a.Header.Set("Retry-After", "1")
				return a, nil
			}
			body, err := json.Marshal(acknowledgment{uuid(2), fingerprint([]byte("accepted"))})
			check(t, err)
			return reply(201, string(body)), nil
		})
		_, err = d.pass(t.Context(), false)
		check(t, err)
		if len(calls) != 2 || calls[1].Sub(calls[0]) != time.Second {
			t.Fatal("persistence and Retry-After added together", calls)
		}
		e, err := b.get(uuid(1), false)
		check(t, err)
		if e.Next < calls[0].Add(time.Second).UnixMilli() || e.State != "pending" {
			t.Fatal("lost durable retry deadline")
		}
	})
}

type persistDelay struct{}

func (persistDelay) Write(raw []byte) (int, error) {
	var sample senderSample
	if err := json.Unmarshal(raw, &sample); err != nil {
		return 0, err
	}
	if sample.Phase == "persist" {
		time.Sleep(750 * time.Millisecond)
	}
	return len(raw), nil
}

func TestWatchReleasesCapacityAfterSlowReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		box := groupedBox(t, "slow-reply")
		var jobs []evidence
		for i := 1; i <= 3; i++ {
			jobs = append(jobs, evidence{uuid(i), []byte("data")})
		}
		_, err := box.enqueueGroup(jobs)
		check(t, err)
		d := consumer{box: box, target: "https://receiver.invalid" + path, interval: 50 * time.Millisecond}
		d.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
			id := r.Header.Get("Idempotency-Key")
			switch id {
			case uuid(2):
				time.Sleep(500 * time.Millisecond)
			case uuid(3):
				ids, err := box.pendingIDs()
				check(t, err)
				if !slices.Equal(ids, []string{uuid(3)}) {
					t.Fatal("completed receipts still occupy the window", ids)
				}
			}
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte("data"))})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		if p.Sent != len(jobs) {
			t.Fatal(p)
		}
	})
}

func TestAdaptiveWatchBackoffAfterHandshakeClose(t *testing.T) {
	for _, tc := range []struct {
		name                                           string
		adaptive, watch, handshake, connected, shorter bool
	}{
		{name: "closed during handshake", adaptive: true, watch: true, handshake: true, shorter: true},
		{name: "lost reply", adaptive: true, watch: true, connected: true},
		{name: "another connection won", adaptive: true, watch: true, handshake: true, connected: true},
		{name: "unknown failure", adaptive: true, watch: true},
		{name: "fixed rate", watch: true, handshake: true},
		{name: "single pass", adaptive: true, handshake: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := groupedBox(t, "handshake")
				e, err := b.enqueue(uuid(1), []byte("original"))
				check(t, err)
				e.Attempts = 7
				check(t, b.groupTx(true, func(j journal) error { return j.save(e) }))
				d := consumer{box: b, target: "https://receiver.invalid" + path}
				if tc.adaptive {
					d.pace, err = newPace(2, 12)
					check(t, err)
					d.interval = d.pace.interval()
				}
				calls := 0
				d.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
					calls++
					if trace := httptrace.ContextClientTrace(r.Context()); trace != nil {
						if tc.handshake && trace.TLSHandshakeDone != nil {
							trace.TLSHandshakeDone(tls.ConnectionState{}, io.EOF)
						}
						if tc.connected && trace.GotConn != nil {
							trace.GotConn(httptrace.GotConnInfo{})
						}
					}
					return nil, io.EOF
				})
				p, err := d.pass(t.Context(), tc.watch)
				check(t, err)
				saved, err := b.get(e.ID, false)
				check(t, err)
				delay := time.Until(time.UnixMilli(saved.Next))
				floor := 25600 * time.Millisecond
				if tc.shorter {
					floor = 3200 * time.Millisecond
				}
				if calls != 1 || p.Pending != 1 || saved.Attempts != 8 || string(saved.Body) != "original" || delay < floor || delay >= 2*floor {
					t.Fatal(calls, p, saved.Attempts, delay)
				}
			})
		})
	}
}

func TestHandshakeCloseOnFullListener(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer ln.Close()
	// Hold the only slot open. Accept closes the next TCP connection
	// before any HTTP request can arrive.
	bounded := &boundedListener{ln, make(chan struct{}, 1)}
	bounded.active <- struct{}{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = bounded.Accept()
	}()
	tr := transport(&tls.Config{MinVersion: tls.VersionTLS13})
	defer tr.CloseIdleConnections()
	pace, err := newPace(2, 12)
	check(t, err)
	d := consumer{pace: pace, transport: tr, target: "https://" + ln.Addr().String() + path}
	result := d.send(t.Context(), entry{ID: uuid(1), Body: []byte("input"), Attempts: 7}, true)
	check(t, ln.Close())
	<-done
	if !result.handshakeClosed || result.code != 0 || !result.retry || result.err == nil {
		t.Fatal("missing close during handshake", result)
	}
}

func TestWatchSeesRefillsBeforeSleeping(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := groupedBox(t, "refill")
		push := func(n int) {
			_, err := b.enqueue(uuid(n), []byte("data"))
			check(t, err)
		}
		push(1)
		d := consumer{box: b, target: "https://receiver.invalid" + path, interval: 25 * time.Millisecond}
		var calls []time.Time
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			id := req.Header.Get("Idempotency-Key")
			if id != uuid(len(calls)) {
				t.Fatal("reordered or repeated delivery", id)
			}
			if len(calls) < 5 {
				push(len(calls) + 1)
			}
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte("ack"))})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		var clock scanClock
		for i := 1; i <= 5; i++ {
			p, err := d.pass(t.Context(), true)
			check(t, err)
			if p.Sent != 1 || p.Pending != 0 || p.Held != 0 {
				t.Fatal(p)
			}
			pause := clock.delay(time.Now(), true, p)
			if i == 5 && pause != 40*time.Millisecond {
				t.Fatal("idle poll", pause)
			}
			time.Sleep(pause)
		}
		for i := 1; i < len(calls); i++ {
			if delta := calls[i].Sub(calls[i-1]); delta != d.interval {
				t.Fatalf("refilled queue waited %s, pace %s", delta, d.interval)
			}
		}
	})
}

func TestReceiptFlushUsesFirstReplyAndIncludesPacing(t *testing.T) {
	for _, tc := range []struct {
		threshold time.Duration
		counts    []int
	}{
		{0, []int{5, 5, 3, 3, 1}},
		{500 * time.Millisecond, []int{5, 5, 5, 5, 1}},
		{time.Second, []int{5, 5, 5, 5, 5}},
	} {
		synctest.Test(t, func(t *testing.T) {
			box := groupedBox(t, "paced-receipts")
			var rows []evidence
			for i := 1; i <= 5; i++ {
				rows = append(rows, evidence{uuid(i), []byte("data")})
			}
			_, err := box.enqueueGroup(rows)
			check(t, err)
			d := consumer{box: box, target: "https://receiver.invalid" + path, interval: 125 * time.Millisecond, flushAfter: tc.threshold}
			start := time.Now()
			var counts []int
			d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
				ids, err := box.pendingIDs()
				check(t, err)
				counts = append(counts, len(ids))
				raw, err := json.Marshal(acknowledgment{req.Header.Get("Idempotency-Key"), fingerprint([]byte("data"))})
				check(t, err)
				return reply(201, string(raw)), nil
			})
			p, err := d.pass(t.Context(), true)
			check(t, err)
			pending, err := box.pendingIDs()
			check(t, err)
			if !slices.Equal(counts, tc.counts) || time.Since(start) != 500*time.Millisecond || p.Sent != 5 || len(pending) != 0 {
				t.Fatal(tc, counts, p, pending)
			}
		})
	}
}

func TestReceiptFlushKeepsUnverifiedWorkPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		box := groupedBox(t, "flush-error")
		_, err := box.enqueueGroup([]evidence{{uuid(1), []byte("a")}, {uuid(2), []byte("b")}, {uuid(3), []byte("c")}})
		check(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		d := consumer{box: box, target: "https://receiver.invalid" + path, flushAfter: time.Second}
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			if req.Header.Get("Idempotency-Key") == uuid(1) {
				raw, err := json.Marshal(acknowledgment{uuid(1), fingerprint([]byte("a"))})
				check(t, err)
				return reply(201, string(raw)), nil
			}
			cancel()
			return reply(503, ""), nil
		})
		if _, err := d.pass(ctx, true); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		reopened, err := openBox(box.root)
		check(t, err)
		for i, want := range []int{1, 1, 0} {
			row, err := reopened.get(uuid(i+1), false)
			check(t, err)
			if row.Attempts != want || (row.State == "confirmed") != (i == 0) || i == 1 && row.Next == 0 {
				t.Fatal(i, row.Attempts, row.State)
			}
		}
	})
	for _, value := range []string{"0", "-1ms", "5us", "1001ms"} {
		err := runOutbox(t.Context(), []string{"drain", "-watch", "-flush-after", value})
		if err == nil || err.Error() != "-flush-after must be between 1ms and 1s" {
			t.Fatal(value, err)
		}
	}
}

func TestCheckpointWatchRetriesTheGapBeforeLaterLines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := sourceBox(t, 12)
		check(t, b.enableReceiptCheckpoint())
		data := sourceLines(t, 90, 60, 70, 30, 20, 10, 50, 40, 1, 2, 3, 4)
		check(t, feed(t, b, data, io.Discard))
		d := consumer{box: b, target: "https://receiver.invalid" + path, interval: 125 * time.Millisecond}
		var ids []string
		first := time.Now()
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			id := req.Header.Get("Idempotency-Key")
			ids = append(ids, id)
			if len(ids) == 1 {
				r := reply(503, "")
				r.Header.Set("Retry-After", "1")
				return r, nil
			}
			if len(ids) == 2 {
				if time.Since(first) < time.Second {
					t.Fatal("ignored route pause")
				}
				time.Sleep(300 * time.Millisecond)
			}
			body, err := io.ReadAll(req.Body)
			check(t, err)
			if string(body) != "original" {
				t.Fatal("changed bytes")
			}
			raw, err := json.Marshal(acknowledgment{id, fingerprint(body)})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		if p.Sent != 12 || p.Pending != 0 || len(ids) != 13 || !slices.Equal(ids[:4], []string{uuid(90), uuid(60), uuid(90), uuid(70)}) {
			t.Fatal(p, ids)
		}
		expectCursor(t, b, data, 12)
	})
}

func TestCheckpointWatchSkipsANotYetDueGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := sourceBox(t, 4)
		check(t, b.enableReceiptCheckpoint())
		data := sourceLines(t, 9, 8, 6, 7)
		check(t, feed(t, b, data, io.Discard))
		before, err := b.get(uuid(9), false)
		check(t, err)
		check(t, b.finish(before, attempt{code: 503, err: errReply, retry: true, wait: time.Minute}))
		d := consumer{box: b, target: "https://receiver.invalid" + path}
		var ids []string
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			id := req.Header.Get("Idempotency-Key")
			ids = append(ids, id)
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		if p.Pending != 1 || p.Sent != 3 || !slices.Equal(ids, []string{uuid(8), uuid(6), uuid(7)}) {
			t.Fatal(p, ids)
		}
		expectCursor(t, b, data, 0)
		delayed, err := b.get(uuid(9), false)
		check(t, err)
		time.Sleep(time.Until(time.UnixMilli(delayed.Next)))
		p, err = d.pass(t.Context(), true)
		check(t, err)
		if p.Pending != 0 || p.Sent != 1 || ids[3] != uuid(9) {
			t.Fatal(p, ids)
		}
		expectCursor(t, b, data, 4)
	})
}

func TestCheckpointWatchReopensWhenAGapBecomesDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		box := sourceBox(t, 4)
		input := sourceLines(t, 4, 3, 2, 1)
		check(t, feed(t, box, input, io.Discard))
		before, err := box.get(uuid(4), false)
		check(t, err)
		check(t, box.finish(before, attempt{code: 503, err: errReply, retry: true, wait: time.Second}))
		saved, err := box.get(uuid(4), false)
		check(t, err)
		b, err := openBox(box.root)
		check(t, err)
		check(t, b.enableReceiptCheckpoint())
		d := consumer{box: b, target: "https://receiver.invalid" + path}
		var ids []string
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			id := req.Header.Get("Idempotency-Key")
			if id == uuid(4) && time.Now().UnixMilli() < saved.Next {
				t.Fatal("retried before the saved deadline")
			}
			ids = append(ids, id)
			if len(ids) == 2 {
				time.Sleep(time.Until(time.UnixMilli(saved.Next)))
			}
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte(id))})
			check(t, err)
			return reply(200, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		if p.Pending != 0 || p.Sent != 4 || !slices.Equal(ids, []string{uuid(3), uuid(2), uuid(4), uuid(1)}) {
			t.Fatal(p, ids)
		}
		expectCursor(t, b, input, 4)
	})
}

func TestCheckpointWatchRetainsBackoffUntilLaterHealthyReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := sourceBox(t, 8)
		check(t, b.enableReceiptCheckpoint())
		input := sourceLines(t, 1, 2, 3, 4, 5)
		check(t, feed(t, b, input, io.Discard))
		for range 4 {
			e, err := b.get(uuid(1), false)
			check(t, err)
			check(t, b.finish(e, attempt{code: 503, err: errReply, retry: true, wait: time.Second}))
			e, err = b.get(uuid(1), false)
			check(t, err)
			time.Sleep(time.Until(time.UnixMilli(e.Next)))
		}
		d := consumer{box: b, target: "https://receiver.invalid" + path, interval: 125 * time.Millisecond}
		var ids []string
		var due time.Time
		d.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			id := req.Header.Get("Idempotency-Key")
			ids = append(ids, id)
			if len(ids) == 1 {
				res := reply(503, "")
				res.Header.Set("Retry-After", "1")
				return res, nil
			}
			if len(ids) == 2 {
				e, err := b.get(uuid(1), false)
				check(t, err)
				due = time.UnixMilli(e.Next)
				if !time.Now().Before(due) {
					t.Fatal("test needs an outstanding per-ID deadline")
				}
			}
			if len(ids) == 3 {
				time.Sleep(time.Until(due))
			}
			if id == uuid(1) && time.Now().Before(due) {
				t.Fatal("retried too early")
			}
			raw, err := json.Marshal(acknowledgment{id, fingerprint([]byte("original"))})
			check(t, err)
			return reply(201, string(raw)), nil
		})
		p, err := d.pass(t.Context(), true)
		check(t, err)
		if p.Sent != 5 || p.Pending != 0 || !slices.Equal(ids, []string{uuid(1), uuid(2), uuid(3), uuid(1), uuid(4), uuid(5)}) {
			t.Fatal("dropped a due retry after the first healthy reply", p, ids)
		}
		expectCursor(t, b, input, 5)
	})
}

func TestRefusedBatchSelectsDueKeysIndependently(t *testing.T) {
	var r refusedBatch
	for i, n := range []int64{50, 10, 20, 10, 40} {
		r.remember(entry{ID: uuid(i + 1), Next: n, Created: 1})
	}
	if r.due(9) || !r.due(10) || !slices.Equal(r.takeDue(10), []string{uuid(2), uuid(4)}) {
		t.Fatal("mixed retry deadlines")
	}
	if r.due(11) || !slices.Equal(r.takeDue(40), []string{uuid(3), uuid(5)}) {
		t.Fatal("discarded a later key")
	}
	if !slices.Equal(r.takeDue(55), []string{uuid(1)}) || len(r) > 0 {
		t.Fatal("lost or repeated a key")
	}
}
