package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func reply(code int, body string) *http.Response {
	return &http.Response{
		StatusCode: code, ProtoMajor: 2,
		Header: http.Header{"Content-Type": {"application/json"}},
		Body:   io.NopCloser(strings.NewReader(body)),
		TLS: &tls.ConnectionState{
			Version:        tls.VersionTLS13,
			VerifiedChains: [][]*x509.Certificate{{new(x509.Certificate)}},
		},
	}
}

func TestNeverFollowOrRetryPermanentFailures(t *testing.T) {
	for _, code := range []int{301, 302, 307, 308, 400, 401, 403, 409, 413, 415, 422} {
		calls := 0
		rt := roundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			res := reply(code, "private")
			res.Header.Set("Location", "https://elsewhere.invalid/")
			return res, nil
		})
		_, err := deliver(t.Context(), rt, "https://receiver.invalid", sampleID, []byte("test"))
		if err == nil || calls != 1 || strings.Contains(err.Error(), "private") {
			t.Fatal(code, calls)
		}
	}
}

func TestInvalidAcknowledgments(t *testing.T) {
	valid := acknowledgment{sampleID, strings.Repeat("a", 64)}
	body, err := json.Marshal(valid)
	check(t, err)
	for _, bad := range []string{
		"", "{}", string(body) + "{}", strings.Replace(string(body), sampleID, "other", 1),
		strings.Replace(string(body), valid.Receipt, "invalid", 1),
		string(body) + strings.Repeat(" ", 512),
		strings.Replace(string(body), "{", `{"message_id":"wrong",`, 1),
		strings.Replace(string(body), "{", `{"status":"consistent",`, 1),
	} {
		rt := roundTrip(func(*http.Request) (*http.Response, error) { return reply(201, bad), nil })
		if result := post(t.Context(), rt, "https://receiver.invalid"+path, sampleID, nil); result.err == nil || result.retry {
			t.Errorf("accepted an ambiguous reply")
		}
	}
}

func TestBoundedRetryRetainsBytesAndID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		began := time.Now()
		count := 0
		rt := roundTrip(func(r *http.Request) (*http.Response, error) {
			count++
			raw, err := io.ReadAll(r.Body)
			check(t, err)
			if r.GetBody != nil {
				t.Fatal("transport can replay a sent body outside the retry budget")
			}
			if r.Header.Get("Idempotency-Key") != sampleID || string(raw) != "immutable" {
				t.Fatal("retry changed")
			}
			return reply(503, ""), nil
		})
		if _, err := deliver(t.Context(), rt, "https://receiver.invalid", sampleID, []byte("immutable")); err == nil || count != maxAttempts {
			t.Fatal("retry budget ignored")
		}
		if elapsed := time.Since(began); elapsed < 6200*time.Millisecond || elapsed >= 12400*time.Millisecond {
			t.Fatal("unexpected backoff", elapsed)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		count = 0
		if _, err := deliver(ctx, rt, "https://receiver.invalid", sampleID, []byte("immutable")); err == nil || count > 1 {
			t.Fatal("cancellation ignored")
		}
	})
}

func TestRetryDeadlineAndReceiverBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		denied := roundTrip(func(*http.Request) (*http.Response, error) {
			calls++
			r := reply(429, "")
			if calls == 1 {
				r.Header.Set("Retry-After", "1")
			} else {
				r.Header.Set("Retry-After", "120")
			}
			return r, nil
		})
		_, err := deliver(t.Context(), denied, "https://receiver.invalid", sampleID, []byte("test"))
		if err == nil || calls != 2 || time.Since(start) < time.Second {
			t.Fatal("ignored receiver backoff")
		}

		start, calls = time.Now(), 0
		stalled := roundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		_, err = deliver(t.Context(), stalled, "https://receiver.invalid", sampleID, []byte("test"))
		if err == nil || calls != 3 || time.Since(start) != 40*time.Second {
			t.Fatal("stalled calls exceeded the shared budget", calls, time.Since(start))
		}
	})
}

func TestSeparateWorkersContendingForOneID(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	tr := sender(t, s.clientDir)
	var results [2]attempt
	var wg sync.WaitGroup
	ready := make(chan struct{})
	for i := range results {
		wg.Go(func() {
			<-ready
			results[i] = post(t.Context(), tr, base+path, sampleID, s.data)
		})
	}
	close(ready)
	wg.Wait()
	for _, res := range results {
		if res.err != nil || res.ack != results[0].ack {
			t.Fatal("concurrent acknowledgments differ", res.err)
		}
	}
}

func TestSubmitSpreadsRepeatedAdmissionRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var calls []time.Time
		rt := roundTrip(func(r *http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			body, err := io.ReadAll(r.Body)
			check(t, err)
			if r.Header.Get("Idempotency-Key") != sampleID || string(body) != "immutable" {
				t.Fatal("changed retry")
			}
			if len(calls) <= 4 {
				res := reply(429, "")
				res.Header.Set("Retry-After", "1")
				return res, nil
			}
			if len(calls) == 5 {
				return nil, io.ErrUnexpectedEOF // committed, but the receipt was lost
			}
			data, err := json.Marshal(acknowledgment{sampleID, fingerprint(body)})
			check(t, err)
			return reply(200, string(data)), nil
		})
		ack, err := deliver(t.Context(), rt, "https://receiver.invalid", sampleID, []byte("immutable"))
		check(t, err)
		if ack.Receipt != fingerprint([]byte("immutable")) || len(calls) != 6 || time.Since(start) >= 40*time.Second {
			t.Fatal("did not recover within the existing budget")
		}
		for i, floor := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second, 3200 * time.Millisecond} {
			if delta := calls[i+1].Sub(calls[i]); delta < floor || delta >= 2*floor {
				t.Fatal("attempt", i+2, "wait", delta, "minimum", floor)
			}
		}
	})
}

func TestSubmitReservesLastAdmissionRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		rt := roundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls <= 4 {
				return nil, io.ErrUnexpectedEOF
			}
			if calls == 5 {
				res := reply(429, "")
				res.Header.Set("Retry-After", "1")
				return res, nil
			}
			if elapsed := time.Since(start); elapsed < 15*time.Second || elapsed > 23*time.Second {
				t.Fatal("last attempt started outside the recovery window", elapsed)
			}
			end, _ := r.Context().Deadline()
			if time.Until(end) < 17*time.Second {
				t.Fatal("spent the final request budget on backoff")
			}
			body, err := json.Marshal(acknowledgment{sampleID, fingerprint([]byte("original"))})
			check(t, err)
			return reply(200, string(body)), nil
		})
		_, err := deliver(t.Context(), rt, "https://receiver.invalid", sampleID, []byte("original"))
		check(t, err)
		if calls != 6 {
			t.Fatal("attempt count", calls)
		}
	})
}
