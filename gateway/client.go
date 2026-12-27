package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"time"
)

var errReply = errors.New("invalid gateway acknowledgment")

func transport(conf *tls.Config) *http.Transport {
	return &http.Transport{
		TLSClientConfig: conf, Protocols: h2(), DisableCompression: true,
		MaxConnsPerHost: 1, TLSHandshakeTimeout: 4 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second, MaxResponseHeaderBytes: 8192,
		// A drained queue must not retain a scarce listener socket for the
		// full server idle interval while other senders are retrying.
		IdleConnTimeout: 2 * time.Second,
		DialContext:     (&net.Dialer{Timeout: 4 * time.Second}).DialContext,
	}
}

func destination(base string) (string, error) {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.String() != base {
		return "", errors.New("expected an HTTPS origin without a path or credentials")
	}
	u.Path = path
	return u.String(), nil
}

type attempt struct {
	code            int
	ack             acknowledgment
	err             error
	retry           bool
	handshakeClosed bool
	wait            time.Duration
	receivedAt      int64
	elapsedUS       int64
}

// Decoding directly into a struct would silently accept duplicate fields,
// case-insensitive keys and extra assertions about the review.
func decodeAck(body []byte, id string) (acknowledgment, error) {
	var ack acknowledgment
	dec := json.NewDecoder(bytes.NewReader(body))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return ack, errReply
	}
	for range 2 {
		field, err := dec.Token()
		if err != nil {
			return acknowledgment{}, errReply
		}
		switch field {
		case "message_id":
			if dec.Decode(&ack.Message) != nil || ack.Message != id {
				return acknowledgment{}, errReply
			}
		case "receipt":
			if dec.Decode(&ack.Receipt) != nil || !receiptPattern.MatchString(ack.Receipt) {
				return acknowledgment{}, errReply
			}
		default:
			return acknowledgment{}, errReply
		}
	}
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('}') || dec.Decode(new(any)) != io.EOF ||
		ack.Message == "" || ack.Receipt == "" {
		return acknowledgment{}, errReply
	}
	return ack, nil
}

func post(ctx context.Context, rt http.RoundTripper, target, id string, data []byte) (result attempt) {
	began := time.Now()
	defer func() {
		if result.err == nil {
			finished := time.Now()
			result.receivedAt = finished.UnixMicro()
			result.elapsedUS = finished.Sub(began).Microseconds()
		}
		if group, ok := rt.(*routes); ok {
			group.observe(time.Now(), result)
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(data))
	if err != nil {
		return attempt{err: errReply}
	}
	// NewRequest makes bytes.Reader rewindable. Keep replay of a sent body
	// under the sender's explicit retry, pacing and route policy.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", id)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		var trust *tls.CertificateVerificationError
		var hostname x509.HostnameError
		if errors.As(err, &trust) || errors.As(err, &hostname) {
			return attempt{err: errIdentity}
		}
		return attempt{err: errors.New("delivery outcome unknown"), retry: true}
	}
	defer resp.Body.Close()
	defer func() { result.code = resp.StatusCode }()
	if resp.ProtoMajor != 2 || resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 || len(resp.TLS.VerifiedChains) == 0 {
		return attempt{err: errReply}
	}
	switch resp.StatusCode {
	case 200, 201:
		if resp.Header.Get("Content-Type") != "application/json" {
			return attempt{err: errReply}
		}
		payload, err := io.ReadAll(io.LimitReader(resp.Body, 513))
		if err != nil {
			return attempt{err: errors.New("reply interrupted"), retry: true}
		}
		if len(payload) > 512 {
			return attempt{err: errReply}
		}
		ack, err := decodeAck(payload, id)
		return attempt{ack: ack, err: err}
	case 429, 502, 503, 504:
		reply := attempt{retry: true, err: fmt.Errorf("receiver unavailable (HTTP %d)", resp.StatusCode)}
		// This gateway advertises a one-second minimum when overloaded.
		if resp.Header.Get("Retry-After") != "" {
			if resp.Header.Get("Retry-After") != "1" {
				reply.retry = false
			}
			reply.wait = time.Second
		}
		return reply
	default:
		return attempt{err: fmt.Errorf("delivery refused (HTTP %d)", resp.StatusCode)}
	}
}

// Keep a minimum delay even when the connection fails immediately. Without
// this floor all attempts can expire before a short restart completes.
const (
	maxAttempts   = 6
	submitBudget  = 40 * time.Second
	attemptBudget = 17 * time.Second
)

func retryDelay(n int, minimum time.Duration) time.Duration {
	window := 200 * time.Millisecond << n
	return max(minimum, window) + rand.N(window)
}

// The caller owns the immutable input and ID and retains both on uncertainty.
func deliver(ctx context.Context, rt http.RoundTripper, base, id string, data []byte) (acknowledgment, error) {
	target, err := destination(base)
	if err != nil {
		return acknowledgment{}, err
	}
	if !validMessage(id) || len(data) == 0 || len(data) > maxBody {
		return acknowledgment{}, errors.New("invalid message ID or size")
	}
	budget, stop := context.WithTimeout(ctx, submitBudget)
	defer stop()
	var admissionDelay time.Duration
	for n := 0; ; n++ {
		if budget.Err() != nil {
			return acknowledgment{}, errors.New("delivery canceled")
		}
		one, cancel := context.WithTimeout(budget, attemptBudget)
		result := post(one, rt, target, id, data)
		cancel()
		if result.err == nil || !result.retry {
			return result.ack, result.err
		}
		if n+1 == maxAttempts {
			return acknowledgment{}, fmt.Errorf("delivery unconfirmed after %d attempts, retain the original ID and bytes: %w", maxAttempts, result.err)
		}
		delay := retryDelay(n, result.wait)
		// Repeated 429s can synchronize callers around Retry-After. Spread
		// them over a full window without adding attempts or shortening the
		// existing transport backoff after a different failure.
		if result.code == http.StatusTooManyRequests && result.wait > 0 {
			admissionDelay = min(4*time.Second, max(result.wait, 2*admissionDelay))
			delay = max(delay, admissionDelay+rand.N(admissionDelay))
			// A disconnect can reset the admission streak halfway through a
			// lock stall. Spread the last retry over the final third of the
			// spare time, still reserving a full attempt when possible.
			if n+2 == maxAttempts {
				end, _ := budget.Deadline()
				if spare := time.Until(end) - attemptBudget; spare > delay {
					delay = max(delay, spare-rand.N(spare/3))
				}
			}
		} else {
			admissionDelay = 0
		}
		select {
		case <-budget.Done():
			return acknowledgment{}, errors.New("delivery budget exhausted")
		case <-time.After(delay):
		}
	}
}
