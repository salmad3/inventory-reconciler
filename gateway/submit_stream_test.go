package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
)

func TestSubmitStreamStopsAtFirstUnconfirmedReview(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var input, output bytes.Buffer
		for i := 1; i <= 3; i++ {
			check(t, json.NewEncoder(&input).Encode(evidence{uuid(i), []byte("private payload")}))
		}
		calls := 0
		rt := roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			id := req.Header.Get("Idempotency-Key")
			raw, err := io.ReadAll(req.Body)
			check(t, err)
			if string(raw) != "private payload" {
				t.Fatal("changed bytes")
			}
			switch calls {
			case 1, 2:
				if id != uuid(1) || output.Len() != 0 {
					t.Fatal("overtook an uncertain reply")
				}
				if calls == 1 {
					return nil, io.ErrUnexpectedEOF
				}
				ack, err := json.Marshal(acknowledgment{id, fingerprint(raw)})
				check(t, err)
				return reply(200, string(ack)), nil
			case 3:
				if id != uuid(2) || !strings.HasSuffix(output.String(), "\n") {
					t.Fatal("next submission before receipt")
				}
				return reply(409, ""), nil
			default:
				t.Fatal("continued past conflict")
				return nil, io.ErrUnexpectedEOF
			}
		})
		err := submitStream(t.Context(), io.NopCloser(&input), &output, rt, "https://receiver.invalid")
		if err == nil || calls != 3 {
			t.Fatal(calls, err)
		}
		var ack acknowledgment
		check(t, json.Unmarshal(output.Bytes(), &ack))
		if ack.Message != uuid(1) || ack.Receipt != fingerprint([]byte("private payload")) || strings.Contains(output.String(), "payload") {
			t.Fatal("wrong receipt")
		}
	})
}

func TestSubmitStreamBoundaries(t *testing.T) {
	line, err := json.Marshal(evidence{uuid(1), []byte("test")})
	check(t, err)
	noSend := roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected request")
		return nil, io.ErrUnexpectedEOF
	})
	for _, data := range []string{string(line), "{}\n", strings.Repeat("x", 2*maxBody) + "\n"} {
		if err := submitStream(t.Context(), io.NopCloser(strings.NewReader(data)), io.Discard, noSend, "https://receiver.invalid"); err == nil {
			t.Fatal("accepted invalid line")
		}
	}
	for _, flag := range []string{"-batch", "-id"} {
		err := submit(t.Context(), []string{"-stream", flag, "unused"})
		if err == nil || !strings.Contains(err.Error(), "cannot combine") {
			t.Fatal(flag, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	r, w := io.Pipe()
	defer w.Close()
	done := make(chan error, 1)
	go func() { done <- submitStream(ctx, r, io.Discard, noSend, "https://receiver.invalid") }()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSubmitStreamWithReceiver(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	tr := sender(t, s.clientDir)
	defer tr.CloseIdleConnections()
	var input, output bytes.Buffer
	for range 2 {
		check(t, json.NewEncoder(&input).Encode(evidence{sampleID, s.data}))
	}
	check(t, submitStream(t.Context(), io.NopCloser(&input), &output, tr, base))
	dec := json.NewDecoder(&output)
	var a, b acknowledgment
	check(t, dec.Decode(&a))
	check(t, dec.Decode(&b))
	if a != b || a.Message != sampleID || a.Receipt == "" || dec.Decode(&b) != io.EOF {
		t.Fatal("receipts disagree")
	}
}

func TestSubmitStreamStopsOnBrokenOutput(t *testing.T) {
	var input bytes.Buffer
	for i := 1; i <= 2; i++ {
		check(t, json.NewEncoder(&input).Encode(evidence{uuid(i), []byte("test")}))
	}
	calls := 0
	rt := roundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		raw, err := json.Marshal(acknowledgment{req.Header.Get("Idempotency-Key"), fingerprint([]byte("ack"))})
		check(t, err)
		return reply(201, string(raw)), nil
	})
	r, w := io.Pipe()
	check(t, r.Close())
	defer w.Close()
	err := submitStream(t.Context(), io.NopCloser(&input), w, rt, "https://receiver.invalid")
	if !errors.Is(err, io.ErrClosedPipe) || calls != 1 {
		t.Fatal(err, calls)
	}
}
