package main

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Hold an authenticated HTTP/2 stream open after its first byte.
func partialUpload(t *testing.T, ctx context.Context, tr *http.Transport, base string, data []byte) (*io.PipeWriter, <-chan attempt) {
	t.Helper()
	reader, writer := io.Pipe()
	t.Cleanup(func() { writer.Close() })
	stream := roundTrip(func(r *http.Request) (*http.Response, error) {
		r.Body.Close()
		r.GetBody = nil
		r.Body = reader
		return tr.RoundTrip(r)
	})
	done := make(chan attempt, 1)
	go func() {
		done <- post(ctx, stream, base+path, sampleID, data)
	}()
	_, err := writer.Write(data[:1])
	check(t, err)
	return writer, done
}

func (s *site) awaitSlots(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.g.slots.Lock()
		active := s.g.slots.counts[s.pin]
		s.g.slots.Unlock()
		if active == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("expected %d active submissions", n)
}

func TestPartialUploadsAndGracefulShutdown(t *testing.T) {
	s := setup(t)
	base, server := s.start(t)
	tr := sender(t, s.clientDir)
	ctx, stop := context.WithTimeout(t.Context(), 7*time.Second)
	defer stop()
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	_, aborted := partialUpload(t, first, tr, base, s.data)
	writer, remaining := partialUpload(t, ctx, tr, base, s.data)
	s.awaitSlots(t, 2)
	if status(t, tr, base, s.data, nil) != 429 {
		t.Fatal("third upload bypassed the certificate limit")
	}

	// A separate enrollment must still be able to commit the same message ID.
	dir := filepath.Join(t.TempDir(), "peer")
	pin := s.clients.issue(t, dir, false, s.servers)
	other := uuid(7)
	put(t, filepath.Join(s.state, "partners", pin+".json"), []byte(strings.Replace(enrollment, partnerID, other, 1)))
	put(t, filepath.Join(s.state, "registers", other, sampleID+".json"), read(t, "../fixtures/register.json"))
	saved := post(ctx, sender(t, dir), base+path, sampleID, s.data)
	check(t, saved.err)
	cancel()
	if r := <-aborted; r.err == nil || r.ack.Receipt != "" {
		t.Fatal("acknowledged partial submission")
	}
	s.awaitSlots(t, 1)

	shuttingDown := make(chan struct{})
	server.RegisterOnShutdown(func() { close(shuttingDown) })
	stopped := make(chan error, 1)
	go func() { stopped <- server.Shutdown(ctx) }()
	select {
	case <-shuttingDown:
	case <-ctx.Done():
		t.Fatal("shutdown did not start")
	}
	_, err := writer.Write(s.data[1:])
	check(t, err)
	check(t, writer.Close())
	result := <-remaining
	check(t, result.err)
	check(t, <-stopped)
	s.awaitSlots(t, 0)
	if saved.ack.Receipt == result.ack.Receipt {
		t.Fatal("different partners received the same receipt")
	}
	// Confirm the last acknowledgment survived a listener restart.
	base, _ = s.start(t)
	var statusCode int
	replay := roundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := tr.RoundTrip(r)
		if err == nil {
			statusCode = resp.StatusCode
		}
		return resp, err
	})
	retry := post(ctx, replay, base+path, sampleID, s.data)
	check(t, retry.err)
	if statusCode != 200 || result.ack != retry.ack {
		t.Fatal("drained receipt changed on replay")
	}
}
