package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestCapacityConcurrentReopenAndReplay(t *testing.T) {
	for _, grouped := range []bool{true, false} {
		b, err := createBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte("box")), grouped, groupSize)
		check(t, err)
		type result struct {
			e   entry
			err error
		}
		results := make(chan result, 32)
		var wg sync.WaitGroup
		for i := range cap(results) {
			wg.Go(func() {
				q, err := openBox(b.root)
				if err != nil {
					results <- result{err: err}
					return
				}
				e, err := q.enqueue(uuid(i+1), []byte("review"))
				results <- result{e, err}
			})
		}
		wg.Wait()
		close(results)
		var accepted []entry
		for r := range results {
			if r.err == errFull {
				continue
			}
			check(t, r.err)
			accepted = append(accepted, r.e)
		}
		if len(accepted) != groupSize {
			t.Fatal("incorrect admissions", len(accepted))
		}
		q, err := openBox(b.root)
		check(t, err)
		e := accepted[0]
		check(t, q.finish(e, attempt{code: 422, err: errReply}))
		if _, err = q.enqueue(uuid(99), []byte("new")); err != errFull {
			t.Fatal("held entry freed a slot", err)
		}
		if _, err = q.enqueue(e.ID, []byte("different")); err != errReuse {
			t.Fatal("capacity masked reuse")
		}
		held, err := q.enqueue(e.ID, e.Body)
		check(t, err)
		if held.State != "held" {
			t.Fatal("replay released a hold")
		}
		released, err := q.get(e.ID, true)
		check(t, err)
		check(t, q.finish(released, attempt{code: 200, ack: acknowledgment{e.ID, e.Digest}}))
		_, err = q.enqueue(uuid(99), []byte("new"))
		check(t, err)
		prior, err := q.enqueue(e.ID, e.Body)
		check(t, err)
		if prior.Receipt != e.Digest || prior.State != "confirmed" {
			t.Fatal("lost confirmed retry")
		}
		if _, err = q.enqueue(uuid(100), []byte("extra")); err != errFull {
			t.Fatal("capacity counted twice")
		}
	}
}

func TestCapacityGroupRollbackAndUnacknowledgedStream(t *testing.T) {
	b, err := createBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte("box")), true, groupSize)
	check(t, err)
	var rows []evidence
	for i := range groupSize + 1 {
		rows = append(rows, evidence{uuid(i + 1), []byte("ok")})
	}
	_, err = b.enqueueGroup(rows[:groupSize-1])
	check(t, err)
	if result, err := b.enqueueGroup(rows[groupSize-2:]); err != errFull || result != nil {
		t.Fatal(result, err)
	}
	if _, err = b.get(rows[groupSize-1].ID, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("partial commit")
	}
	_, err = b.enqueueGroup(rows[:groupSize])
	check(t, err)
	_, err = b.enqueueGroup(rows[:groupSize])
	check(t, err)
	var output bytes.Buffer
	if err = b.ingest(t.Context(), io.NopCloser(bytes.NewBufferString(`{"message_id":"`+uuid(50)+`","body":"b2s="}`+"\n")), &output, defaultGroupWait, 0); err != errFull || output.Len() != 0 {
		t.Fatal("acknowledged full queue", err)
	}
}

func TestCapacityRouteCompatibility(t *testing.T) {
	base := "https://receiver.invalid"
	pin := fingerprint([]byte("old"))
	binding := routeFor(base, pin)
	for _, n := range []int{-1, 0, groupSize - 1, maxPending + 1} {
		if _, err := createBox(filepath.Join(t.TempDir(), "queue"), binding, true, n); err == nil {
			t.Fatal("invalid cap")
		}
	}
	for _, grouped := range []bool{true, false} {
		q, err := createBox(filepath.Join(t.TempDir(), "box"), binding, grouped, defaultPending+1)
		check(t, err)
		check(t, rotateSender(q.root, base, pin, binding))
		q, err = openBox(q.root)
		check(t, err)
		if q.limit != defaultPending+1 {
			t.Fatal("rotation changed limit")
		}
		for i := range q.limit {
			_, err = q.enqueue(uuid(i+1), []byte("old"))
			check(t, err)
		}
		old := []byte(binding + binding)
		if grouped {
			old = append(old, 'G')
		}
		check(t, publish(q.root, "route", append(old, fingerprint(old)...)))
		q, err = openBox(q.root)
		check(t, err)
		if q.limit != defaultPending || q.grouped != grouped {
			t.Fatal("legacy default")
		}
		_, err = q.enqueue(uuid(1), []byte("old"))
		check(t, err)
		if _, err = q.enqueue(uuid(100), []byte("new")); err != errFull {
			t.Fatal("legacy cap bypass")
		}
		check(t, writeRoute(q.root, binding, binding, grouped, false, 0))
		if _, err = openBox(q.root); err == nil {
			t.Fatal("bad stored limit")
		}
	}
}

func TestCapacityDeadlineAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		began := time.Now()
		calls := 0
		count, err := newCapacityWait(time.Second).run(t.Context(), func() error { calls++; return errFull })
		if err != errFull || calls != count || count < 3 || time.Since(began) != time.Second {
			t.Fatal("capacity budget", count, err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		count, err = newCapacityWait(time.Minute).run(ctx, func() error { cancel(); return errFull })
		if err != context.Canceled || count != 1 {
			t.Fatal("cancellation ignored", err)
		}
		count, err = newCapacityWait(time.Minute).run(t.Context(), func() error { return errBox })
		if err != errBox || count != 0 {
			t.Fatal("retried uncertain write")
		}
		calls = 0
		count, err = newCapacityWait(time.Second).run(t.Context(), func() error {
			calls++
			if calls == 1 {
				return errFull
			}
			time.Sleep(2 * time.Second)
			return nil
		})
		if err != nil || count != 1 || calls != 2 {
			t.Fatal("lost late success", err)
		}
	})
}

// Exercise the actual CLI's exit status and output boundary. A pipe may
// contain a durable prefix even though the whole command exits temporary.
func TestCapacityStreamExitAndRecovery(t *testing.T) {
	const child = "TEST_LIMITED_QUEUE"
	if path := os.Getenv(child); path != "" {
		q, err := openBox(path)
		check(t, err)
		if q.binding != fingerprint([]byte("capacity-test")) || q.limit != groupSize {
			t.Fatal("wrong test queue")
		}
		os.Args = []string{"gateway", "outbox", "ingest", "-dir", path}
		main()
		t.Fatal("expected a temporary exit")
	}
	q, err := createBox(filepath.Join(t.TempDir(), "queue"), fingerprint([]byte("capacity-test")), true, groupSize)
	check(t, err)
	var stream bytes.Buffer
	for i := range groupSize + 1 {
		check(t, json.NewEncoder(&stream).Encode(evidence{uuid(i + 1), []byte("private")}))
	}
	exe, err := os.Executable()
	check(t, err)
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestCapacityStreamExitAndRecovery$")
	cmd.Env = []string{child + "=" + q.root, "GOMAXPROCS=1"}
	cmd.Stdin = &stream
	output, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 75 || !bytes.Contains(exit.Stderr, []byte("outbox full")) {
		t.Fatal("wrong producer exit", err)
	}
	if !capacityTimeout(errors.Join(errors.New("source producer"), err)) {
		t.Fatal("the drain audit missed a producer capacity exit")
	}
	var entries []entry
	check(t, json.Unmarshal(output, &entries))
	if len(entries) != groupSize {
		t.Fatal("wrong confirmed prefix")
	}
	for i, e := range entries {
		if len(e.Body) != 0 || e.ID != uuid(i+1) || e.Digest != fingerprint([]byte("private")) {
			t.Fatal("invalid producer acknowledgment")
		}
	}
	id := uuid(groupSize + 1)
	if _, err = q.get(id, false); !os.IsNotExist(err) {
		t.Fatal("rejected row persisted")
	}
	before, err := q.get(uuid(1), false)
	check(t, err)
	attempts, err := newCapacityWait(time.Second).run(t.Context(), func() error {
		_, err := q.enqueue(id, []byte("private"))
		if err == errFull {
			// No lock may remain held when the consumer persists a receipt.
			check(t, q.finish(before, attempt{code: 201, ack: acknowledgment{before.ID, before.Digest}}))
		}
		return err
	})
	check(t, err)
	if attempts != 1 {
		t.Fatal("failed to resume after one capacity refusal")
	}
	ids, err := q.pendingIDs()
	check(t, err)
	if len(ids) != groupSize {
		t.Fatal("wrong occupancy after replay")
	}
}
