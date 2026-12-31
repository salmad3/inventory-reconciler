package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestCommitPrefixBounds(t *testing.T) {
	rows := make([]*delivery, maxWorkers+1)
	for i := range rows {
		rows[i] = &delivery{ctx: t.Context(), body: []byte("a")}
	}
	if commitPrefix(rows) != maxWorkers {
		t.Fatal("unbounded worker group")
	}
	rows[1].body = make([]byte, maxBody-1)
	if commitPrefix(rows) != 2 || commitPrefix(rows[1:]) != 2 {
		t.Fatal("aggregate body limit")
	}
	rows[0].body = make([]byte, maxBody)
	if commitPrefix(rows) != 1 {
		t.Fatal("oversized group")
	}
}

func TestCommitQueueCancellationAndReplay(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	pool := &s.g.pool
	if !w.ready(t.Context()) || !pool.warm(t.Context(), w, 1) {
		t.Fatal("group negotiation failed")
	}
	permit := pool.writePermit()
	permit <- struct{}{}
	defer func() {
		select {
		case <-permit:
		default:
		}
	}()
	send := func(ctx context.Context, id string, body []byte) <-chan decision {
		result := make(chan decision, 1)
		go func() { result <- pool.submit(ctx, w, s.pin, id, body) }()
		return result
	}
	await := func(n int) {
		t.Helper()
		limit := time.Now().Add(3 * time.Second)
		for time.Now().Before(limit) {
			pool.mu.Lock()
			ok := len(pool.waiting) == n && len(pool.idle) == 0
			pool.mu.Unlock()
			if ok {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("waiting for %d queued", n)
	}
	first := send(t.Context(), sampleID, s.data)
	await(0)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	cancelled := send(ctx, uuid(19), s.data)
	await(1)
	replay := send(t.Context(), sampleID, s.data)
	await(2)
	conflict := send(t.Context(), sampleID, append(bytes.Clone(s.data), ' '))
	await(3)
	secondID := uuid(23)
	put(t, filepath.Join(s.state, "registers", partnerID, secondID+".json"), read(t, "../fixtures/register.json"))
	second := send(t.Context(), secondID, s.data)
	await(4)
	stop()
	select {
	case d := <-cancelled:
		if d.Status != 503 || d.Receipt != "" {
			t.Fatal("cancelled job committed")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation blocked")
	}
	await(3)
	<-permit
	a, b, c, d := <-first, <-replay, <-conflict, <-second
	if a.Status != 201 || b.Status != 200 || a.Receipt != b.Receipt || c.Status != 409 || c.Receipt != "" || d.Status != 201 || d.Receipt == a.Receipt {
		t.Fatal("crossed grouped responses")
	}
	if r := <-send(t.Context(), secondID, s.data); r.Status != 200 || r.Receipt != d.Receipt {
		t.Fatal("lost committed receipt")
	}
}

func TestCommitGroupCannotExposePartialReply(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	bad := filepath.Join(t.TempDir(), "broken")
	line, _ := json.Marshal(map[string]any{"status": 201, "sequence": 1, "receipt": string(bytes.Repeat([]byte("a"), 64))})
	check(t, os.WriteFile(bad, []byte("#!/bin/sh\nprintf '%s\\n' '"+string(line)+"' '{}'\n"), 0700))
	w.python = bad
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	rows := []*delivery{{ctx: ctx, pin: s.pin, id: sampleID, body: s.data}, {ctx: ctx, pin: s.pin, id: uuid(4), body: s.data}}
	result := s.g.pool.execute(ctx, w, rows)
	for _, d := range result {
		if d.Status != 503 || d.Receipt != "" {
			t.Fatal("exposed unverified group")
		}
	}
	if len(result) != 2 || len(s.g.pool.idle) != 0 {
		t.Fatal("broken session retained")
	}
}

func TestCommitWorkerRetiresBeforeCrossingGroupBoundary(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	pool := &s.g.pool
	if !pool.warm(t.Context(), w, 1) {
		t.Fatal("warm")
	}
	retired := pool.idle[0]
	retired.sequence = workerLifetime - 1
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := &delivery{ctx: ctx, pin: s.pin, id: sampleID, body: s.data}
	got := pool.execute(ctx, w, []*delivery{r, r})
	if len(got) != 2 || got[0].Status != 201 || got[1].Status != 200 || got[1].Receipt != got[0].Receipt || retired.cmd.ProcessState == nil {
		t.Fatal("group crossed the worker lifetime")
	}
}

func TestCommitQueueDeadlineIsDistinctFromWorkerExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := workerPool{busy: true}
		w := worker{groups: true}
		result := pool.submit(t.Context(), w, "unused", sampleID, nil)
		if result.Status != 503 || deliveryCause(result) != "queue_timeout" || len(pool.waiting) != 0 {
			t.Fatal("lost queued timeout", result)
		}
	})
}

func TestCommitQueueDoesNotSpendAnotherCallsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := func(d time.Duration) *delivery {
			ctx, stop := context.WithTimeout(t.Context(), d)
			t.Cleanup(stop)
			return &delivery{ctx: ctx}
		}
		young, old := job(9*time.Second), job(50*time.Millisecond)
		for _, jobs := range [][]*delivery{{old, young}, {young, old}} {
			if commitPrefix(jobs) != 1 {
				t.Fatal("a short budget can cancel unrelated work")
			}
		}
		if commitPrefix([]*delivery{young, job(8100 * time.Millisecond), job(8 * time.Second)}) != 3 {
			t.Fatal("split comparable deadlines")
		}
	})
}

func TestCommitWorkerStallSeparatesQueueTimeouts(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	pool := &s.g.pool
	if !pool.warm(t.Context(), w, 1) {
		t.Fatal("warm")
	}
	// Hold this worker at its write permit. Later callers spend their
	// entire shorter budgets in the queue and cannot consume an ID.
	permit := pool.writePermit()
	permit <- struct{}{}
	leader := make(chan decision, 1)
	active, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	go func() { leader <- pool.submit(active, w, s.pin, sampleID, s.data) }()
	for {
		pool.mu.Lock()
		busy := pool.busy && len(pool.idle) == 0 && len(pool.waiting) == 0
		pool.mu.Unlock()
		if busy {
			break
		}
		if active.Err() != nil {
			t.Fatal("worker never dispatched")
		}
		time.Sleep(time.Millisecond)
	}
	waiting := make(chan decision, maxWorkers-1)
	for range maxWorkers - 1 {
		go func() {
			ctx, stop := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer stop()
			waiting <- pool.submit(ctx, w, s.pin, sampleID, s.data)
		}()
	}
	for range maxWorkers - 1 {
		if r := <-waiting; r.Status != 503 || deliveryCause(r) != "queue_timeout" || r.Receipt != "" {
			t.Fatal("expected a queue timeout", r)
		}
	}
	if r := <-leader; r.Status != 503 || deliveryCause(r) != "worker_timeout" || r.Receipt != "" {
		t.Fatal("expected a worker timeout", r)
	}
	<-permit
	saved := pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	replayed := pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	if saved.Status != 201 || replayed.Status != 200 || saved.Receipt != replayed.Receipt {
		t.Fatal("failed to recover after worker stall")
	}
}

func TestCommitWaitSettings(t *testing.T) {
	for _, tc := range []struct {
		group         bool
		admit, gather time.Duration
		valid         bool
	}{
		{false, 250 * time.Millisecond, 0, true},
		{false, time.Second, 0, false},
		{false, 0, time.Millisecond, false},
		{true, 2 * time.Second, 25 * time.Millisecond, true},
		{true, 2*time.Second + 1, 0, false},
		{true, time.Second, 25*time.Millisecond + 1, false},
		{true, -1, 0, false},
		{true, 0, -1, false},
	} {
		if validWaits(tc.group, tc.admit, tc.gather) != tc.valid {
			t.Errorf("unexpected wait setting %+v", tc)
		}
	}
}

func TestCommitWindowDoesNotRestartOrHoldFullGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &workerPool{groupWait: 10 * time.Millisecond, busy: true}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		queue := func() {
			go pool.enqueue(worker{}, &delivery{ctx: ctx, body: []byte("a")})
			synctest.Wait()
		}
		queue()
		ready := make(chan time.Duration, 1)
		begin := func() {
			start := time.Now()
			go func() {
				pool.gather()
				ready <- time.Since(start)
			}()
			synctest.Wait()
		}
		begin()
		time.Sleep(8 * time.Millisecond)
		queue()
		if elapsed := <-ready; elapsed != pool.groupWait {
			t.Fatal("restarted wait", elapsed)
		}
		begin()
		time.Sleep(time.Millisecond)
		for range maxWorkers - 2 {
			queue()
		}
		if elapsed := <-ready; elapsed != time.Millisecond {
			t.Fatal("did not wake on full group", elapsed)
		}
		stop()
		synctest.Wait()
		if len(pool.waiting) != 0 {
			t.Fatal("canceled calls stayed queued")
		}
		begin()
		if elapsed := <-ready; elapsed != 0 {
			t.Fatal("empty group waited")
		}
	})
}

func TestCommitWindowSkipsTightDeadlinesAndSplitGroups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithTimeout(t.Context(), time.Millisecond)
		defer stop()
		r := &delivery{ctx: t.Context(), body: make([]byte, maxBody)}
		for _, jobs := range [][]*delivery{{{ctx: ctx}}, {r}, {r, r}} {
			pool := workerPool{groupWait: 10 * time.Millisecond, waiting: jobs}
			start := time.Now()
			pool.gather()
			if time.Since(start) != 0 {
				t.Fatal("delayed urgent or full group")
			}
		}
	})
}

func TestCommitPersistentJournalRequiresSupport(t *testing.T) {
	state := t.TempDir()
	check(t, os.Chmod(state, 0700))
	program := filepath.Join(state, "previous")
	script := `#!/bin/sh
echo '{"status":200,"protocol":2,"group_size":8}'
`
	check(t, os.WriteFile(program, []byte(script), 0700))
	w := worker{state: state, python: program, groups: true}
	if !w.ready(t.Context()) {
		t.Fatal("existing group worker should still be accepted by default")
	}
	w.persistJournal = true
	if w.ready(t.Context()) {
		t.Fatal("worker did not confirm the requested journal mode")
	}
	err := serve(t.Context(), []string{"-state", state, "-python", program, "-persist-journal"})
	if err == nil || err.Error() != "-persist-journal requires -commit-groups" {
		t.Fatal("expected group requirement before identity setup", err)
	}
}

func TestCommitPersistentJournal(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.persistJournal = true
	if w.ready(t.Context()) {
		t.Fatal("journal reuse requires grouped writes")
	}
	w.groups = true
	if !w.ready(t.Context()) || !s.g.pool.warm(t.Context(), w, 1) {
		t.Fatal("journal negotiation failed")
	}
	journal := filepath.Join(s.state, "index.db-journal")
	if _, err := os.Lstat(journal); !os.IsNotExist(err) {
		t.Fatal("preflight modified the journal")
	}
	first := s.g.pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	again := s.g.pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	if first.Status != 201 || first.Receipt == "" || again.Status != 200 || first.Receipt != again.Receipt {
		t.Fatal("missing or changed receipt")
	}
	info, err := os.Lstat(journal)
	check(t, err)
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() < 512 {
		t.Fatal("expected a private rollback journal")
	}
}

func TestCommitPersistentJournalRefusesWAL(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	check(t, exec.CommandContext(t.Context(), w.python, "-I", "-B", "-m", "inventory_core.receiver", "enable-wal", s.state).Run())
	w.groups = true
	w.persistJournal = true
	if w.ready(t.Context()) || s.g.pool.warm(t.Context(), w, 1) {
		t.Fatal("WAL receiver unexpectedly allowed journal reuse")
	}
	w.persistJournal = false
	if !w.ready(t.Context()) {
		t.Fatal("failed preflight damaged the WAL index")
	}
}

// A caller can pass admission before the preceding commit loses its connection.
// The second batch must return to the check without reaching the worker.
func TestQueuedGroupStopsAtStorageFailure(t *testing.T) {
	var gate storageGate
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	lease, ok := gate.enter(ctx, time.Now().Add(time.Second))
	if !ok {
		t.Fatal("no initial permit")
	}
	helper := filepath.Join(t.TempDir(), "worker")
	check(t, os.WriteFile(helper, []byte(`#!/bin/sh
printf '%s\n' '{"sequence":1,"status":503,"cause":"database_connection","deferred":true}' '{"sequence":2,"status":403}'
cat >/dev/null
`), 0700))
	// Separate these callers by the group byte limit, without a second queue.
	pool := new(workerPool)
	defer pool.close()
	first := &delivery{ctx: ctx, permit: lease, pin: "a", id: uuid(1), body: make([]byte, maxBody), done: make(chan decision, 1)}
	second := &delivery{ctx: ctx, permit: lease, pin: "b", id: uuid(2), body: []byte("b"), done: make(chan decision, 1)}
	pool.waiting = []*delivery{first, second}
	pool.drainGroups(worker{python: helper, state: filepath.Dir(helper), groups: true})
	if r := <-first.done; r.Cause != "database_connection" || r.deferred {
		t.Fatal("uncertain write deferred", r)
	}
	if r := <-second.done; !r.deferred || r.Receipt != "" {
		t.Fatal("queued request crossed closed gate", r)
	}
}

func TestCommitLimitContainsDisconnectedGroup(t *testing.T) {
	// A PostgreSQL group sends decisions without a SQLite writer permit.
	for _, cause := range []string{"database_connection", "connection_commit"} {
		t.Run(cause, func(t *testing.T) { checkDisconnectedGroup(t, cause) })
	}
}

func checkDisconnectedGroup(t *testing.T, cause string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	helper := filepath.Join(t.TempDir(), "worker")
	check(t, os.WriteFile(helper, []byte(`#!/bin/sh
for n in 1 2 3 4 5 6 7 8; do
    printf '{"sequence":%s,"status":503,"cause":"`+cause+`"}\n' "$n"
done
cat >/dev/null
`), 0700))
	for _, limit := range []int{1, 4, maxWorkers} {
		var gate storageGate
		lease, ok := gate.enter(ctx, time.Now().Add(time.Second))
		if !ok {
			t.Fatal("missing admission")
		}
		pool := &workerPool{groupLimit: limit}
		var items []*delivery
		for i := range maxWorkers {
			items = append(items, &delivery{ctx: ctx, permit: lease, pin: "a", id: uuid(i + 1), body: []byte("review"), done: make(chan decision, 1)})
		}
		pool.waiting = append(pool.waiting, items...)
		pool.drainGroups(worker{python: helper, state: filepath.Dir(helper), groups: true})
		pool.close()
		for i, r := range items {
			result := <-r.done
			if i < limit {
				if result.Cause != cause || result.Status != 503 || result.deferred {
					t.Fatal("lost uncertain write", limit, i, result)
				}
			} else if !result.deferred || result.Status != 0 {
				t.Fatal("sent a second group after disconnect", limit, i, result)
			}
		}
	}
}

func TestCommitLimitWakesAtCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := workerPool{groupLimit: 2, groupWait: 25 * time.Millisecond, busy: true}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go pool.enqueue(worker{}, &delivery{ctx: ctx})
		synctest.Wait()
		start := time.Now()
		done := make(chan time.Duration, 1)
		go func() { pool.gather(); done <- time.Since(start) }()
		synctest.Wait()
		time.Sleep(time.Millisecond)
		go pool.enqueue(worker{}, &delivery{ctx: ctx})
		if elapsed := <-done; elapsed != time.Millisecond {
			t.Fatal("full group waited", elapsed)
		}
		cancel()
		synctest.Wait()
	})
}

func TestCommitLimitRequiresGrouping(t *testing.T) {
	dir := t.TempDir()
	check(t, os.Chmod(dir, 0700))
	for _, args := range [][]string{{"-commit-limit", "4"}, {"-commit-groups", "-commit-limit", "0"}, {"-commit-groups", "-commit-limit", "9"}} {
		err := serve(t.Context(), append([]string{"-python", "/unused", "-state", dir}, args...))
		if err == nil || err.Error() != "-commit-limit requires -commit-groups and a value from 1 to 8" {
			t.Fatal(args, err)
		}
	}
}
