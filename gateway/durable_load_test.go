package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"testing"
)

func TestDurableFaultSchedule(t *testing.T) {
	direct, queued := schedule("faults"), schedule("durable-faults")
	if len(queued) != 1 || queued[0].name != "durable-faults" {
		t.Fatal("missing durable schedule")
	}
	seconds := 0
	for _, p := range direct {
		if p.rate != queued[0].rate {
			t.Fatal("different arrival rates")
		}
		for i := range p.seconds {
			got, tick := faultStage(seconds)
			if got != p || tick != i*p.rate {
				t.Fatal("different fault schedule", seconds)
			}
			seconds++
		}
	}
	if seconds != queued[0].seconds {
		t.Fatal("different schedule length")
	}
}

const lossInterval = 50

// A restart can hide the original 201. The first reply we actually see
// for the selected ID can be a 200 from a retry.
func receiptStatus(code int) bool {
	return code == http.StatusOK || code == http.StatusCreated
}

func (s *loadSender) dropReceipt(id string, status int) bool {
	lost, selected := s.dropped[id]
	if !selected || lost || !receiptStatus(status) {
		return false
	}
	s.dropped[id] = true
	return true
}

// Run the production watcher in process so the test can discard a reply
// after the real gateway has committed. The watcher never sees the source.
func (s *loadSender) watchLoss(t *testing.T, origin string, count int) {
	tr := sender(t, s.dir)
	s.dropped = make(map[string]bool)
	for n := lossInterval; n <= count; n += lossInterval {
		s.dropped[uuid(n)] = false
	}
	rt := roundTrip(func(req *http.Request) (*http.Response, error) {
		resp, err := tr.RoundTrip(req)
		if err == nil && s.dropReceipt(req.Header.Get("Idempotency-Key"), resp.StatusCode) {
			resp.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return resp, err
	})
	pace, err := newPace(s.plan.Start, s.plan.Ceiling)
	check(t, err)
	d := consumer{box: s.box, transport: rt, target: origin + path, interval: pace.interval(), pace: pace}
	if os.Getenv("LOAD_TIMINGS") == "1" {
		d.timings = json.NewEncoder(&s.timings)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.run(ctx, true, io.Discard) }()
	s.stopWatch = func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("watcher exited: %v", err)
		}
	}
}

func faultStage(second int) (stage, int) {
	for _, p := range schedule("faults") {
		if second < p.seconds {
			return p, second * p.rate
		}
		second -= p.seconds
	}
	panic("fault stage outside schedule")
}

func TestDurableFaultStopJoinsWatcherOnce(t *testing.T) {
	stopped := 0
	s := loadSender{stopWatch: func() { stopped++ }}
	s.stop(t, false)
	s.stop(t, true)
	if stopped != 1 || s.stopWatch != nil {
		t.Fatal("watcher lifetime", stopped)
	}
}

func TestDurableFaultDropsFirstSuccessAfterRestart(t *testing.T) {
	for _, status := range []int{200, 201} {
		s := loadSender{dropped: map[string]bool{sampleID: false}}
		if s.dropReceipt(uuid(90), status) || s.dropReceipt(sampleID, 503) {
			t.Fatal("unexpected discard")
		}
		if !s.dropReceipt(sampleID, status) || s.dropReceipt(sampleID, 200) {
			t.Fatal("discard exactly the first successful reply", status)
		}
	}
}
