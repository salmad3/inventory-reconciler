package main

import (
	"errors"
	"time"
)

// Each consumer has one outstanding POST. The configured rate is a hard
// ceiling, including retries. A zero starting rate preserves fixed pacing.
type senderPace struct {
	start, ceiling, rate int
	verified             int
	last                 time.Time
}

func newPace(start, ceiling int) (senderPace, error) {
	if ceiling < 1 || ceiling > 1000 || start < 0 || start > ceiling {
		return senderPace{}, errors.New("expected rate from 1 through 1000 and start-rate from zero through rate")
	}
	p := senderPace{start: start, ceiling: ceiling, rate: ceiling}
	if start != 0 {
		p.rate = start
	}
	return p, nil
}

func (p *senderPace) interval() time.Duration {
	// Round up so a non-divisor never permits an extra attempt.
	return 1 + (time.Second-1)/time.Duration(p.rate)
}

// Add one attempt per second after a full rate's worth of verified replies
// with queued work. Back off immediately on congestion or an uncertain reply.
// Retry-After and the durable per-review deadline remain separate floors.
func (p *senderPace) observe(now time.Time, result attempt, queued bool) {
	if p.start == 0 {
		return
	}
	if now.Sub(p.last) > 2*time.Second {
		p.rate = min(p.start, p.rate)
		p.verified = 0
	}
	p.last = now
	switch {
	case result.retry:
		p.rate = max(1, p.rate/2)
		p.verified = 0
	case result.err != nil || (result.code != 200 && result.code != 201) || result.ack.Receipt == "":
		p.verified = 0
	// The last reply of a scan cannot prove a backlog. Preserve earned
	// progress for the next scan, without counting this reply toward it.
	case queued && p.rate < p.ceiling:
		p.verified++
		if p.verified >= p.rate {
			p.rate++
			p.verified = 0
		}
	}
}
