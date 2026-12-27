package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

// A sender owns one route set and makes one attempt at a time. Only the TCP
// destination changes. The HTTP authority, TLS name and outbox binding stay
// on the enrolled origin. Never let the transport replay an application POST.
type routes struct {
	pool         []*http.Transport
	active       int
	preferAfter  time.Time
	failedRoutes int
}

func deliveryRoutes(cfg *tls.Config, raw string) (*routes, error) {
	set := new(routes)
	if raw == "" {
		set.pool = []*http.Transport{transport(cfg)}
		return set, nil
	}
	addresses := strings.Split(raw, ",")
	bad := errors.New("routes must be distinct private IP:port pairs (maximum four)")
	if len(addresses) > 4 {
		return nil, bad
	}
	seen := map[netip.AddrPort]bool{}
	for _, addr := range addresses {
		target, err := netip.ParseAddrPort(addr)
		if err != nil || target.Port() == 0 || target.Addr().Zone() != "" || target.Addr().Is4In6() || (!target.Addr().IsLoopback() && !target.Addr().IsPrivate()) || seen[target] {
			return nil, bad
		}
		seen[target] = true
		tr := transport(cfg)
		dialer := net.Dialer{Timeout: 2 * time.Second}
		tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, target.String())
		}
		set.pool = append(set.pool, tr)
	}
	return set, nil
}

func (r *routes) RoundTrip(req *http.Request) (*http.Response, error) {
	return r.pool[r.active].RoundTrip(req)
}

// Without a return path an outage can leave all senders on one gateway
// indefinitely. Revisit the preferred address only after a valid reply on
// another route. No synthetic requests or additional attempts are issued.
func (r *routes) observe(now time.Time, a attempt) {
	if len(r.pool) < 2 {
		return
	}
	if a.retry && a.code != 429 {
		// Each such failure advances exactly one route. Saturation means
		// the entire set failed since the last verified response.
		r.failedRoutes = min(r.failedRoutes+1, len(r.pool))
		if r.active == 0 {
			delay := 6
			if !r.preferAfter.IsZero() {
				delay = 7
			}
			r.preferAfter = now.Add(retryDelay(delay, 0))
		}
		r.active = (r.active + 1) % len(r.pool)
		return
	}
	if a.err != nil {
		return
	}
	sharedOutage := r.failedRoutes == len(r.pool)
	r.failedRoutes = 0
	if r.active == 0 {
		r.preferAfter = time.Time{}
	} else if !r.preferAfter.IsZero() && !now.Before(r.preferAfter) {
		r.active = 0
	} else if sharedOutage {
		// A recovered fallback can attract every queue while the other
		// gateway sits idle. Return gradually to the assigned routes on
		// normal traffic. A failed return still gets the long cooldown.
		stagger := now.Add(retryDelay(1, 0))
		if stagger.Before(r.preferAfter) {
			r.preferAfter = stagger
		}
	}
}

func (r *routes) CloseIdleConnections() {
	for _, tr := range r.pool {
		tr.CloseIdleConnections()
	}
}
