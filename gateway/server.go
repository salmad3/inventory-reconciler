package main

import (
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"sync"
	"time"
)

const (
	path           = "/v1/reviews"
	maxBody        = 1 << 20
	maxWorkers     = 8
	perCertificate = 2
)

var messagePattern = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
var receiptPattern = regexp.MustCompile("^[0-9a-f]{64}$")

func validMessage(id string) bool {
	return messagePattern.MatchString(id) && id != "00000000-0000-0000-0000-000000000000"
}

type lockWaits struct {
	Concurrent int `json:"CONCURRENT"`
	Ordered    int `json:"ORDERED"`
	Final      int `json:"FINAL"`
}

func (l lockWaits) valid() bool {
	return l.Concurrent >= 0 && l.Ordered >= 0 && l.Final >= 0 && max(l.Concurrent, l.Ordered, l.Final) <= 8 && l.Concurrent+l.Ordered+l.Final <= 8
}

type decision struct {
	Locks   lockWaits `json:"lock_waits,omitzero"`
	Status  int       `json:"status"`
	Receipt string    `json:"receipt"`
	Cause   string    `json:"cause,omitempty"`
	Retries int       `json:"retries,omitempty"`
}

type acknowledgment struct {
	Message string `json:"message_id"`
	Receipt string `json:"receipt"`
}

type gateway struct {
	keys          *identities
	backend       worker
	slots         admission
	admissionWait time.Duration
	storageWait   time.Duration
	pool          workerPool
	storage       storageGate
}

func (g *gateway) process(w http.ResponseWriter, r *http.Request) (string, decision) {
	reject := func(code int) (string, decision) { return "", decision{Status: code} }
	if r.ProtoMajor != 2 || r.RequestURI != path || r.URL.RawQuery != "" {
		return reject(404)
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		return reject(405)
	}
	pin, ok := g.keys.authenticate(r.TLS, g.backend.state)
	if !ok {
		return reject(403)
	}
	if len(r.Header.Values("Content-Type")) != 1 || r.Header.Get("Content-Type") != "application/json" ||
		len(r.Header.Values("Content-Encoding")) != 0 {
		return reject(415)
	}
	id := r.Header.Get("Idempotency-Key")
	if !validMessage(id) || len(r.Header.Values("Idempotency-Key")) != 1 {
		return reject(400)
	}
	if r.ContentLength < 1 {
		return reject(411)
	}
	if r.ContentLength > maxBody {
		return reject(413)
	}
	admitted := time.Now()
	deadline := g.storageDeadline(admitted)
	if !g.slots.acquire(r.Context(), pin, g.admissionWait) {
		return reject(429)
	}
	defer g.slots.leave(pin)
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil || int64(len(data)) != r.ContentLength || len(r.Trailer) > 0 {
		return reject(400)
	}
	p, ok := g.storage.await(r.Context(), deadline, g.backend.probe)
	if !ok {
		cause := "storage_wait_timeout"
		if r.Context().Err() != nil {
			cause = "worker_cancelled"
		}
		return "", decision{Status: 503, Cause: cause}
	}
	if p.waited {
		if current, valid := g.keys.authenticate(r.TLS, g.backend.state); !valid || current != pin {
			g.storage.complete(p, decision{Status: 403})
			return reject(403)
		}
	}
	ctx, cancel := deliveryContext(r.Context(), admitted)
	defer cancel()
	started := time.Now()
	result := g.pool.submit(ctx, g.backend, pin, id, data)
	g.storage.complete(p, result)
	g.slots.observe(started, result)
	return id, result
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	id, res := g.process(w, r)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if res.Status == 429 || res.Status == 503 {
		w.Header().Set("Retry-After", "1")
	}
	if res.Receipt != "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(res.Status)
	if res.Receipt != "" {
		_ = json.NewEncoder(w).Encode(acknowledgment{id, res.Receipt})
	}
	logDelivery(slog.Default(), res, time.Since(started))
}

func logDelivery(logger *slog.Logger, res decision, elapsed time.Duration) {
	if l := res.Locks; l != (lockWaits{}) {
		logger.Info("review delivery", "status", res.Status, "elapsed_ms", elapsed.Milliseconds(), "concurrent_waits", l.Concurrent, "ordered_waits", l.Ordered, "final_waits", l.Final, "cause", deliveryCause(res), "retries", res.Retries)
		return
	}
	logger.Info("review delivery", "status", res.Status, "elapsed_ms", elapsed.Milliseconds(), "cause", deliveryCause(res), "retries", res.Retries)
}

// Only fixed categories cross the operator logging boundary. No worker
// message, partner identifier or database detail belongs in the log.
func deliveryCause(r decision) string {
	if r.Status != 503 {
		return "none"
	}
	switch r.Cause {
	case "serialization", "deadlock", "unique_violation", "lock_timeout", "delivery_lock_timeout", "statement_cancelled",
		"database_shutdown", "database_starting", "connection_limit", "database_error", "database_connection",
		"standby_guard", "primary_guard", "replica_mismatch", "store_check", "local_state", "storage_placement",
		"worker_start", "queue_timeout", "worker_timeout", "worker_cancelled", "worker_protocol", "storage_wait_timeout":
		return r.Cause
	}
	return "unclassified"
}

func h2() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP2(true)
	return p
}

func (g *gateway) server() *http.Server {
	return &http.Server{
		Handler: g, TLSConfig: g.keys.handshake(), Protocols: h2(),
		HTTP2:             &http.HTTP2Config{MaxConcurrentStreams: 8},
		ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 8 * time.Second,
		WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 8192, ErrorLog: log.New(io.Discard, "", 0),
	}
}

// Bound sockets before handshakes as well as processes after authentication.
type boundedListener struct {
	net.Listener
	active chan struct{}
}

type boundedConn struct {
	net.Conn
	release func()
}

func (c *boundedConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}

func (l *boundedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.active <- struct{}{}:
			return &boundedConn{c, sync.OnceFunc(func() { <-l.active })}, nil
		default:
			c.Close()
		}
	}
}
