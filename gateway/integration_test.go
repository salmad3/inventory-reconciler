package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	partnerID  = "00000000-0000-0000-0000-000000000006"
	sampleID   = "db8b8ddd-f677-4de8-a694-dc1493e4fb8b"
	enrollment = `{"partner":"` + partnerID + `","ledger":"warehouse","site":"north","item":"filter-12","unit":"box"}`
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func put(t *testing.T, p string, body []byte) {
	t.Helper()
	check(t, os.MkdirAll(filepath.Dir(p), 0700))
	check(t, os.WriteFile(p, body, 0600))
}
func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	return data
}

type ca struct {
	key  ed25519.PrivateKey
	cert *x509.Certificate
}

func authority(t *testing.T) ca {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	c := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, c, c, pub, key)
	check(t, err)
	root, err := x509.ParseCertificate(der)
	check(t, err)
	return ca{key, root}
}

func encode(label string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: label, Bytes: der})
}

func (a ca) issue(t *testing.T, dir string, server bool, trust ca) string {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	usage := x509.ExtKeyUsageClientAuth
	if server {
		usage = x509.ExtKeyUsageServerAuth
	}
	leaf := &x509.Certificate{
		SerialNumber:          new(big.Int).SetBytes(pub[:16]),
		BasicConstraintsValid: true, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, a.cert, pub, a.key)
	check(t, err)
	privateKey, err := x509.MarshalPKCS8PrivateKey(key)
	check(t, err)
	put(t, filepath.Join(dir, "key.pem"), encode("PRIVATE KEY", privateKey))
	put(t, filepath.Join(dir, "cert.pem"), encode("CERTIFICATE", der))
	put(t, filepath.Join(dir, "ca.pem"), encode("CERTIFICATE", trust.cert.Raw))
	return fingerprint(der)
}

type site struct {
	source                                  string
	state, serverDir, clientDir, grant, pin string
	servers, clients                        ca
	g                                       *gateway
	data                                    []byte
}

func setup(t *testing.T) *site {
	t.Helper()
	return setupAt(t, t.TempDir())
}

func setupAt(t *testing.T, state string) *site {
	t.Helper()
	s := &site{
		state: state, serverDir: t.TempDir(), clientDir: t.TempDir(),
		servers: authority(t), clients: authority(t),
		data: read(t, "../fixtures/matched.json"),
	}
	for _, dir := range []string{s.state, s.serverDir, s.clientDir} {
		check(t, os.Chmod(dir, 0700))
	}
	s.servers.issue(t, s.serverDir, true, s.clients)
	s.pin = s.clients.issue(t, s.clientDir, false, s.servers)
	s.grant = filepath.Join(s.state, "partners", s.pin+".json")
	put(t, s.grant, []byte(enrollment))
	put(t, filepath.Join(s.state, "registers", partnerID, sampleID+".json"), read(t, "../fixtures/register.json"))
	put(t, filepath.Join(s.state, "claims.key"), []byte(strings.Repeat("67", 32)))

	// Install only the local source in a disposable isolated interpreter.
	// No pip, dependency downloads, PYTHONPATH, external credentials or user site.
	venv := filepath.Join(t.TempDir(), "venv")
	py := os.Getenv("TEST_PYTHON")
	if py == "" {
		py = "python3.12"
	}
	check(t, exec.Command(py, "-I", "-B", "-m", "venv", "--without-pip", venv).Run())
	python := filepath.Join(venv, "bin", "python")
	dest, err := exec.Command(python, "-I", "-B", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))").Output()
	check(t, err)
	module, err := filepath.Abs("../inventory_core")
	check(t, err)
	check(t, os.Symlink(module, filepath.Join(strings.TrimSpace(string(dest)), "inventory_core")))
	s.g = &gateway{keys: new(identities), backend: worker{python: python, state: s.state}}
	check(t, s.g.keys.reload(s.serverDir))
	check(t, exec.Command(python, "-I", "-B", "-m", "inventory_core.receiver", "init", s.state).Run())
	t.Cleanup(s.g.pool.close)
	if !s.g.backend.ready(t.Context()) {
		t.Fatal("worker preflight")
	}
	return s
}

func (s *site) start(t *testing.T) (string, *http.Server) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	server := s.g.server()
	done := make(chan error, 1)
	go func() { done <- server.ServeTLS(&boundedListener{ln, make(chan struct{}, 4)}, "", "") }()
	t.Cleanup(func() {
		server.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})
	return "https://" + ln.Addr().String(), server
}

func sender(t *testing.T, dir string) *http.Transport {
	c, err := loadIdentity(dir, false)
	check(t, err)
	tr := transport(c)
	t.Cleanup(tr.CloseIdleConnections)
	return tr
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLostReplyRestartAndReplay(t *testing.T) {
	s := setup(t)
	base, srv := s.start(t)
	tr := sender(t, s.clientDir)
	var statuses []int
	interrupted := roundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := tr.RoundTrip(r)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, resp.StatusCode)
		if len(statuses) == 1 {
			resp.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return resp, nil
	})
	a, err := deliver(t.Context(), interrupted, base, sampleID, s.data)
	check(t, err)
	if len(statuses) != 2 || statuses[0] != 201 || statuses[1] != 200 {
		t.Fatal(statuses)
	}
	check(t, srv.Close())
	base, _ = s.start(t)
	b, err := deliver(t.Context(), tr, base, sampleID, s.data)
	check(t, err)
	if a != b {
		t.Fatal("receipt changed across restart")
	}
	conflict := post(t.Context(), tr, base+path, sampleID, append(s.data, ' '))
	if conflict.err == nil || conflict.retry || !strings.Contains(conflict.err.Error(), "409") {
		t.Fatal("ID reuse accepted")
	}
	inspect, err := exec.Command(s.g.backend.python, "-I", "-B", "-m", "inventory_core.receiver", "inspect", s.state, "--receipt", a.Receipt).Output()
	check(t, err)
	var result struct {
		Outcome string `json:"initial_result"`
	}
	check(t, json.Unmarshal(inspect, &result))
	if result.Outcome != "consistent" {
		t.Fatal("operator audit missing")
	}
}

func status(t *testing.T, tr *http.Transport, base string, data []byte, edit func(*http.Request)) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, bytes.NewReader(data))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", sampleID)
	if edit != nil {
		edit(req)
	}
	resp, err := tr.RoundTrip(req)
	check(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	check(t, err)
	if resp.ProtoMajor != 2 || resp.TLS.Version != tls.VersionTLS13 ||
		resp.Header.Get("Cache-Control") != "no-store" || (resp.StatusCode >= 400 && len(body) > 0) {
		t.Fatal("unexpected protocol or disclosure")
	}
	return resp.StatusCode
}

func TestTrustAndRotation(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	tr := sender(t, s.clientDir)
	if status(t, tr, base, s.data, nil) != 201 {
		t.Fatal("initial write")
	}
	check(t, os.Remove(s.grant))
	if status(t, tr, base, s.data, nil) != 403 {
		t.Fatal("revoked grant on open connection")
	}
	unknown := filepath.Join(t.TempDir(), "unknown")
	pin := s.clients.issue(t, unknown, false, s.servers)
	replacement := sender(t, unknown)
	if status(t, replacement, base, s.data, nil) != 403 {
		t.Fatal("unknown client")
	}
	put(t, filepath.Join(s.state, "partners", pin+".json"), []byte(enrollment))
	if status(t, replacement, base, s.data, nil) != 200 {
		t.Fatal("rotation broke replay")
	}
	check(t, os.Chmod(filepath.Join(s.serverDir, "key.pem"), 0644))
	if s.g.keys.reload(s.serverDir) == nil {
		t.Fatal("accepted insecure key")
	}
	if status(t, replacement, base, s.data, nil) != 200 {
		t.Fatal("failed rotation replaced active policy")
	}
	check(t, os.Chmod(filepath.Join(s.serverDir, "key.pem"), 0600))
	put(t, filepath.Join(s.serverDir, "ca.pem"), encode("CERTIFICATE", authority(t).cert.Raw))
	check(t, s.g.keys.reload(s.serverDir))
	if status(t, replacement, base, s.data, nil) != 403 {
		t.Fatal("old CA retained on open connection")
	}
}

func TestHandshakeFailures(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	rogue := filepath.Join(t.TempDir(), "rogue")
	authority(t).issue(t, rogue, false, s.servers)
	for _, kind := range []string{"none", "unknown-root", "server-name", "old-tls"} {
		t.Run(kind, func(t *testing.T) {
			dir := s.clientDir
			if kind == "unknown-root" {
				dir = rogue
			}
			tr := sender(t, dir)
			switch kind {
			case "none":
				tr.TLSClientConfig.Certificates = nil
			case "server-name":
				tr.TLSClientConfig.ServerName = "invalid.test"
			case "old-tls":
				tr.TLSClientConfig.MinVersion = tls.VersionTLS12
				tr.TLSClientConfig.MaxVersion = tls.VersionTLS12
			}
			req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, bytes.NewReader(s.data))
			check(t, err)
			if resp, err := tr.RoundTrip(req); err == nil {
				resp.Body.Close()
				t.Fatal("handshake should fail")
			}
		})
	}
}

func TestAdmissionAndFraming(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	tr := sender(t, s.clientDir)
	for _, tc := range []struct {
		name string
		want int
		edit func(*http.Request)
	}{
		{"query", 404, func(r *http.Request) { r.URL.RawQuery = "id=other" }},
		{"method", 405, func(r *http.Request) { r.Method = "PUT" }},
		{"duplicate", 400, func(r *http.Request) { r.Header.Add("Idempotency-Key", sampleID) }},
		{"missing", 400, func(r *http.Request) { r.Header.Del("Idempotency-Key") }},
		{"encoding", 415, func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip") }},
		{"type", 415, func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") }},
		{"stream", 411, func(r *http.Request) { r.ContentLength = -1 }},
		{"large", 413, func(r *http.Request) {
			r.Body = io.NopCloser(bytes.NewReader(make([]byte, maxBody+1)))
			r.ContentLength = maxBody + 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status(t, tr, base, s.data, tc.edit); got != tc.want {
				t.Fatalf("got %d want %d", got, tc.want)
			}
		})
	}
	if status(t, tr, base, []byte("{"), nil) != 422 {
		t.Fatal("invalid JSON")
	}
	for range perCertificate {
		if !s.g.slots.enter(s.pin) {
			t.Fatal("early refusal")
		}
	}
	if status(t, tr, base, s.data, nil) != 429 {
		t.Fatal("limit ignored")
	}
	for range perCertificate {
		s.g.slots.leave(s.pin)
	}
	if status(t, tr, base, s.data, nil) != 201 {
		t.Fatal("rejected request consumed id")
	}
	check(t, os.Remove(filepath.Join(s.state, "index.db")))
	if status(t, tr, base, s.data, nil) != 503 {
		t.Fatal("missing index")
	}
	if _, err := os.Stat(filepath.Join(s.state, "index.db")); !os.IsNotExist(err) {
		t.Fatal("index silently recreated")
	}
}

func TestRefusePublicListenAndRedirects(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:8443", "[::]:8443", "192.0.2.1:8443"} {
		if err := serve(context.Background(), []string{"-listen", addr}); err == nil || !strings.Contains(err.Error(), "listener") {
			t.Fatal("unsafe listener accepted")
		}
	}
	for _, base := range []string{"http://127.0.0.1", "https://example.test/claims", "https://user@example.test", "https://example.test?u=1"} {
		if _, err := destination(base); err == nil {
			t.Fatal("invalid destination accepted")
		}
	}
}

func TestReadinessProbeNeedsARealReceiptAndCurrentGrant(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	tr := sender(t, s.clientDir)
	s.g.storage.complete(permit{}, decision{Status: 503, Cause: "database_connection"})
	// A valid preflight and an invalid review cannot restore admission.
	if bad := post(t.Context(), tr, base+path, sampleID, []byte("{}")); bad.code != 422 {
		t.Fatal("expected invalid review after successful check", bad.code)
	}
	s.g.storage.mu.Lock()
	stillClosed := s.g.storage.changed != nil && !s.g.storage.probing
	s.g.storage.mu.Unlock()
	if !stillClosed {
		t.Fatal("preflight alone released storage gate")
	}
	check(t, os.Remove(s.grant))
	if revoked := post(t.Context(), tr, base+path, sampleID, s.data); revoked.code != 403 {
		t.Fatal("revocation ignored", revoked.code)
	}
	put(t, s.grant, []byte(enrollment))
	saved := post(t.Context(), tr, base+path, sampleID, s.data)
	if saved.code != 201 || saved.err != nil {
		t.Fatal("failed check consumed a delivery", saved.code)
	}
	s.g.storage.mu.Lock()
	defer s.g.storage.mu.Unlock()
	if s.g.storage.changed != nil || s.g.storage.probing {
		t.Fatal("receipt did not restore admission")
	}
}

func TestIdleSendersReleaseListenerCapacity(t *testing.T) {
	s := setup(t)
	base, _ := s.start(t)
	// The test listener has four sockets. A consumer can remain alive
	// after its own queue drains while another has work ready.
	var receipt string
	for range 4 {
		a := post(t.Context(), sender(t, s.clientDir), base+path, sampleID, s.data)
		if a.err != nil || a.ack.Receipt == "" {
			t.Fatal("setup delivery failed", a.err)
		}
		receipt = a.ack.Receipt
	}
	next := sender(t, s.clientDir)
	deadline := time.Now().Add(4 * time.Second)
	for {
		a := post(t.Context(), next, base+path, sampleID, s.data)
		if a.err == nil {
			if a.code != 200 || a.ack.Receipt != receipt {
				t.Fatal("lost original receipt")
			}
			return
		}
		if !a.retry || time.Now().After(deadline) {
			t.Fatal("idle clients retained every socket", a.err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
