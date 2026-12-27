package main

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
)

var errIdentity = errors.New("invalid private identity or trust bundle")

// The directory and its ancestors are controlled by the service operator.
// Refuse a shared key, a hard link or a final symlink even in that directory.
func private(path string, directory bool) bool {
	info, err := os.Lstat(path)
	return err == nil && privateInfo(info, directory)
}

func privateInfo(info os.FileInfo, directory bool) bool {
	if info.Mode().Perm()&0077 != 0 {
		return false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(st.Uid) != os.Geteuid() {
		return false
	}
	if directory {
		return info.IsDir()
	}
	return info.Mode().IsRegular() && st.Nlink == 1
}

func readPrivate(path string, limit int64) ([]byte, error) {
	if !private(path, false) {
		return nil, errIdentity
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errIdentity
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(data) == 0 || int64(len(data)) > limit {
		return nil, errIdentity
	}
	return data, nil
}

func fingerprint(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func loadIdentity(dir string, server bool) (*tls.Config, error) {
	if !private(dir, true) {
		return nil, errIdentity
	}
	load := func(name string) ([]byte, error) { return readPrivate(filepath.Join(dir, name), 1<<20) }
	cert, err := load("cert.pem")
	if err != nil {
		return nil, err
	}
	key, err := load("key.pem")
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, errIdentity
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.IsCA || time.Now().Before(leaf.NotBefore) || !time.Now().Before(leaf.NotAfter) {
		return nil, errIdentity
	}
	usage := x509.ExtKeyUsageClientAuth
	if server {
		usage = x509.ExtKeyUsageServerAuth
	}
	if len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != usage {
		return nil, errIdentity
	}
	bundle, err := load("ca.pem")
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	count := 0
	for len(bundle) > 0 {
		var block *pem.Block
		block, bundle = pem.Decode(bundle)
		if block == nil || block.Type != "CERTIFICATE" {
			return nil, errIdentity
		}
		ca, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !ca.IsCA || !ca.BasicConstraintsValid {
			return nil, errIdentity
		}
		roots.AddCert(ca)
		count++
	}
	if count == 0 {
		return nil, errIdentity
	}
	conf := &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"},
		Certificates: []tls.Certificate{pair}, SessionTicketsDisabled: true,
	}
	if server {
		conf.ClientCAs = roots
		conf.ClientAuth = tls.RequireAndVerifyClientCert
	} else {
		conf.RootCAs = roots
	}
	return conf, nil
}

type identities struct{ current atomic.Pointer[tls.Config] }

func (s *identities) reload(dir string) error {
	c, err := loadIdentity(dir, true)
	if err == nil {
		s.current.Store(c)
	}
	return err
}

func (s *identities) handshake() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"},
		ClientAuth: tls.RequireAndVerifyClientCert, SessionTicketsDisabled: true,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return s.current.Load(), nil
		},
	}
}

// Recheck the current trust bundle, expiry and enrollment on every HTTP/2
// stream. A connection may outlive a certificate rotation or revocation.
func (s *identities) authenticate(state *tls.ConnectionState, dir string) (string, bool) {
	if state == nil || state.Version != tls.VersionTLS13 || state.NegotiatedProtocol != "h2" ||
		len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 {
		return "", false
	}
	leaf := state.PeerCertificates[0]
	pin := fingerprint(leaf.Raw)
	if leaf.IsCA || !private(filepath.Join(dir, "partners", pin+".json"), false) {
		return "", false
	}
	intermediates := x509.NewCertPool()
	for _, c := range state.PeerCertificates[1:] {
		intermediates.AddCert(c)
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots: s.current.Load().ClientCAs, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	return pin, err == nil
}
