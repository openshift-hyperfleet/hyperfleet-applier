package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

type authority struct {
	root *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newAuthority(t *testing.T, name string) authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	raw, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	require.NoError(t, err)
	root, err := x509.ParseCertificate(raw)
	require.NoError(t, err)
	return authority{root: root, key: key}
}

func (a authority) leaf(t *testing.T, ip string) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(2), IPAddresses: []net.IP{net.ParseIP(ip)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	raw, err := x509.CreateCertificate(rand.Reader, cert, a.root, &key.PublicKey, a.key)
	require.NoError(t, err)
	return &tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: key}
}

func TestRestartActivelyUsesDistributedRoots(t *testing.T) {
	a, b := newAuthority(t, "old"), newAuthority(t, "new")
	oldLeaf, newLeaf := a.leaf(t, "127.0.0.1"), b.leaf(t, "127.0.0.1")
	var serving atomic.Pointer[tls.Certificate]
	serving.Store(oldLeaf)
	var accepted atomic.Int32
	gateway := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer token" {
			w.WriteHeader(401)
			return
		}
		accepted.Add(1)
		sendJSON(w, map[string]any{itemsField: []any{}})
	}))
	gateway.TLS = &tls.Config{MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*serving.Load()}}, nil
		}}
	gateway.StartTLS()
	t.Cleanup(gateway.Close)
	dir := t.TempDir()
	cfg := Config{GatewayURL: gateway.URL, Partition: partition, TokenFile: filepath.Join(dir, "token"),
		CABundleFile: filepath.Join(dir, "ca.pem")}
	require.NoError(t, os.WriteFile(cfg.TokenFile, []byte("token"), 0o600))
	start := func() *Client {
		c, err := New(cfg)
		require.NoError(t, err)
		t.Cleanup(c.Close)
		var clock fakeTime
		clock.install(c)
		return c
	}
	check := func(c *Client, want error) error {
		t.Helper()
		c.http.CloseIdleConnections() // Force a fresh handshake, including between two leaves at the same origin.
		_, err := c.ListReferences(t.Context(), desire.TypeRead)
		if want == nil {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, want)
		}
		return err
	}
	bundle(t, cfg.CABundleFile, a.root)
	first := start()
	check(first, nil)
	serving.Store(newLeaf)
	check(first, ErrCertificate)
	bundle(t, cfg.CABundleFile, a.root, b.root)
	check(first, ErrCertificate) // Merely replacing the mounted file cannot prove active trust.
	first.Close()
	overlap := start()
	check(overlap, nil)
	serving.Store(oldLeaf)
	check(overlap, nil)
	bundle(t, cfg.CABundleFile, b.root)
	overlap.Close()
	retired := start()
	check(retired, ErrCertificate)
	serving.Store(newLeaf)
	check(retired, nil)
	serving.Store(b.leaf(t, "192.0.2.1"))
	err := check(retired, ErrCertificate)
	var verification *tls.CertificateVerificationError
	var mismatch x509.HostnameError
	require.ErrorAs(t, err, &verification)
	require.ErrorAs(t, err, &mismatch)
	require.NotErrorIs(t, err, ErrUnreachable)
	require.EqualValues(t, 4, accepted.Load())
	gateway.Close()
	err = check(retired, ErrUnreachable)
	require.ErrorIs(t, err, syscall.ECONNREFUSED)
	require.ErrorIs(t, err, ErrRetryExhausted)
}

func TestHTTPSConfigurationFailsClosed(t *testing.T) {
	var redirected atomic.Int32
	c, cfg := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/elsewhere" {
			redirected.Add(1)
			sendJSON(w, map[string]any{itemsField: []any{}})
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	})
	_, err := c.ListReferences(t.Context(), desire.TypeRead)
	var response *HTTPError
	require.ErrorAs(t, err, &response)
	require.Equal(t, http.StatusTemporaryRedirect, response.Status)
	require.Zero(t, redirected.Load())
	urls := []string{"http://localhost", "https://user@localhost", "https://localhost/other", "https://localhost?q=1"}
	urls = append(urls, "https://localhost:65536", "https://localhost:0")
	for _, endpoint := range urls {
		invalid := cfg
		invalid.GatewayURL = endpoint
		_, err = New(invalid)
		require.Error(t, err)
	}
	for _, origin := range []string{"https://localhost", "https://localhost:65535", "https://[::1]:8443"} {
		valid := cfg
		valid.GatewayURL = origin
		other, newErr := New(valid)
		require.NoError(t, newErr)
		other.Close()
	}
	require.NoError(t, os.WriteFile(cfg.CABundleFile, []byte("invalid"), 0o600))
	_, err = New(cfg)
	require.Error(t, err)
	require.NoError(t, os.Remove(cfg.CABundleFile))
	_, err = New(cfg)
	require.Error(t, err)
}
