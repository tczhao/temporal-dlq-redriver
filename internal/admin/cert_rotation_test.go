package admin_test

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// handshakes records the client certificate each server handshake is
// presented with, and keeps the raw connections so a test can drop them.
type handshakes struct {
	credentials.TransportCredentials

	mu    sync.Mutex
	names []string
	conns []net.Conn
}

func (h *handshakes) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := h.TransportCredentials.ServerHandshake(raw)
	if err != nil {
		return conn, info, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.names = append(h.names, info.(credentials.TLSInfo).State.PeerCertificates[0].DNSNames[0])
	h.conns = append(h.conns, raw)
	return conn, info, nil
}

func (h *handshakes) drop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.conns {
		_ = c.Close()
	}
	h.conns = nil
}

func (h *handshakes) presented() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.names)
}

func TestMutualTLSPresentsTheClientCertificateReadOnEachHandshake(t *testing.T) {
	ca := newAuthority(t)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	h := &handshakes{TransportCredentials: credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{ca.issue(t, x509.ExtKeyUsageServerAuth, "frontend.test")},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})}
	lis := serve(t, healthy(), grpc.Creds(h))
	certFile, keyFile := writeKeyPair(t, ca.issue(t, x509.ExtKeyUsageClientAuth, "lane-a.test"))
	cc := dial(t, lis, admin.Options{
		TLSCA:         writeFile(t, "ca.pem", ca.pem()),
		TLSCert:       certFile,
		TLSKey:        keyFile,
		TLSServerName: "frontend.test",
	})
	r := admin.NewReader(cc)

	if _, err := r.DeepHealthCheck(t.Context()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	rotatedCert, rotatedKey := writeKeyPair(t, ca.issue(t, x509.ExtKeyUsageClientAuth, "lane-b.test"))
	for from, to := range map[string]string{rotatedCert: certFile, rotatedKey: keyFile} {
		if err := os.Rename(from, to); err != nil {
			t.Fatal(err)
		}
	}
	h.drop()
	cc.WaitForStateChange(t.Context(), connectivity.Ready)
	if _, err := r.DeepHealthCheck(t.Context()); err != nil {
		t.Fatalf("call after the server dropped the connection: %v", err)
	}

	if got, want := h.presented(), []string{"lane-a.test", "lane-b.test"}; !slices.Equal(got, want) {
		t.Errorf("client certificates presented = %q, want %q", got, want)
	}
}

func TestAClientCertificateThatStopsLoadingFailsTheNextConnection(t *testing.T) {
	ca := newAuthority(t)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	h := &handshakes{TransportCredentials: credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{ca.issue(t, x509.ExtKeyUsageServerAuth, "frontend.test")},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})}
	lis := serve(t, healthy(), grpc.Creds(h))
	certFile, keyFile := writeKeyPair(t, ca.issue(t, x509.ExtKeyUsageClientAuth, "lane.test"))
	cc := dial(t, lis, admin.Options{
		TLSCA:         writeFile(t, "ca.pem", ca.pem()),
		TLSCert:       certFile,
		TLSKey:        keyFile,
		TLSServerName: "frontend.test",
	})
	r := admin.NewReader(cc)

	if _, err := r.DeepHealthCheck(t.Context()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("not a key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.drop()
	cc.WaitForStateChange(t.Context(), connectivity.Ready)
	_, err := r.DeepHealthCheck(t.Context())

	if status.Code(err) != codes.Unavailable {
		t.Errorf("code = %v, want Unavailable from a handshake whose key pair does not load", status.Code(err))
	}
}

func TestAClientCertificateThatDoesNotLoadFailsAtDial(t *testing.T) {
	_, err := admin.Dial(admin.Options{
		Address: "frontend.test:7233",
		TLSCert: filepath.Join(t.TempDir(), "client.pem"),
		TLSKey:  filepath.Join(t.TempDir(), "client-key.pem"),
	})
	if err == nil {
		t.Fatal("Dial accepted a client certificate it cannot load")
	}
}
