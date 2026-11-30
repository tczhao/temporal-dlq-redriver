package admin_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newAuthority(t *testing.T) authority {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test authority"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return authority{cert: cert, key: key}
}

func (a authority) pem() string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}))
}

func (a authority) issue(t *testing.T, usage x509.ExtKeyUsage, dnsName string) tls.Certificate {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		DNSNames:     []string{dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func writeKeyPair(t *testing.T, c tls.Certificate) (certFile, keyFile string) {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(c.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	certFile = writeFile(t, "client.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Certificate[0]})))
	keyFile = writeFile(t, "client-key.pem", string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})))
	return certFile, keyFile
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func healthy() *fake {
	return &fake{replies: map[string]proto.Message{
		adminservice.AdminService_DeepHealthCheck_FullMethodName: &adminservice.DeepHealthCheckResponse{State: enumsspb.HEALTH_STATE_SERVING},
	}}
}

func TestTokenWithInsecureIsRefused(t *testing.T) {
	_, err := admin.Dial(admin.Options{
		Address:   "frontend.test:7233",
		TokenFile: writeFile(t, "token", "a-token"),
		Insecure:  true,
	})
	if err == nil {
		t.Fatal("Dial accepted a bearer token over plaintext")
	}
}

func TestMutualTLSCarriesTheTokenReadOnEachCall(t *testing.T) {
	ca := newAuthority(t)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	f := healthy()
	lis := serve(t, f, grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{ca.issue(t, x509.ExtKeyUsageServerAuth, "frontend.test")},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})))
	certFile, keyFile := writeKeyPair(t, ca.issue(t, x509.ExtKeyUsageClientAuth, "lane.test"))
	tokenFile := writeFile(t, "token", "token-one\n")
	r := admin.NewReader(dial(t, lis, admin.Options{
		TLSCA:         writeFile(t, "ca.pem", ca.pem()),
		TLSCert:       certFile,
		TLSKey:        keyFile,
		TLSServerName: "frontend.test",
		TokenFile:     tokenFile,
	}))

	if _, err := r.DeepHealthCheck(t.Context()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if err := os.WriteFile(tokenFile, []byte("token-two\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.DeepHealthCheck(t.Context()); err != nil {
		t.Fatalf("second call: %v", err)
	}

	var got []string
	for _, c := range f.seen() {
		got = append(got, c.auth...)
	}
	if want := []string{"Bearer token-one", "Bearer token-two"}; !slices.Equal(got, want) {
		t.Errorf("authorization = %q, want %q", got, want)
	}
}

func TestServerCertificateIsVerifiedByDefault(t *testing.T) {
	ca := newAuthority(t)
	cert := ca.issue(t, x509.ExtKeyUsageServerAuth, "frontend.test")
	f := healthy()
	lis := serve(t, f, grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	_, err := admin.NewReader(dial(t, lis, admin.Options{TLSServerName: "frontend.test"})).DeepHealthCheck(t.Context())
	if status.Code(err) != codes.Unavailable {
		t.Errorf("code = %v, want Unavailable from a failed handshake", status.Code(err))
	}
	if n := len(f.seen()); n != 0 {
		t.Errorf("fake saw %d calls, want 0", n)
	}
}
