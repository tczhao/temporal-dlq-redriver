package admin

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	readTimeout  = 5 * time.Second
	writeTimeout = 10 * time.Second
)

var allowed = map[string]time.Duration{
	adminservice.AdminService_ListQueues_FullMethodName:           readTimeout,
	adminservice.AdminService_GetDLQTasks_FullMethodName:          readTimeout,
	adminservice.AdminService_GetNamespace_FullMethodName:         readTimeout,
	adminservice.AdminService_DeepHealthCheck_FullMethodName:      readTimeout,
	adminservice.AdminService_DescribeCluster_FullMethodName:      readTimeout,
	adminservice.AdminService_MergeDLQTasks_FullMethodName:        writeTimeout,
	adminservice.AdminService_DescribeDLQJob_FullMethodName:       writeTimeout,
	adminservice.AdminService_CancelDLQJob_FullMethodName:         writeTimeout,
	adminservice.AdminService_RefreshWorkflowTasks_FullMethodName: writeTimeout,
}

type Options struct {
	Address       string
	TLSCA         string
	TLSCert       string
	TLSKey        string
	TLSServerName string
	TokenFile     string
	Insecure      bool
}

func Dial(o Options, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	creds, err := transport(o)
	if err != nil {
		return nil, err
	}
	opts := slices.Concat(extra, []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithChainUnaryInterceptor(guard),
		grpc.WithChainStreamInterceptor(refuseStream),
	})
	if o.TokenFile != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(tokenFile(o.TokenFile)))
	}
	return grpc.NewClient(o.Address, opts...)
}

func transport(o Options) (credentials.TransportCredentials, error) {
	if o.Insecure && o.TokenFile != "" {
		return nil, errors.New("admin: a bearer token is never sent without TLS")
	}
	if o.Insecure {
		return insecure.NewCredentials(), nil
	}
	cfg, err := tlsConfig(o)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

func tlsConfig(o Options) (*tls.Config, error) {
	cfg := &tls.Config{ServerName: o.TLSServerName}
	if o.TLSCA != "" {
		pool, err := certPool(o.TLSCA)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	if o.TLSCert != "" || o.TLSKey != "" {
		if _, err := tls.LoadX509KeyPair(o.TLSCert, o.TLSKey); err != nil {
			return nil, err
		}
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(o.TLSCert, o.TLSKey)
			if err != nil {
				return nil, err
			}
			return &cert, nil
		}
	}
	return cfg, nil
}

func certPool(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("admin: no certificates in " + file)
	}
	return pool, nil
}

type tokenFile string

func (f tokenFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	token, err := os.ReadFile(string(f))
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(token))}, nil
}

func (tokenFile) RequireTransportSecurity() bool {
	return true
}

func guard(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	timeout, ok := allowed[method]
	if !ok {
		return &Error{Method: path.Base(method), Code: codes.PermissionDenied}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := invoker(ctx, method, req, reply, cc, opts...); err != nil {
		return &Error{Method: path.Base(method), Code: status.Code(err)}
	}
	return nil
}

func refuseStream(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, method string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, &Error{Method: path.Base(method), Code: codes.PermissionDenied}
}

// Error drops the server's message, which can carry workflow and run IDs.
type Error struct {
	Method string
	Code   codes.Code
}

func (e *Error) Error() string {
	return "admin " + e.Method + ": " + e.Code.String()
}

func (e *Error) GRPCStatus() *status.Status {
	return status.New(e.Code, e.Error())
}
