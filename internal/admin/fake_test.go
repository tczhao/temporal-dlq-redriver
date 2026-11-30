package admin_test

import (
	"context"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type call struct {
	method  string
	req     proto.Message
	timeout time.Duration
	auth    []string
}

// fake answers from replies or err, and records every call that reaches it,
// including methods it does not implement.
type fake struct {
	adminservice.UnimplementedAdminServiceServer
	replies map[string]proto.Message
	err     error

	mu    sync.Mutex
	calls []call
}

func (f *fake) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	f.record(ctx, info.FullMethod, req)
	if f.err != nil {
		return nil, f.err
	}
	if reply, ok := f.replies[info.FullMethod]; ok {
		return reply, nil
	}
	return handler(ctx, req)
}

func (f *fake) stream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	f.record(ss.Context(), info.FullMethod, nil)
	return handler(srv, ss)
}

func (f *fake) record(ctx context.Context, method string, req any) {
	c := call{method: method}
	c.req, _ = req.(proto.Message)
	if d, ok := ctx.Deadline(); ok {
		c.timeout = time.Until(d)
	}
	md, _ := metadata.FromIncomingContext(ctx)
	c.auth = md.Get("authorization")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
}

func (f *fake) seen() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func serve(t *testing.T, f *fake, opts ...grpc.ServerOption) *bufconn.Listener {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer(append(opts, grpc.ChainUnaryInterceptor(f.unary), grpc.ChainStreamInterceptor(f.stream))...)
	adminservice.RegisterAdminServiceServer(s, f)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return lis
}

func dial(t *testing.T, lis *bufconn.Listener, o admin.Options) *grpc.ClientConn {
	t.Helper()
	o.Address = "passthrough:///bufnet"
	cc, err := admin.Dial(o, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func start(t *testing.T, f *fake) *grpc.ClientConn {
	t.Helper()
	return dial(t, serve(t, f), admin.Options{Insecure: true})
}
