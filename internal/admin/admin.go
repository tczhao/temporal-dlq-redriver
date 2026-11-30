package admin

import (
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
	return nil, errors.New("unimplemented")
}

type Error struct {
	Method string
	Code   codes.Code
}

func (e *Error) Error() string {
	return ""
}

func (e *Error) GRPCStatus() *status.Status {
	return nil
}
