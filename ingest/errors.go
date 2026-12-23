package ingest

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

func protocolError(kind pb.ErrorKind) error {
	err := fmt.Errorf("gRPC ingestion rejected the stream (%s)", kind)
	switch kind {
	case pb.ErrorKind_ERROR_KIND_SHUTTING_DOWN, pb.ErrorKind_ERROR_KIND_UNAVAILABLE, pb.ErrorKind_ERROR_KIND_UNKNOWN:
		return Transient(err)
	default:
		return err
	}
}

func (s *Client) rpcError(err error) error {
	if errors.Is(err, io.EOF) {
		return Transient(errors.New("gRPC ingestion stream ended before acceptance was confirmed"))
	}
	code := status.Code(err)
	if code == codes.Unavailable && s.invalidTLS != nil && s.invalidTLS.Load() {
		return errors.New("gRPC ingestion TLS verification failed")
	}
	safe := fmt.Errorf("gRPC ingestion RPC failed (%s)", code)
	switch code {
	case codes.Canceled, codes.DeadlineExceeded, codes.Aborted, codes.Unavailable, codes.ResourceExhausted, codes.Internal, codes.Unknown:
		return Transient(safe)
	default:
		return safe
	}
}

// grpc-go reports certificate errors and network failures as Unavailable. Keep
// the typed verification result so classification does not depend on error text.
type verifiedCredentials struct {
	credentials.TransportCredentials
	invalidTLS *atomic.Bool
}

func (c *verifiedCredentials) ClientHandshake(ctx context.Context, authority string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	secured, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, conn)
	var certErr *tls.CertificateVerificationError
	var recordErr tls.RecordHeaderError
	c.invalidTLS.Store(errors.As(err, &certErr) || errors.As(err, &recordErr))
	return secured, info, err
}

func (c *verifiedCredentials) Clone() credentials.TransportCredentials {
	return &verifiedCredentials{TransportCredentials: c.TransportCredentials.Clone(), invalidTLS: c.invalidTLS}
}
