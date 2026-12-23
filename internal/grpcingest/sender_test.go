package grpcingest

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/ingest/ingesttest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

const (
	testTimeout         = 5 * time.Second
	initialCredit       = 32 << 10
	maxPendingWireBytes = ingest.DefaultBufferMemory
	maxPendingMessages  = ingest.DefaultMaxPending
)

type testService struct {
	streams chan *testStream
}

type testStream struct {
	rpc      ingesttest.Stream
	requests chan *ingesttest.Request
	end      chan error
}

func (s *testService) Ingest(rpc ingesttest.Stream) error {
	st := &testStream{rpc: rpc, requests: make(chan *ingesttest.Request), end: make(chan error, 1)}
	select {
	case s.streams <- st:
	case <-rpc.Context().Done():
		return rpc.Context().Err()
	}
	go func() {
		defer close(st.requests)
		for {
			req, err := rpc.Recv()
			if err != nil {
				return
			}
			select {
			case st.requests <- req:
			case <-rpc.Context().Done():
				return
			}
		}
	}()
	select {
	case err := <-st.end:
		return err
	case <-rpc.Context().Done():
		return rpc.Context().Err()
	}
}

func listen(t *testing.T, opts ...grpc.ServerOption) (*testService, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(opts...)
	svc := &testService{streams: make(chan *testStream)}
	ingesttest.Register(srv, svc.Ingest)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return svc, l.Addr().String()
}

func newTestSender(t *testing.T, cfg transport.Config) transport.Sender {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func plaintext(t *testing.T) (transport.Sender, *testService) {
	t.Helper()
	svc, addr := listen(t)
	return newTestSender(t, transport.Config{Endpoint: "http://" + addr}), svc
}

func send(t *testing.T, s transport.Sender, inv ingest.Invocation) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	t.Cleanup(cancel)
	return sendWithContext(ctx, s, inv)
}

func sendWithContext(ctx context.Context, s transport.Sender, inv ingest.Invocation) <-chan error {
	result := make(chan error, 1)
	go func() { result <- s.Send(ctx, inv) }()
	return result
}

func take[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("channel closed before receiving a value")
		}
		return v
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for a value")
		var zero T
		return zero
	}
}

func mustWait[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("received an unexpected value: %v", v)
	case <-time.After(20 * time.Millisecond):
	}
}

func waitCanceled(t *testing.T, st *testStream) {
	t.Helper()
	select {
	case <-st.rpc.Context().Done():
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for stream cancellation")
	}
}

func nextStream(t *testing.T, svc *testService) *testStream {
	t.Helper()
	st := take(t, svc.streams)
	start := take(t, st.requests).Start
	if start == nil || start.Integration != "restate-connect/dev" || start.OffsetDeduplication {
		t.Fatalf("expected a restate-connect Start frame with offset deduplication disabled, got %v", start)
	}
	return st
}

func response(t *testing.T, st *testStream, r *ingesttest.Response) {
	t.Helper()
	if err := st.rpc.Send(r); err != nil {
		t.Fatalf("send response: %v", err)
	}
}

func event(id string) ingest.Invocation {
	return ingest.Invocation{
		Service: "Orders", Handler: "ingest", ContentType: "application/json",
		IdempotencyKey: id, Payload: []byte(`{"type":"created"}`),
	}
}

func invocation(t *testing.T, st *testStream, offset uint64, input ingest.Invocation) *ingesttest.Invocation {
	t.Helper()
	inv := take(t, st.requests).Invocation
	if inv == nil || inv.Offset != offset || inv.IdempotencyKey != input.IdempotencyKey ||
		inv.Service != input.Service || inv.Handler != input.Handler ||
		inv.Key != input.Key || inv.ContentType != input.ContentType ||
		!bytes.Equal(inv.Payload, input.Payload) {
		t.Fatalf("expected invocation %q at offset %d, got %v", input.IdempotencyKey, offset, inv)
	}
	if input.Key == "" && inv.HasKey {
		t.Fatal("expected an absent object key")
	}
	return inv
}

func window(n uint32) *ingesttest.Response { return ingesttest.Window(n) }

func success(t *testing.T, st *testStream, offset uint64, results ...<-chan error) {
	t.Helper()
	response(t, st, &ingesttest.Response{LastCommitted: proto.Uint64(offset)})
	for _, r := range results {
		if err := take(t, r); err != nil {
			t.Fatalf("expected a successful commit: %v", err)
		}
	}
}

func TestSendWaitsForCommitAndReusesStream(t *testing.T) {
	s, svc := plaintext(t)
	a := event("first")
	a.Key = "warehouse/slot 2"
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	response(t, st, window(1024))
	mustWait(t, first)

	b := event("second")
	second := send(t, s, b)
	invocation(t, st, 1, b)
	success(t, st, 0, first)
	mustWait(t, second)
	success(t, st, 1, second)

	c := event("third")
	third := send(t, s, c)
	invocation(t, st, 2, c)
	success(t, st, 2, third)
}

func TestFinalCommitAndRecordFailure(t *testing.T) {
	s, svc := plaintext(t)
	a, b, c := event("earlier"), event("rejected"), event("later")
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	second := send(t, s, b)
	invocation(t, st, 1, b)
	third := send(t, s, c)
	invocation(t, st, 2, c)
	rejection := ingesttest.Reject(1, false)
	rejection.LastCommitted = proto.Uint64(0)
	response(t, st, rejection)
	if err := take(t, first); err != nil {
		t.Fatalf("final commit of offset zero failed: %v", err)
	}
	if err := take(t, second); err == nil || ingest.IsTransient(err) || strings.Contains(err.Error(), "private") {
		t.Fatalf("expected a sanitized permanent record error, got %v", err)
	}
	if err := take(t, third); !ingest.IsTransient(err) {
		t.Fatalf("expected a retryable error for the unconfirmed suffix, got %v", err)
	}
	waitCanceled(t, st)
	mustWait(t, svc.streams)

	replay := send(t, s, c)
	newStream := nextStream(t, svc)
	invocation(t, newStream, 0, c)
	mustWait(t, replay)
	success(t, newStream, 0, replay)
}

func TestMissingCommitDoesNotConfirmOffsetZero(t *testing.T) {
	s, svc := plaintext(t)
	a := event("first")
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	response(t, st, ingesttest.Reject(0, true))
	if err := take(t, first); !ingest.IsTransient(err) || strings.Contains(err.Error(), "private") {
		t.Fatalf("expected a sanitized retryable error, got %v", err)
	}
}

func TestCommitCannotCoverUnsentOffset(t *testing.T) {
	s, svc := plaintext(t)
	a := event("first")
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	response(t, st, &ingesttest.Response{LastCommitted: proto.Uint64(1)})
	if err := take(t, first); !errors.Is(err, ingest.ErrUnconfirmed) || !ingest.IsTransient(err) {
		t.Fatalf("expected a retryable unconfirmed send, got %v", err)
	}
	retry := send(t, s, a)
	fresh := nextStream(t, svc)
	invocation(t, fresh, 0, a)
	success(t, fresh, 0, retry)
}

func TestCreditCountsInnerInvocationAndAllowsOneOvershoot(t *testing.T) {
	s, svc := plaintext(t)
	a := event("large")
	a.Payload = make([]byte, initialCredit+2048)
	first := send(t, s, a)
	st := nextStream(t, svc)
	wire := invocation(t, st, 0, a)

	b := event("second")
	second := send(t, s, b)
	mustWait(t, st.requests)
	response(t, st, window(uint32(wire.WireBytes-initialCredit)))
	mustWait(t, st.requests)
	response(t, st, window(1))
	wire = invocation(t, st, 1, b)
	c := event("third")
	third := send(t, s, c)
	response(t, st, window(uint32(wire.WireBytes-1)))
	mustWait(t, st.requests)
	response(t, st, window(1))
	invocation(t, st, 2, c)
	mustWait(t, first)
	mustWait(t, second)
	success(t, st, 2, first, second, third)
}

func TestCancellationWhileWaitingForCreditPreservesStream(t *testing.T) {
	s, svc := plaintext(t)
	a := event("large")
	a.Payload = make([]byte, initialCredit+1024)
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	b := event("second")
	second := sendWithContext(ctx, s, b)
	mustWait(t, st.requests)
	cancel()
	if err := take(t, second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled send, got %v", err)
	}
	response(t, st, window(initialCredit))
	replay := send(t, s, b)
	invocation(t, st, 1, b)
	success(t, st, 1, first, replay)
}

func TestCommitDeadlineRetiresStreamAndUnblocksRetry(t *testing.T) {
	s, svc := plaintext(t)
	a, b := event("first"), event("second")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	t.Cleanup(cancel)
	first := sendWithContext(ctx, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	second := send(t, s, b)
	invocation(t, st, 1, b)
	if err := take(t, first); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected an unresolved commit deadline, got %v", err)
	}
	if err := take(t, second); !ingest.IsTransient(err) {
		t.Fatalf("expected other pending work to be retryable, got %v", err)
	}
	waitCanceled(t, st)

	replay := send(t, s, a)
	newStream := nextStream(t, svc)
	invocation(t, newStream, 0, a)
	_ = st.rpc.Send(&ingesttest.Response{LastCommitted: proto.Uint64(0)})
	mustWait(t, replay)
	success(t, newStream, 0, replay)
}

func TestCommitDeadlineKeepsProgressingStream(t *testing.T) {
	s, svc := plaintext(t)
	a, b, c, d := event("first"), event("second"), event("third"), event("fourth")
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	t.Cleanup(cancel)
	second := sendWithContext(ctx, s, b)
	invocation(t, st, 1, b)
	third := send(t, s, c)
	invocation(t, st, 2, c)
	success(t, st, 0, first)

	if err := take(t, second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a commit deadline, got %v", err)
	}
	fourth := send(t, s, d)
	invocation(t, st, 3, d)
	success(t, st, 3, third, fourth)
}

func TestCreditDeadlineRetiresExhaustedStream(t *testing.T) {
	s, svc := plaintext(t)
	a, b := event("large"), event("second")
	a.Payload = make([]byte, initialCredit+1024)
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	success(t, st, 0, first)

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	t.Cleanup(cancel)
	second := sendWithContext(ctx, s, b)
	if err := take(t, second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a credit deadline, got %v", err)
	}
	waitCanceled(t, st)

	replay := send(t, s, b)
	newStream := nextStream(t, svc)
	invocation(t, newStream, 0, b)
	success(t, newStream, 0, replay)
}

func TestRPCErrorClassificationAndRedaction(t *testing.T) {
	for _, tc := range []struct {
		code      codes.Code
		transient bool
	}{
		{code: codes.Unavailable, transient: true},
		{code: codes.Unauthenticated},
		{code: codes.PermissionDenied},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			s, svc := plaintext(t)
			a := event("first")
			first := send(t, s, a)
			st := nextStream(t, svc)
			invocation(t, st, 0, a)
			st.end <- status.Error(tc.code, "private server detail")
			if err := take(t, first); err == nil || ingest.IsTransient(err) != tc.transient || strings.Contains(err.Error(), "private") {
				t.Fatalf("unexpected RPC error: %v", err)
			}
		})
	}
}

func TestCloseUnblocksPendingAndWaitingSends(t *testing.T) {
	s, svc := plaintext(t)
	a := event("large")
	a.Payload = make([]byte, initialCredit+1024)
	first := send(t, s, a)
	st := nextStream(t, svc)
	invocation(t, st, 0, a)
	second := send(t, s, event("second"))
	third := send(t, s, event("third"))
	mustWait(t, st.requests)
	closed := make(chan error, 2)
	go func() { closed <- s.Close() }()
	go func() { closed <- s.Close() }()
	for range 2 {
		if err := take(t, closed); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []<-chan error{first, second, third, send(t, s, event("after-close"))} {
		if err := take(t, r); !errors.Is(err, ingest.ErrClosed) {
			t.Fatalf("expected closed sender, got %v", err)
		}
	}
	waitCanceled(t, st)
}

func TestConcurrentSendsUseMonotonicOffsets(t *testing.T) {
	s, svc := plaintext(t)
	const count = 150
	results := make([]<-chan error, 0, count)
	ids := make(map[string]bool, count)
	for i := range count {
		id := fmt.Sprintf("event-%d", i)
		ids[id] = true
		results = append(results, send(t, s, event(id)))
	}
	st := nextStream(t, svc)
	for i := range count {
		inv := take(t, st.requests).Invocation
		if inv == nil || inv.Offset != uint64(i) || !ids[inv.IdempotencyKey] {
			t.Fatalf("unexpected invocation at offset %d: %v", i, inv)
		}
		delete(ids, inv.IdempotencyKey)
	}
	success(t, st, count-1, results...)
}

func TestPendingLimitWaitsForCommit(t *testing.T) {
	s, svc := plaintext(t)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	inv := event("pending")
	results := make([]<-chan error, maxPendingMessages)
	results[0] = sendWithContext(ctx, s, inv)
	st := nextStream(t, svc)
	response(t, st, window(maxPendingWireBytes))
	invocation(t, st, 0, inv)
	for i := 1; i < maxPendingMessages; i++ {
		results[i] = sendWithContext(ctx, s, inv)
		invocation(t, st, uint64(i), inv)
	}

	extra := sendWithContext(ctx, s, inv)
	mustWait(t, st.requests)
	success(t, st, 0, results[0])
	invocation(t, st, maxPendingMessages, inv)
	success(t, st, maxPendingMessages, append(results[1:], extra)...)
}

func TestOversizedInvocationIsRejectedBeforeDial(t *testing.T) {
	s, svc := plaintext(t)
	a := event("oversized")
	a.Payload = make([]byte, ingest.DefaultMaxPayload+1)
	if err := take(t, send(t, s, a)); err == nil || ingest.IsTransient(err) {
		t.Fatalf("expected a permanent size error, got %v", err)
	}
	mustWait(t, svc.streams)
}

func TestTLSBearerReloadedOnNewStream(t *testing.T) {
	serverTLS, roots := testTLS(t)
	svc, addr := listen(t, grpc.Creds(credentials.NewTLS(serverTLS)))
	t.Setenv("RESTATE_GRPC_TEST_TOKEN", "first-token")
	s := newTestSender(t, transport.Config{
		Endpoint: "https://" + addr, TLS: &tls.Config{RootCAs: roots}, TokenEnv: "RESTATE_GRPC_TEST_TOKEN",
	})
	a := event("first")
	first := send(t, s, a)
	st := nextStream(t, svc)
	md, _ := metadata.FromIncomingContext(st.rpc.Context())
	if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer first-token" {
		t.Fatal("expected the first bearer token")
	}
	invocation(t, st, 0, a)
	st.end <- status.Error(codes.Unavailable, "retry with new stream")
	if err := take(t, first); !ingest.IsTransient(err) {
		t.Fatalf("expected a transient error, got %v", err)
	}

	t.Setenv("RESTATE_GRPC_TEST_TOKEN", "second-token")
	second := send(t, s, a)
	st = nextStream(t, svc)
	md, _ = metadata.FromIncomingContext(st.rpc.Context())
	if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer second-token" {
		t.Fatal("expected the rotated bearer token")
	}
	invocation(t, st, 0, a)
	success(t, st, 0, second)
}

func TestTLSVerificationFailureIsPermanent(t *testing.T) {
	serverTLS, _ := testTLS(t)
	_, addr := listen(t, grpc.Creds(credentials.NewTLS(serverTLS)))
	s := newTestSender(t, transport.Config{Endpoint: "https://" + addr})
	err := take(t, send(t, s, event("first")))
	if err == nil || ingest.IsTransient(err) || !strings.Contains(err.Error(), "TLS verification failed") {
		t.Fatalf("expected a permanent certificate error, got %v", err)
	}
}

func testTLS(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, BasicConstraintsValid: true, IsCA: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, public, private)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}}}, roots
}

func TestRotationWaitsForPendingCommit(t *testing.T) {
	serverTLS, roots := testTLS(t)
	svc, addr := listen(t, grpc.Creds(credentials.NewTLS(serverTLS)))
	const variable = "RESTATE_GRPC_TEST_TOKEN"
	t.Setenv(variable, "old")
	s := newTestSender(t, transport.Config{Endpoint: "https://" + addr, TLS: &tls.Config{RootCAs: roots}, TokenEnv: variable})
	first := send(t, s, event("first"))
	old := nextStream(t, svc)
	invocation(t, old, 0, event("first"))
	t.Setenv(variable, "new")
	second := send(t, s, event("second"))
	mustWait(t, svc.streams)
	mustWait(t, old.requests)
	success(t, old, 0, first)
	fresh := nextStream(t, svc)
	md, _ := metadata.FromIncomingContext(fresh.rpc.Context())
	if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer new" {
		t.Fatal("rotated credential not applied")
	}
	invocation(t, fresh, 0, event("second"))
	success(t, fresh, 0, second)
}

// Observe the two waits in a rotating Send without relying on sleeps.
type rotationWaitContext struct {
	context.Context
	waits chan struct{}
}

func (ctx *rotationWaitContext) Done() <-chan struct{} {
	select {
	case ctx.waits <- struct{}{}:
	default:
	}
	return ctx.Context.Done()
}

func TestRotationDeadlineReopensStalledStream(t *testing.T) {
	serverTLS, roots := testTLS(t)
	svc, addr := listen(t, grpc.Creds(credentials.NewTLS(serverTLS)))
	const variable = "RESTATE_GRPC_TEST_TOKEN"
	t.Setenv(variable, "old")
	s := newTestSender(t, transport.Config{Endpoint: "https://" + addr, TLS: &tls.Config{RootCAs: roots}, TokenEnv: variable})
	inv := event("retry-same-event")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	original := sendWithContext(ctx, s, inv)
	old := nextStream(t, svc)
	invocation(t, old, 0, inv)
	cancel()
	if err := take(t, original); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the original send to be canceled, got %v", err)
	}
	t.Setenv(variable, "new")

	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	rotation := &rotationWaitContext{Context: ctx, waits: make(chan struct{}, 2)}
	canceled := sendWithContext(rotation, s, inv)
	take(t, rotation.waits) // admission slot
	take(t, rotation.waits) // flush
	cancel()
	if err := take(t, canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation while waiting for rotation, got %v", err)
	}
	select {
	case <-s.(*sender).current.Load().producer.Done():
		t.Fatal("cancellation retired the stream")
	default:
	}

	ctx, cancel = context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if err := take(t, sendWithContext(ctx, s, inv)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a rotation deadline, got %v", err)
	}
	waitCanceled(t, old)
	retry := send(t, s, inv)
	fresh := nextStream(t, svc)
	md, _ := metadata.FromIncomingContext(fresh.rpc.Context())
	if auth := md.Get("authorization"); len(auth) != 1 || auth[0] != "Bearer new" {
		t.Fatal("rotated credential not applied")
	}
	invocation(t, fresh, 0, inv)
	success(t, fresh, 0, retry)
}

func TestRotationDeadlineKeepsProgressingStream(t *testing.T) {
	serverTLS, roots := testTLS(t)
	svc, addr := listen(t, grpc.Creds(credentials.NewTLS(serverTLS)))
	const variable = "RESTATE_GRPC_TEST_TOKEN"
	t.Setenv(variable, "old")
	s := newTestSender(t, transport.Config{Endpoint: "https://" + addr, TLS: &tls.Config{RootCAs: roots}, TokenEnv: variable})
	first := send(t, s, event("first"))
	old := nextStream(t, svc)
	invocation(t, old, 0, event("first"))
	second := send(t, s, event("second"))
	invocation(t, old, 1, event("second"))

	t.Setenv(variable, "new")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	rotation := &rotationWaitContext{Context: ctx, waits: make(chan struct{}, 2)}
	inv := event("third")
	timedOut := sendWithContext(rotation, s, inv)
	take(t, rotation.waits)
	take(t, rotation.waits)
	// A second caller queues behind the first rotation. It must count the
	// commit below even though it cannot start its own Flush yet.
	queuedCtx, cancelQueued := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancelQueued()
	queued := &rotationWaitContext{Context: queuedCtx, waits: make(chan struct{}, 2)}
	queuedResult := sendWithContext(queued, s, event("fourth"))
	take(t, queued.waits)
	success(t, old, 0, first)
	if err := take(t, timedOut); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a rotation deadline, got %v", err)
	}
	take(t, queued.waits)
	if err := take(t, queuedResult); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a queued rotation deadline, got %v", err)
	}

	success(t, old, 1, second)
	retry := send(t, s, inv)
	fresh := nextStream(t, svc)
	invocation(t, fresh, 0, inv)
	success(t, fresh, 0, retry)
}

func TestShutdownWaitsForCommitAndFinalStatus(t *testing.T) {
	s, svc := plaintext(t)
	inv := event("drain")
	result := send(t, s, inv)
	st := nextStream(t, svc)
	invocation(t, st, 0, inv)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- transport.Shutdown(ctx, s) }()
	mustWait(t, closed)
	success(t, st, 0, result)
	select {
	case _, ok := <-st.requests:
		if ok {
			t.Fatal("unexpected invocation after shutdown")
		}
	case <-ctx.Done():
		t.Fatal("client did not half-close after the final commit")
	}
	mustWait(t, closed)
	st.end <- nil
	if err := take(t, closed); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, inv); !errors.Is(err, ingest.ErrClosed) {
		t.Fatalf("send after shutdown: %v", err)
	}
}

func TestQueuedAdmissionStillWaitsForCreditAndCommit(t *testing.T) {
	for _, mode := range []string{"buffered", "windowed"} {
		t.Run(mode, func(t *testing.T) {
			svc, addr := listen(t)
			s := newTestSender(t, transport.Config{Endpoint: "http://" + addr, GRPCAdmission: mode})
			first, next := event("large"), event("queued")
			first.Payload = make([]byte, initialCredit)
			a := send(t, s, first)
			st := nextStream(t, svc)
			invocation(t, st, 0, first)
			adapter := s.(*sender)
			current := adapter.current.Load()
			b := send(t, s, next)
			deadline := time.Now().Add(testTimeout)
			for current.waiters.Load() != 2 {
				if time.Now().After(deadline) {
					t.Fatal("second record did not enter the local queue")
				}
				time.Sleep(time.Millisecond)
			}
			success(t, st, 0, a)
			mustWait(t, st.requests)
			mustWait(t, b)
			response(t, st, window(initialCredit))
			invocation(t, st, 1, next)
			mustWait(t, b)
			success(t, st, 1, b)
		})
	}
}

func TestQueuedDeadlineReopensWithoutChangingIdentity(t *testing.T) {
	for _, mode := range []string{"buffered", "windowed"} {
		t.Run(mode, func(t *testing.T) {
			svc, addr := listen(t)
			s := newTestSender(t, transport.Config{Endpoint: "http://" + addr, GRPCAdmission: mode})
			first, next := event("large"), event("same-identity")
			first.Payload = make([]byte, initialCredit)
			a := send(t, s, first)
			st := nextStream(t, svc)
			invocation(t, st, 0, first)
			success(t, st, 0, a)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			if err := s.Send(ctx, next); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("queued send returned %v", err)
			}
			waitCanceled(t, st)
			replay := send(t, s, next)
			fresh := nextStream(t, svc)
			invocation(t, fresh, 0, next)
			success(t, fresh, 0, replay)
		})
	}
}

func TestAbandonedSendKeepsItsPendingSlot(t *testing.T) {
	for _, mode := range []string{"windowed", "buffered"} {
		t.Run(mode, func(t *testing.T) {
			svc, addr := listen(t)
			s := newTestSender(t, transport.Config{
				Endpoint: "http://" + addr, GRPCAdmission: mode, GRPCMaxPending: 2,
			})
			a, b := event("original"), event("other-batch")
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			original := sendWithContext(ctx, s, a)
			stream := nextStream(t, svc)
			invocation(t, stream, 0, a)
			other := send(t, s, b)
			invocation(t, stream, 1, b)
			cancel()
			if err := take(t, original); !errors.Is(err, context.Canceled) {
				t.Fatalf("abandoned send returned %v", err)
			}
			retry := send(t, s, a)
			mustWait(t, stream.requests)
			success(t, stream, 0)
			invocation(t, stream, 2, a)
			mustWait(t, other)
			success(t, stream, 2, other, retry)
		})
	}
}
