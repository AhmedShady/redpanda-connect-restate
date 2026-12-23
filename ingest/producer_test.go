package ingest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

const producerTestTimeout = 5 * time.Second

type producerTestServer struct {
	pb.UnimplementedIngestionSvcServer
	streams chan *producerTestStream
}

type producerTestResponse struct {
	frame *pb.IngestionResponse
	sent  chan error
}

type producerTestStream struct {
	requests  chan *pb.IngestionRequest
	recvError chan error
	responses chan producerTestResponse
	finish    chan error
	done      <-chan struct{}
}

func (s *producerTestServer) Ingest(rpc pb.IngestionSvc_IngestServer) error {
	ctx := rpc.Context()
	stream := &producerTestStream{
		requests:  make(chan *pb.IngestionRequest),
		recvError: make(chan error, 1),
		responses: make(chan producerTestResponse),
		finish:    make(chan error),
		done:      ctx.Done(),
	}
	select {
	case s.streams <- stream:
	case <-ctx.Done():
		return ctx.Err()
	}
	go func() {
		for {
			request, err := rpc.Recv()
			if err != nil {
				stream.recvError <- err
				return
			}
			select {
			case stream.requests <- request:
			case <-ctx.Done():
				return
			}
		}
	}()

	for {
		select {
		case response := <-stream.responses:
			err := rpc.Send(response.frame)
			response.sent <- err
			if err != nil {
				return err
			}
		case err := <-stream.finish:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func newProducerTestClient(t *testing.T) (*ingest.Client, *producerTestServer) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	service := &producerTestServer{streams: make(chan *producerTestStream, 8)}
	pb.RegisterIngestionSvcServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	client, err := ingest.NewClient(ingest.ClientOptions{Endpoint: "http://" + listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, service
}

func newTestProducer(t *testing.T, client *ingest.Client, options ingest.ProducerOptions) *ingest.Producer {
	t.Helper()
	// The startup context can be released while the producer is still usable.
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	producer, err := client.NewProducer(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { producer.Abort() })
	return producer
}

func nextProducerValue[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(producerTestTimeout):
		t.Fatal("timed out waiting for producer test event")
		var zero T
		return zero
	}
}

func nextProducerStream(t *testing.T, server *producerTestServer) *producerTestStream {
	t.Helper()
	stream := nextProducerValue(t, server.streams)
	start := nextProducerValue(t, stream.requests).GetStart()
	if start == nil || start.GetDeduplicationMode() != pb.DeduplicationMode_DISABLED {
		t.Fatalf("unexpected start frame: %v", start)
	}
	return stream
}

func responseToProducer(t *testing.T, stream *producerTestStream, frame *pb.IngestionResponse) {
	t.Helper()
	sent := make(chan error, 1)
	select {
	case stream.responses <- producerTestResponse{frame: frame, sent: sent}:
	case <-time.After(producerTestTimeout):
		t.Fatal("timed out sending response to producer")
	}
	if err := nextProducerValue(t, sent); err != nil {
		t.Fatalf("send response: %v", err)
	}
}

func finishProducerStream(t *testing.T, stream *producerTestStream, err error) {
	t.Helper()
	select {
	case stream.finish <- err:
	case <-time.After(producerTestTimeout):
		t.Fatal("timed out finishing producer stream")
	}
}

func commitProducerOffset(t *testing.T, stream *producerTestStream, offset uint64) {
	t.Helper()
	responseToProducer(t, stream, &pb.IngestionResponse{LastCommitted: proto.Uint64(offset)})
}

func producerInvocation(id string) ingest.Invocation {
	return ingest.Invocation{
		Service: "Inventory", Handler: "add", Key: "warehouse/slot 2",
		ContentType: "application/json", IdempotencyKey: id, Payload: []byte("{}"),
	}
}

func sendToProducer(t *testing.T, producer *ingest.Producer, inv ingest.Invocation) *ingest.Ack {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	ack, err := producer.Send(ctx, inv)
	if err != nil {
		t.Fatal(err)
	}
	return ack
}

func checkProducerInvocation(t *testing.T, stream *producerTestStream, offset uint64, expected ingest.Invocation) {
	t.Helper()
	inv := nextProducerValue(t, stream.requests).GetInvocation()
	if inv == nil || inv.GetOffset() != offset || inv.GetIdempotencyKey() != expected.IdempotencyKey ||
		inv.GetService() != expected.Service || inv.GetHandler() != expected.Handler || inv.GetKey() != expected.Key ||
		inv.GetAdditionalHeaders()["content-type"] != expected.ContentType {
		t.Fatalf("unexpected invocation at offset %d: received offset %d, service %q, handler %q, key %q, idempotency key %q, headers %v",
			offset, inv.GetOffset(), inv.GetService(), inv.GetHandler(), inv.GetKey(), inv.GetIdempotencyKey(), inv.GetAdditionalHeaders())
	}
	if !bytes.Equal(inv.GetPayload(), expected.Payload) {
		t.Fatalf("payload at offset %d differs from the admitted payload", offset)
	}
}

func checkProducerAck(t *testing.T, ack *ingest.Ack, offset uint64) {
	t.Helper()
	nextProducerValue(t, ack.Done())
	if err := ack.Err(); err != nil || ack.Offset() != offset {
		t.Fatalf("acknowledgement for offset %d returned offset %d and error %v", offset, ack.Offset(), err)
	}
}

func checkProducerPending(t *testing.T, done <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("%s completed early", description)
	default:
	}
}

func TestProducerAcknowledgesCommittedPrefix(t *testing.T) {
	client, server := newProducerTestClient(t)
	producer := newTestProducer(t, client, ingest.ProducerOptions{})
	large := producerInvocation("large")
	large.Payload = make([]byte, 33<<10)
	first := sendToProducer(t, producer, large)
	stream := nextProducerStream(t, server)
	checkProducerInvocation(t, stream, 0, large)

	// The first invocation consumes the initial server window, so the queued
	// payload cannot be serialized until after the caller has reused its slice.
	queued := producerInvocation("queued")
	original := queued
	original.Payload = bytes.Clone(queued.Payload)
	second, _, err := producer.TrySend(queued)
	if err != nil {
		t.Fatal(err)
	}
	copy(queued.Payload, "[]")
	responseToProducer(t, stream, &pb.IngestionResponse{
		Response: &pb.IngestionResponse_WindowUpdate{WindowUpdate: &pb.WindowUpdate{IncrementBytes: 64 << 10}},
	})
	checkProducerInvocation(t, stream, 1, original)
	checkProducerPending(t, first.Done(), "first acknowledgement")
	checkProducerPending(t, second.Done(), "second acknowledgement")
	if offset, ok := producer.LastCommitted(); ok {
		t.Fatalf("window update was treated as a commit at offset %d", offset)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := &observedProducerContext{Context: ctx, observed: make(chan struct{})}
	waited := make(chan error, 1)
	go func() { waited <- second.Wait(waiting) }()
	nextProducerValue(t, waiting.observed)
	cancel()
	if err := nextProducerValue(t, waited); !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting with a canceled context returned %v", err)
	}
	commitProducerOffset(t, stream, 0)
	checkProducerAck(t, first, 0)
	checkProducerPending(t, second.Done(), "second acknowledgement")
	if offset, ok := producer.LastCommitted(); !ok || offset != 0 {
		t.Fatalf("first committed offset = (%d, %v), want (0, true)", offset, ok)
	}
	commitProducerOffset(t, stream, 1)
	checkProducerAck(t, second, 1)
	if err := second.Wait(t.Context()); err != nil {
		t.Fatalf("waiting again after commit returned %v", err)
	}
}

func TestProducerBackpressure(t *testing.T) {
	for _, test := range []struct {
		name    string
		options ingest.ProducerOptions
	}{
		{name: "pending count", options: ingest.ProducerOptions{MaxPending: 1}},
		{name: "buffer memory", options: ingest.ProducerOptions{MaxPending: 8, BufferMemory: 1024}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, server := newProducerTestClient(t)
			producer := newTestProducer(t, client, test.options)
			inv := producerInvocation("same-identity")
			inv.Payload = make([]byte, 640)
			first := sendToProducer(t, producer, inv)
			stream := nextProducerStream(t, server)
			checkProducerInvocation(t, stream, 0, inv)

			ack, ready, err := producer.TrySend(inv)
			if ack != nil || ready == nil || !errors.Is(err, ingest.ErrBackpressure) {
				t.Fatalf("TrySend while full = (%v, %v, %v)", ack, ready, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			if ack, err := producer.Send(ctx, inv); ack != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Send while full = (%v, %v), want a deadline and no acknowledgement", ack, err)
			}
			checkProducerPending(t, ready, "readiness notification")

			commitProducerOffset(t, stream, 0)
			checkProducerAck(t, first, 0)
			nextProducerValue(t, ready)
			second, _, err := producer.TrySend(inv)
			if err != nil {
				t.Fatalf("retry after readiness: %v", err)
			}
			checkProducerInvocation(t, stream, 1, inv)
			commitProducerOffset(t, stream, 1)
			checkProducerAck(t, second, 1)
		})
	}
}

type observedProducerContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedProducerContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestProducerFlushSnapshotsAdmission(t *testing.T) {
	client, server := newProducerTestClient(t)
	producer := newTestProducer(t, client, ingest.ProducerOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	if offset, ok, err := producer.Flush(ctx); offset != 0 || ok || err != nil {
		t.Fatalf("empty Flush = (%d, %v, %v), want (0, false, nil)", offset, ok, err)
	}

	inv := producerInvocation("first")
	first := sendToProducer(t, producer, inv)
	stream := nextProducerStream(t, server)
	checkProducerInvocation(t, stream, 0, inv)
	type result struct {
		offset    uint64
		committed bool
		err       error
	}
	waiting := &observedProducerContext{Context: ctx, observed: make(chan struct{})}
	flushed := make(chan result, 1)
	go func() {
		offset, committed, err := producer.Flush(waiting)
		flushed <- result{offset, committed, err}
	}()
	nextProducerValue(t, waiting.observed)

	inv = producerInvocation("after-snapshot")
	second := sendToProducer(t, producer, inv)
	checkProducerInvocation(t, stream, 1, inv)
	commitProducerOffset(t, stream, 0)
	checkProducerAck(t, first, 0)
	if got := nextProducerValue(t, flushed); got != (result{offset: 0, committed: true}) {
		t.Fatalf("Flush after committing its snapshot = %+v", got)
	}
	checkProducerPending(t, second.Done(), "acknowledgement admitted after Flush started")
	commitProducerOffset(t, stream, 1)
	checkProducerAck(t, second, 1)
}

func TestProducerCloseDrainsAndWaitsForStatus(t *testing.T) {
	for _, test := range []struct {
		name    string
		trailer error
	}{
		{name: "successful EOF"},
		{name: "trailing RPC failure", trailer: status.Error(codes.Unavailable, "private server detail")},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, server := newProducerTestClient(t)
			producer := newTestProducer(t, client, ingest.ProducerOptions{})
			inv := producerInvocation("closing")
			ack := sendToProducer(t, producer, inv)
			stream := nextProducerStream(t, server)
			checkProducerInvocation(t, stream, 0, inv)

			ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
			defer cancel()
			waiting := &observedProducerContext{Context: ctx, observed: make(chan struct{})}
			closed := make(chan error, 1)
			go func() { closed <- producer.Close(waiting) }()
			nextProducerValue(t, waiting.observed)
			if _, _, err := producer.TrySend(inv); err == nil {
				t.Fatal("TrySend accepted an invocation while closing")
			}
			select {
			case err := <-stream.recvError:
				t.Fatalf("stream half-closed before its pending invocation committed: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			commitProducerOffset(t, stream, 0)
			checkProducerAck(t, ack, 0)
			if err := nextProducerValue(t, stream.recvError); !errors.Is(err, io.EOF) {
				t.Fatalf("server received %v, want a graceful client half-close", err)
			}
			checkProducerPending(t, producer.Done(), "producer shutdown before trailing status")
			finishProducerStream(t, stream, test.trailer)
			err := nextProducerValue(t, closed)
			nextProducerValue(t, producer.Done())
			if test.trailer == nil {
				if err != nil || producer.Err() != nil {
					t.Fatalf("graceful shutdown failed: Close = %v, Err = %v", err, producer.Err())
				}
			} else if !ingest.IsTransient(err) || producer.Err() == nil || strings.Contains(err.Error(), "private") {
				t.Fatalf("trailing failure: Close = %v, Err = %v", err, producer.Err())
			}
		})
	}
}

func TestProducerTerminalErrorCommitsPrefix(t *testing.T) {
	client, server := newProducerTestClient(t)
	producer := newTestProducer(t, client, ingest.ProducerOptions{})
	inv := producerInvocation("first")
	first := sendToProducer(t, producer, inv)
	stream := nextProducerStream(t, server)
	checkProducerInvocation(t, stream, 0, inv)
	inv = producerInvocation("rejected")
	second := sendToProducer(t, producer, inv)
	checkProducerInvocation(t, stream, 1, inv)
	inv = producerInvocation("later")
	third := sendToProducer(t, producer, inv)
	checkProducerInvocation(t, stream, 2, inv)

	responseToProducer(t, stream, &pb.IngestionResponse{
		LastCommitted: proto.Uint64(0),
		Response: &pb.IngestionResponse_Error{Error: &pb.Error{
			InvocationOffset: proto.Uint64(1),
			Kind:             pb.ErrorKind_ERROR_KIND_BAD_REQUEST,
			Message:          "private record detail",
		}},
	})
	checkProducerAck(t, first, 0)
	nextProducerValue(t, producer.Done())
	nextProducerValue(t, stream.done)
	nextProducerValue(t, second.Done())
	if err := second.Err(); err == nil || ingest.IsTransient(err) || strings.Contains(err.Error(), "private") {
		t.Fatalf("rejected offset %d: expected a sanitized permanent error, got %v", second.Offset(), err)
	}
	nextProducerValue(t, third.Done())
	if err := third.Err(); !ingest.IsTransient(err) {
		t.Fatalf("unconfirmed offset %d: expected a retryable error, got %v", third.Offset(), err)
	}
	if offset, ok := producer.LastCommitted(); !ok || offset != 0 || producer.Err() == nil {
		t.Fatalf("after terminal error: LastCommitted = (%d, %v), Err = %v", offset, ok, producer.Err())
	}
	if ack, _, err := producer.TrySend(inv); ack != nil || err == nil {
		t.Fatalf("failed producer accepted a new invocation: (%v, %v)", ack, err)
	}
	select {
	case <-server.streams:
		t.Fatal("failed producer opened another stream")
	default:
	}

	// The caller can explicitly open a new stream on the same client.
	replacement := newTestProducer(t, client, ingest.ProducerOptions{})
	retried := sendToProducer(t, replacement, inv)
	fresh := nextProducerStream(t, server)
	checkProducerInvocation(t, fresh, 0, inv)
	commitProducerOffset(t, fresh, 0)
	checkProducerAck(t, retried, 0)
}

func TestProducerCancellationUnblocksPendingWork(t *testing.T) {
	for _, mode := range []string{"abort", "close deadline", "client close"} {
		t.Run(mode, func(t *testing.T) {
			client, server := newProducerTestClient(t)
			producer := newTestProducer(t, client, ingest.ProducerOptions{MaxPending: 2})
			large := producerInvocation("large")
			large.Payload = make([]byte, 33<<10)
			first := sendToProducer(t, producer, large)
			stream := nextProducerStream(t, server)
			checkProducerInvocation(t, stream, 0, large)
			queued := producerInvocation("queued")
			second := sendToProducer(t, producer, queued)

			_, ready, err := producer.TrySend(queued)
			if !errors.Is(err, ingest.ErrBackpressure) || ready == nil {
				t.Fatalf("TrySend with two pending invocations = (%v, %v)", ready, err)
			}
			waiting := &observedProducerContext{Context: t.Context(), observed: make(chan struct{})}
			blocked := make(chan error, 1)
			go func() {
				_, err := producer.Send(waiting, queued)
				blocked <- err
			}()
			nextProducerValue(t, waiting.observed)
			switch mode {
			case "abort":
				producer.Abort()
			case "close deadline":
				closeCtx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()
				if err := producer.Close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Close without a terminal server status: %v", err)
				}
			case "client close":
				if err := client.Close(); err != nil {
					t.Fatal(err)
				}
			}
			nextProducerValue(t, ready)
			nextProducerValue(t, producer.Done())
			nextProducerValue(t, stream.done)
			if err := nextProducerValue(t, blocked); err == nil {
				t.Fatalf("blocked Send returned %v, want a terminal producer error", err)
			}
			if producer.Err() == nil {
				t.Fatal("producer finished with pending work and no terminal error")
			}
			for _, ack := range []*ingest.Ack{first, second} {
				nextProducerValue(t, ack.Done())
				if err := ack.Err(); !ingest.IsTransient(err) || !errors.Is(err, ingest.ErrUnconfirmed) || !errors.Is(err, producer.Err()) {
					t.Fatalf("uncommitted offset %d lost its retry marker or cause: %v", ack.Offset(), err)
				}
			}
			if mode == "client close" {
				if _, err := client.NewProducer(t.Context(), ingest.ProducerOptions{}); !errors.Is(err, ingest.ErrClosed) {
					t.Fatalf("NewProducer after client closure returned %v, want ErrClosed", err)
				}
			}
		})
	}
}

func TestProducerConcurrentAdmissionUsesWireOrder(t *testing.T) {
	const count = 32
	client, server := newProducerTestClient(t)
	producer := newTestProducer(t, client, ingest.ProducerOptions{MaxPending: count})
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	type sent struct {
		id  string
		ack *ingest.Ack
		err error
	}
	results := make(chan sent, count)
	for index := range count {
		go func() {
			id := fmt.Sprintf("event-%d", index)
			ack, err := producer.Send(ctx, producerInvocation(id))
			results <- sent{id, ack, err}
		}()
	}
	offsets := make(map[string]uint64, count)
	acks := make(map[string]*ingest.Ack, count)
	for range count {
		result := nextProducerValue(t, results)
		if result.err != nil {
			t.Fatal(result.err)
		}
		acks[result.id] = result.ack
	}
	stream := nextProducerStream(t, server)
	for index := range count {
		inv := nextProducerValue(t, stream.requests).GetInvocation()
		if inv == nil || inv.GetOffset() != uint64(index) || acks[inv.GetIdempotencyKey()] == nil {
			t.Fatalf("unexpected invocation at offset %d: %v", index, inv)
		}
		id := inv.GetIdempotencyKey()
		if _, ok := offsets[id]; ok {
			t.Fatalf("invocation %q sent twice", id)
		}
		offsets[id] = uint64(index)
	}
	commitProducerOffset(t, stream, count-1)
	for id, ack := range acks {
		checkProducerAck(t, ack, offsets[id])
	}
}

func TestProducerRejectsImpossibleOffsets(t *testing.T) {
	for _, tc := range []struct {
		name           string
		commit, reject *uint64
	}{
		{"committed but unsent", proto.Uint64(2), nil},
		{"rejected but unsent", proto.Uint64(1), proto.Uint64(2)},
		{"committed and rejected", proto.Uint64(1), proto.Uint64(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := newProducerTestClient(t)
			stalled := make(chan struct{}, 1)
			producer := newTestProducer(t, client, ingest.ProducerOptions{
				MaxPending: 2, OnStall: func() { stalled <- struct{}{} },
			})
			inv := producerInvocation("first")
			first := sendToProducer(t, producer, inv)
			stream := nextProducerStream(t, server)
			checkProducerInvocation(t, stream, 0, inv)
			commitProducerOffset(t, stream, 0)
			checkProducerAck(t, first, 0)

			inv = producerInvocation("second")
			inv.Payload = make([]byte, 32<<10)
			written := sendToProducer(t, producer, inv)
			checkProducerInvocation(t, stream, 1, inv)
			// The third invocation is queued locally until more credit arrives.
			queued := sendToProducer(t, producer, producerInvocation("third"))
			nextProducerValue(t, stalled) // writer waiting for credit
			blocked := make(chan error, 1)
			go func() {
				_, err := producer.Send(t.Context(), producerInvocation("fourth"))
				blocked <- err
			}()
			nextProducerValue(t, stalled) // admission waiting for capacity
			frame := &pb.IngestionResponse{LastCommitted: tc.commit}
			if tc.reject != nil {
				frame.Response = &pb.IngestionResponse_Error{Error: &pb.Error{
					InvocationOffset: tc.reject, Kind: pb.ErrorKind_ERROR_KIND_BAD_REQUEST,
				}}
			}
			responseToProducer(t, stream, frame)
			nextProducerValue(t, producer.Done())
			streamErr := producer.Err()
			if streamErr == nil || ingest.IsTransient(streamErr) {
				t.Fatalf("expected permanent stream error, got %v", streamErr)
			}
			if err := nextProducerValue(t, blocked); !ingest.IsTransient(err) || errors.Is(err, ingest.ErrUnconfirmed) || !errors.Is(err, streamErr) {
				t.Fatalf("expected retryable admission failure without ErrUnconfirmed, got %v", err)
			}
			for _, ack := range []*ingest.Ack{written, queued} {
				if err := ack.Err(); !errors.Is(err, streamErr) || !errors.Is(err, ingest.ErrUnconfirmed) || !ingest.IsTransient(err) {
					t.Fatalf("offset %d: expected a retryable ErrUnconfirmed wrapping the stream error, got %v", ack.Offset(), err)
				}
			}
			if offset, ok := producer.LastCommitted(); !ok || offset != 0 {
				t.Fatalf("LastCommitted = (%d, %v), want (0, true)", offset, ok)
			}
		})
	}
}

func TestRecordRejectionDoesNotRejectBlockedAdmission(t *testing.T) {
	client, server := newProducerTestClient(t)
	stalled := make(chan struct{}, 1)
	producer := newTestProducer(t, client, ingest.ProducerOptions{
		MaxPending: 1, OnStall: func() { stalled <- struct{}{} },
	})
	inv := producerInvocation("first")
	first := sendToProducer(t, producer, inv)
	stream := nextProducerStream(t, server)
	checkProducerInvocation(t, stream, 0, inv)
	result := make(chan error, 1)
	go func() {
		_, err := producer.Send(t.Context(), producerInvocation("second"))
		result <- err
	}()
	nextProducerValue(t, stalled)
	responseToProducer(t, stream, &pb.IngestionResponse{
		Response: &pb.IngestionResponse_Error{Error: &pb.Error{
			InvocationOffset: proto.Uint64(0), Kind: pb.ErrorKind_ERROR_KIND_BAD_REQUEST,
		}},
	})
	nextProducerValue(t, first.Done())
	if first.Err() == nil || ingest.IsTransient(first.Err()) {
		t.Fatal("rejected record should have a permanent error")
	}
	if err := nextProducerValue(t, result); !ingest.IsTransient(err) {
		t.Fatalf("blocked admission inherited a rejection for another record: %v", err)
	}
}

func TestPayloadLimitLeavesStreamUsable(t *testing.T) {
	client, server := newProducerTestClient(t)
	producer := newTestProducer(t, client, ingest.ProducerOptions{MaxPayloadBytes: 1024})
	inv := producerInvocation("rejected")
	inv.Payload = make([]byte, 1025)
	if ack, _, err := producer.TrySend(inv); ack != nil || err == nil || ingest.IsTransient(err) {
		t.Fatalf("expected local payload rejection, got %v", err)
	}
	inv = producerInvocation("valid")
	inv.Payload = make([]byte, 1024)
	ack := sendToProducer(t, producer, inv)
	stream := nextProducerStream(t, server)
	checkProducerInvocation(t, stream, 0, inv)
	commitProducerOffset(t, stream, 0)
	checkProducerAck(t, ack, 0)
}

func TestUnknownRejectionIsRetryable(t *testing.T) {
	client, server := newProducerTestClient(t)
	producer := newTestProducer(t, client, ingest.ProducerOptions{})
	inv := producerInvocation("event")
	ack := sendToProducer(t, producer, inv)
	stream := nextProducerStream(t, server)
	checkProducerInvocation(t, stream, 0, inv)
	responseToProducer(t, stream, &pb.IngestionResponse{
		Response: &pb.IngestionResponse_Error{Error: &pb.Error{InvocationOffset: proto.Uint64(0)}},
	})
	nextProducerValue(t, ack.Done())
	if !ingest.IsTransient(ack.Err()) {
		t.Fatalf("unknown server failure should be retryable: %v", ack.Err())
	}
}
