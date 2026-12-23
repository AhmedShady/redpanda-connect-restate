package ingest_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

func newOffsetProducer(t *testing.T, options ingest.ProducerOptions) (*ingest.ExactlyOnceProducer, *producerTestStream) {
	t.Helper()
	client, server := newProducerTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	producer, err := client.NewExactlyOnceProducer(ctx, "offset-failure-test", options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Abort)
	stream := nextProducerValue(t, server.streams)
	if start := nextProducerValue(t, stream.requests).GetStart(); start == nil {
		t.Fatal("expected start frame")
	}
	return producer, stream
}

func sendAtOffset(t *testing.T, producer *ingest.ExactlyOnceProducer, offset uint64, inv ingest.Invocation) *ingest.Ack {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	ack, err := producer.Send(ctx, offset, inv)
	if err != nil {
		t.Fatalf("send offset %d: %v", offset, err)
	}
	return ack
}

func TestExactlyOnceProducerRejectsImpossibleSparseResponses(t *testing.T) {
	for _, tc := range []struct {
		name           string
		commit, reject *uint64
	}{
		{"commit in gap", proto.Uint64(20), nil},
		{"regressing commit", proto.Uint64(9), nil},
		{"reject committed offset", nil, proto.Uint64(10)},
		{"commit queued offset", proto.Uint64(80), nil},
		{"reject in gap", proto.Uint64(40), proto.Uint64(60)},
		{"reject queued offset", proto.Uint64(40), proto.Uint64(80)},
		{"commit and reject same offset", proto.Uint64(40), proto.Uint64(40)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, stream := newOffsetProducer(t, ingest.ProducerOptions{})
			inv := producerInvocation("")
			first := sendAtOffset(t, producer, 10, inv)
			checkProducerInvocation(t, stream, 10, inv)
			commitProducerOffset(t, stream, 10)
			checkProducerAck(t, first, 10)

			inv.Payload = make([]byte, 32<<10)
			written := sendAtOffset(t, producer, 40, inv)
			checkProducerInvocation(t, stream, 40, inv)
			// The large write consumed the remaining credit, leaving offset 80 queued.
			queued := sendAtOffset(t, producer, 80, producerInvocation(""))
			frame := &pb.IngestionResponse{LastCommitted: tc.commit}
			if tc.reject != nil {
				frame.Response = &pb.IngestionResponse_Error{Error: &pb.Error{
					InvocationOffset: tc.reject, Kind: pb.ErrorKind_ERROR_KIND_BAD_REQUEST,
				}}
			}
			responseToProducer(t, stream, frame)
			nextProducerValue(t, producer.Done())
			if err := producer.Err(); err == nil || ingest.IsTransient(err) {
				t.Fatalf("expected a permanent protocol error, got %v", err)
			}
			if offset, ok := producer.LastCommitted(); !ok || offset != 10 {
				t.Fatalf("LastCommitted = (%d, %v), want (10, true)", offset, ok)
			}
			for _, ack := range []*ingest.Ack{written, queued} {
				nextProducerValue(t, ack.Done())
				if err := ack.Err(); !errors.Is(err, producer.Err()) || !errors.Is(err, ingest.ErrUnconfirmed) || !ingest.IsTransient(err) {
					t.Fatalf("offset %d: expected an unconfirmed acknowledgement wrapping the protocol error, got %v", ack.Offset(), err)
				}
			}
		})
	}
}

func TestExactlyOnceProducerTerminalFrameSettlesSparsePrefix(t *testing.T) {
	producer, stream := newOffsetProducer(t, ingest.ProducerOptions{})
	inv := producerInvocation("")
	offsets := []uint64{12, 1 << 20, 1 << 40, math.MaxUint64}
	acks := make([]*ingest.Ack, 0, len(offsets))
	for _, offset := range offsets {
		acks = append(acks, sendAtOffset(t, producer, offset, inv))
		checkProducerInvocation(t, stream, offset, inv)
	}

	responseToProducer(t, stream, &pb.IngestionResponse{
		LastCommitted: proto.Uint64(offsets[1]),
		Response: &pb.IngestionResponse_Error{Error: &pb.Error{
			InvocationOffset: proto.Uint64(offsets[2]),
			Kind:             pb.ErrorKind_ERROR_KIND_BAD_REQUEST,
			Message:          "private record detail",
		}},
	})
	nextProducerValue(t, producer.Done())
	checkProducerAck(t, acks[0], offsets[0])
	checkProducerAck(t, acks[1], offsets[1])
	nextProducerValue(t, acks[2].Done())
	rejection := acks[2].Err()
	if rejection == nil || ingest.IsTransient(rejection) || !errors.Is(rejection, producer.Err()) ||
		strings.Contains(rejection.Error(), "private") {
		t.Fatalf("offset %d: expected a sanitized permanent rejection, got %v", offsets[2], rejection)
	}
	nextProducerValue(t, acks[3].Done())
	if err := acks[3].Err(); !ingest.IsTransient(err) {
		t.Fatalf("offset %d: expected a retryable error, got %v", offsets[3], err)
	}
	if offset, ok := producer.LastCommitted(); !ok || offset != offsets[1] {
		t.Fatalf("LastCommitted = (%d, %v), want (%d, true)", offset, ok, offsets[1])
	}
}

func TestExactlyOnceProducerSparseBackpressureDoesNotAdvanceLastSent(t *testing.T) {
	producer, stream := newOffsetProducer(t, ingest.ProducerOptions{MaxPending: 2})
	inv := producerInvocation("")
	first := sendAtOffset(t, producer, 10, inv)
	checkProducerInvocation(t, stream, 10, inv)
	second := sendAtOffset(t, producer, 1<<40, inv)
	checkProducerInvocation(t, stream, 1<<40, inv)

	ack, ready, err := producer.TrySend(math.MaxUint64, inv)
	if ack != nil || ready == nil || !errors.Is(err, ingest.ErrBackpressure) {
		t.Fatalf("TrySend while full = (%v, %v, %v)", ack, ready, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := &observedProducerContext{Context: ctx, observed: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		_, err := producer.Send(waiting, math.MaxUint64, inv)
		result <- err
	}()
	nextProducerValue(t, waiting.observed)
	cancel()
	if err := nextProducerValue(t, result); !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked Send = %v, want context.Canceled", err)
	}
	if offset, ok := producer.LastSent(); !ok || offset != 1<<40 {
		t.Fatalf("LastSent = (%d, %v), want (%d, true)", offset, ok, uint64(1<<40))
	}
	checkProducerPending(t, ready, "admission readiness")
	commitProducerOffset(t, stream, 10)
	checkProducerAck(t, first, 10)
	nextProducerValue(t, ready)
	third, _, err := producer.TrySend(math.MaxUint64, inv)
	if err != nil {
		t.Fatalf("retry after committing one record: %v", err)
	}
	checkProducerInvocation(t, stream, math.MaxUint64, inv)
	commitProducerOffset(t, stream, math.MaxUint64)
	checkProducerAck(t, second, 1<<40)
	checkProducerAck(t, third, math.MaxUint64)
}

func TestExactlyOnceProducerConcurrentDuplicateAdmission(t *testing.T) {
	producer, stream := newOffsetProducer(t, ingest.ProducerOptions{})
	inv := producerInvocation("")
	const offset = 1 << 40
	type result struct {
		ack *ingest.Ack
		err error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			ack, _, err := producer.TrySend(offset, inv)
			results <- result{ack, err}
		}()
	}
	close(start)
	var admitted *ingest.Ack
	for range 2 {
		got := nextProducerValue(t, results)
		if got.err != nil {
			if got.ack != nil || !errors.Is(got.err, ingest.ErrInvalidOffset) {
				t.Fatalf("duplicate admission = (%v, %v), want ErrInvalidOffset", got.ack, got.err)
			}
			continue
		}
		if got.ack == nil || admitted != nil {
			t.Fatalf("expected exactly one admission, got acknowledgements %v and %v", admitted, got.ack)
		}
		admitted = got.ack
	}
	if admitted == nil {
		t.Fatal("neither duplicate obtained an acknowledgement")
	}
	checkProducerInvocation(t, stream, offset, inv)
	commitProducerOffset(t, stream, offset)
	checkProducerAck(t, admitted, offset)
}

func TestExactlyOnceProducerBudgetsEncodedOffset(t *testing.T) {
	inv := producerInvocation("")
	size := proto.Size(&pb.IngestionInvocation{
		Service: &inv.Service, Handler: &inv.Handler, Key: &inv.Key,
		AdditionalHeaders: map[string]string{"content-type": inv.ContentType}, Payload: inv.Payload,
	})
	p, stream := newOffsetProducer(t, ingest.ProducerOptions{BufferMemory: int64(size)})
	if ack, ready, err := p.TrySend(math.MaxUint64, inv); err == nil || ack != nil || ready != nil || errors.Is(err, ingest.ErrBackpressure) {
		t.Fatalf("oversized offset frame = (%v, %v, %v), want permanent refusal", ack, ready, err)
	}
	if _, ok := p.LastSent(); ok {
		t.Fatal("oversized invocation consumed its offset")
	}
	// Proto3 omits the zero offset, so the same invocation fits exactly.
	ack := sendAtOffset(t, p, 0, inv)
	checkProducerInvocation(t, stream, 0, inv)
	commitProducerOffset(t, stream, 0)
	checkProducerAck(t, ack, 0)
}
