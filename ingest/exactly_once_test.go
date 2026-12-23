package ingest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

func TestExactlyOnceProducerValidatesProducerID(t *testing.T) {
	client, _ := newProducerTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()

	for _, test := range []struct {
		name string
		id   string
	}{
		{name: "empty"},
		{name: "placeholder", id: "NuLl"},
		{name: "space", id: "orders partition"},
		{name: "control", id: "orders\n"},
		{name: "non-ASCII", id: "ordérs"},
		{name: "too long", id: strings.Repeat("a", 257)},
	} {
		t.Run(test.name, func(t *testing.T) {
			producer, err := client.NewExactlyOnceProducer(ctx, test.id, ingest.ProducerOptions{})
			if producer != nil {
				producer.Abort()
			}
			if producer != nil || err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("NewExactlyOnceProducer with invalid ID = (%v, %v)", producer, err)
			}
		})
	}
}

func TestExactlyOnceProducerWireAndCommits(t *testing.T) {
	client, server := newProducerTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()

	producerID := "orders/" + strings.Repeat("p", 249)
	producer, err := client.NewExactlyOnceProducer(ctx, producerID, ingest.ProducerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { producer.Abort() })
	stream := nextProducerValue(t, server.streams)
	start := nextProducerValue(t, stream.requests).GetStart()
	if start == nil || start.GetProducerId() != producerID || start.GetIntegration() != "restate-ingest-go/dev" ||
		start.GetDeduplicationMode() != pb.DeduplicationMode_OFFSET_BASED {
		t.Fatalf("unexpected offset-based start frame: %v", start)
	}
	if offset, ok := producer.LastSent(); ok {
		t.Fatalf("LastSent before sending = (%d, %v), want no offset", offset, ok)
	}
	if offset, ok, err := producer.Flush(ctx); offset != 0 || ok || err != nil {
		t.Fatalf("empty Flush = (%d, %v, %v), want (0, false, nil)", offset, ok, err)
	}

	invalid := producerInvocation("contains space")
	if ack, ready, err := producer.TrySend(0, invalid); ack != nil || ready != nil || err == nil {
		t.Fatalf("TrySend with an invalid idempotency key = (%v, %v, %v)", ack, ready, err)
	}
	withoutKey := producerInvocation("")
	badTrace := withoutKey
	badTrace.TraceParent = "invalid\ntrace"
	if ack, _, err := producer.TrySend(0, badTrace); err == nil || ack != nil {
		t.Fatal("offset mode accepted an invalid trace header")
	}
	if err := withoutKey.Validate(); err == nil {
		t.Fatal("ordinary invocation validation accepted a missing idempotency key")
	}
	ordinary := newTestProducer(t, client, ingest.ProducerOptions{})
	if ack, ready, err := ordinary.TrySend(withoutKey); ack != nil || ready != nil || err == nil {
		t.Fatalf("ordinary TrySend with a missing idempotency key = (%v, %v, %v)", ack, ready, err)
	}
	first, err := producer.Send(ctx, 0, withoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if offset, ok := producer.LastSent(); offset != 0 || !ok {
		t.Fatalf("LastSent after admitting zero = (%d, %v), want (0, true)", offset, ok)
	}
	firstFrame := nextProducerValue(t, stream.requests).GetInvocation()
	if firstFrame == nil || firstFrame.GetOffset() != 0 || firstFrame.IdempotencyKey != nil ||
		firstFrame.GetService() != withoutKey.Service || firstFrame.GetHandler() != withoutKey.Handler ||
		firstFrame.GetKey() != withoutKey.Key || firstFrame.GetAdditionalHeaders()["content-type"] != withoutKey.ContentType ||
		!bytes.Equal(firstFrame.GetPayload(), withoutKey.Payload) {
		t.Fatalf("unexpected invocation at offset zero: %v", firstFrame)
	}
	if offset, ok := producer.LastCommitted(); ok {
		t.Fatalf("LastCommitted before server commit = (%d, %v), want no offset", offset, ok)
	}
	commitProducerOffset(t, stream, 0)
	checkProducerAck(t, first, 0)
	if offset, ok := producer.LastCommitted(); offset != 0 || !ok {
		t.Fatalf("LastCommitted after committing zero = (%d, %v), want (0, true)", offset, ok)
	}
	const sparseOffset = 100
	withKey := producerInvocation("event-100")
	second, ready, err := producer.TrySend(sparseOffset, withKey)
	if second == nil || ready != nil || err != nil {
		t.Fatalf("TrySend at a sparse offset = (%v, %v, %v)", second, ready, err)
	}
	checkProducerInvocation(t, stream, sparseOffset, withKey)
	if ack, ready, err := producer.TrySend(sparseOffset, withoutKey); ack != nil || ready != nil || !errors.Is(err, ingest.ErrInvalidOffset) {
		t.Fatalf("TrySend at a duplicate offset = (%v, %v, %v)", ack, ready, err)
	}
	if ack, err := producer.Send(ctx, sparseOffset-1, withoutKey); ack != nil || !errors.Is(err, ingest.ErrInvalidOffset) {
		t.Fatalf("Send at a lower offset = (%v, %v)", ack, err)
	}

	last, err := producer.Send(ctx, math.MaxUint64, withoutKey)
	if err != nil {
		t.Fatal(err)
	}
	checkProducerInvocation(t, stream, math.MaxUint64, withoutKey)
	type flushResult struct {
		offset    uint64
		committed bool
		err       error
	}
	waiting := &observedProducerContext{Context: ctx, observed: make(chan struct{})}
	flushed := make(chan flushResult, 1)
	go func() {
		offset, ok, err := producer.Flush(waiting)
		flushed <- flushResult{offset, ok, err}
	}()
	nextProducerValue(t, waiting.observed)

	commitProducerOffset(t, stream, 0)
	commitProducerOffset(t, stream, math.MaxUint64)
	checkProducerAck(t, second, sparseOffset)
	checkProducerAck(t, last, math.MaxUint64)
	if offset, ok := producer.LastSent(); offset != math.MaxUint64 || !ok {
		t.Fatalf("LastSent after the final commit = (%d, %v), want (%d, true)", offset, ok, uint64(math.MaxUint64))
	}
	if offset, ok := producer.LastCommitted(); offset != math.MaxUint64 || !ok {
		t.Fatalf("LastCommitted after the final commit = (%d, %v), want (%d, true)", offset, ok, uint64(math.MaxUint64))
	}
	if got := nextProducerValue(t, flushed); got != (flushResult{offset: math.MaxUint64, committed: true}) {
		t.Fatalf("Flush after committing its snapshot = %+v", got)
	}

	closed := make(chan error, 1)
	go func() { closed <- producer.Close(ctx) }()
	if err := nextProducerValue(t, stream.recvError); !errors.Is(err, io.EOF) {
		t.Fatalf("server received %v, want a graceful client half-close", err)
	}
	finishProducerStream(t, stream, nil)
	if err := nextProducerValue(t, closed); err != nil {
		t.Fatalf("Close after final commit: %v", err)
	}
}

func TestExactlyOnceProducerReopenAfterInterruption(t *testing.T) {
	client, server := newProducerTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), producerTestTimeout)
	defer cancel()
	const id = "tigerbeetle/cluster-1/ledger"
	open := func() (*ingest.ExactlyOnceProducer, *producerTestStream) {
		t.Helper()
		p, err := client.NewExactlyOnceProducer(ctx, id, ingest.ProducerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Abort)
		stream := nextProducerValue(t, server.streams)
		if start := nextProducerValue(t, stream.requests).GetStart(); start.GetProducerId() != id {
			t.Fatal("missing producer ID on reconnect")
		}
		return p, stream
	}
	p, stream := open()
	if _, err := client.NewExactlyOnceProducer(ctx, id, ingest.ProducerOptions{}); !errors.Is(err, ingest.ErrProducerInUse) {
		t.Fatalf("second active producer = %v, want ErrProducerInUse", err)
	}
	other, err := client.NewExactlyOnceProducer(ctx, id+"/other", ingest.ProducerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	nextProducerValue(t, server.streams)
	other.Abort()

	const offset = 1_800_000_000_000_000_001
	inv := producerInvocation("")
	ack := sendAtOffset(t, p, offset, inv)
	checkProducerInvocation(t, stream, offset, inv)
	finishProducerStream(t, stream, io.EOF)
	if err := ack.Wait(ctx); !errors.Is(err, ingest.ErrUnconfirmed) || !ingest.IsTransient(err) {
		t.Fatalf("interrupted acknowledgement = %v", err)
	}

	retry, fresh := open()
	if _, ok := retry.LastSent(); ok {
		t.Fatal("new stream inherited an unconfirmed offset")
	}
	ack = sendAtOffset(t, retry, offset, inv)
	checkProducerInvocation(t, fresh, offset, inv)
	commitProducerOffset(t, fresh, offset)
	checkProducerAck(t, ack, offset)
	retry.Abort()
	reopened, _ := open()
	reopened.Abort()
}
