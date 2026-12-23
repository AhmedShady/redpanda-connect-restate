package ingest

import (
	"errors"
	"testing"
	"testing/synctest"

	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

func TestProducerBufferByWindowResizesAndSignals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := make(chan int64, 4)
		p, stream, _ := newTimingProducer(t, ProducerOptions{
			BufferByWindow: true,
			OnQueueLimit:   func(limit int64) { limits <- limit },
		}, false)
		admit := func(size int) {
			t.Helper()
			if _, _, err := p.TrySend(timedInvocation(size)); err != nil {
				t.Fatalf("admit %d bytes: %v", size, err)
			}
		}
		blocked := func(size int) <-chan struct{} {
			t.Helper()
			ack, ready, err := p.TrySend(timedInvocation(size))
			if ack != nil || ready == nil || !errors.Is(err, ErrBackpressure) {
				t.Fatalf("admit %d bytes: expected backpressure, got acknowledgement %v, readiness channel %v, error %v", size, ack, ready, err)
			}
			return ready
		}
		grant := func(size uint32) {
			stream.responses <- &pb.IngestionResponse{Response: &pb.IngestionResponse_WindowUpdate{
				WindowUpdate: &pb.WindowUpdate{IncrementBytes: size},
			}}
			synctest.Wait()
		}
		checkLimit := func(want int64) {
			t.Helper()
			p.mu.Lock()
			limit := p.queueLimit
			p.mu.Unlock()
			if limit != want {
				t.Fatalf("windowed queue limit = %d, want %d", limit, want)
			}
		}

		checkLimit(32 << 10)
		admit(32 << 10)
		<-stream.requests
		// Send is still busy, so the first invocation no longer counts against
		// the unsent cap. Permit an oversize record in the empty queue.
		admit(40 << 10)
		ready := blocked(2 << 10)
		grant(96 << 10)
		checkLimit(48 << 10)
		select {
		case <-ready:
		default:
			t.Fatal("growth did not notify waiters")
		}
		admit(2 << 10)

		grant(1)
		checkLimit(36 << 10)
		grant(1)
		checkLimit(32 << 10)
		for _, want := range []int64{48 << 10, 36 << 10, 32 << 10} {
			if got := <-limits; got != want {
				t.Fatalf("reported queue limit %d, want %d", got, want)
			}
		}
		ready = blocked(0)
		// Shrinking the limit leaves the existing queue intact. A dequeue must
		// release capacity even though the server has yet to commit a record.
		stream.written <- nil
		if req := <-stream.requests; req.GetInvocation().GetOffset() != 1 {
			t.Fatalf("expected the previously admitted record, got %v", req)
		}
		select {
		case <-ready:
		default:
			t.Fatal("dequeue did not notify waiters")
		}
		admit(0)
	})
}

func TestProducerBufferByWindowHonorsWireCreditAndAbsoluteLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, stream, _ := newTimingProducer(t, ProducerOptions{BufferByWindow: true, BufferMemory: 96 << 10, MaxPending: 2}, false)
		if _, _, err := p.TrySend(timedInvocation(100 << 10)); err == nil || errors.Is(err, ErrBackpressure) {
			t.Fatalf("expected the absolute buffer limit to reject the invocation, got %v", err)
		}
		if _, _, err := p.TrySend(timedInvocation(33 << 10)); err != nil {
			t.Fatal(err)
		}
		<-stream.requests
		stream.written <- nil
		if _, _, err := p.TrySend(timedInvocation(64 << 10)); !errors.Is(err, ErrBackpressure) {
			t.Fatalf("expected the memory limit to prevent admission into an empty queue, got %v", err)
		}
		if _, _, err := p.TrySend(timedInvocation(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case req := <-stream.requests:
			t.Fatalf("wrote without wire credit: %v", req)
		default:
		}
		if _, _, err := p.TrySend(timedInvocation(1)); !errors.Is(err, ErrBackpressure) {
			t.Fatalf("expected the pending record limit to prevent admission, got %v", err)
		}
	})
}
