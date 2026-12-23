package ingest

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

type timingStream struct {
	pb.IngestionSvc_IngestClient
	ctx       context.Context
	requests  chan *pb.IngestionRequest
	written   chan error
	responses chan *pb.IngestionResponse
}

func (s *timingStream) Send(req *pb.IngestionRequest) error {
	select {
	case s.requests <- req:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	select {
	case err := <-s.written:
		return err
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *timingStream) Recv() (*pb.IngestionResponse, error) {
	select {
	case res, ok := <-s.responses:
		if !ok {
			return nil, io.EOF
		}
		return res, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

type producerTimings struct {
	queue, write, ack, commit chan time.Duration
}

func newTimingProducer(t *testing.T, opts ProducerOptions, enableHooks bool) (*Producer, *timingStream, producerTimings) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	stream := &timingStream{ctx: ctx, requests: make(chan *pb.IngestionRequest), written: make(chan error), responses: make(chan *pb.IngestionResponse)}
	p := &Producer{client: &Client{ctx: t.Context()}, rpc: stream, cancel: cancel, credit: initialCredit, queueLimit: initialCredit, done: make(chan struct{}), work: make(chan struct{}, 1)}
	var timings producerTimings
	if enableHooks {
		hook := func() (chan time.Duration, func(time.Duration)) {
			durations := make(chan time.Duration, 4)
			return durations, func(d time.Duration) {
				// Inspecting producer state also checks that the hook can acquire mu.
				p.LastCommitted()
				durations <- d
			}
		}
		timings.queue, opts.OnQueue = hook()
		timings.write, opts.OnWrite = hook()
		timings.ack, opts.OnAck = hook()
		timings.commit, opts.OnCommit = hook()
	}
	if err := opts.validate(false); err != nil {
		t.Fatal(err)
	}
	p.opts = opts
	go p.write()
	go p.read()
	t.Cleanup(p.Abort)
	return p, stream, timings
}

func timedInvocation(size int) Invocation {
	return Invocation{Service: "Inventory", Handler: "add", IdempotencyKey: "event", ContentType: "application/json", Payload: make([]byte, size)}
}

func expectTiming(t *testing.T, name string, durations <-chan time.Duration, want time.Duration) {
	t.Helper()
	select {
	case got := <-durations:
		if got != want {
			t.Fatalf("%s duration = %s, want %s", name, got, want)
		}
	default:
		t.Fatalf("missing %s duration", name)
	}
}

func expectNoTiming(t *testing.T, name string, durations <-chan time.Duration) {
	t.Helper()
	select {
	case got := <-durations:
		t.Fatalf("unexpected %s duration %s", name, got)
	default:
	}
}

func TestProducerTimingAcrossCredit(t *testing.T) {
	for _, tc := range []struct {
		name          string
		waitForCredit bool
		queue         time.Duration
	}{
		{name: "credit after admission", queue: 5 * time.Second},
		{name: "credit before admission", waitForCredit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, stream, timings := newTimingProducer(t, ProducerOptions{WaitForCredit: tc.waitForCredit}, true)
				first, err := p.Send(t.Context(), timedInvocation(initialCredit))
				if err != nil {
					t.Fatal(err)
				}
				<-stream.requests
				time.Sleep(2 * time.Second)
				stream.written <- nil
				synctest.Wait()
				expectTiming(t, "first queue", timings.queue, 0)
				expectTiming(t, "first write", timings.write, 2*time.Second)

				secondAdmission := make(chan *Ack, 1)
				go func() {
					ack, err := p.Send(t.Context(), timedInvocation(0))
					if err != nil {
						t.Error(err)
					}
					secondAdmission <- ack
				}()
				time.Sleep(5 * time.Second)
				expectNoTiming(t, "queue before credit arrives", timings.queue)
				expectNoTiming(t, "write before credit arrives", timings.write)
				stream.responses <- &pb.IngestionResponse{Response: &pb.IngestionResponse_WindowUpdate{
					WindowUpdate: &pb.WindowUpdate{IncrementBytes: initialCredit},
				}}
				second := <-secondAdmission
				if second == nil {
					t.Fatal("second invocation was not admitted")
				}
				<-stream.requests
				time.Sleep(4 * time.Second)
				// Observe a cumulative commit while the second Send is blocked.
				stream.responses <- &pb.IngestionResponse{LastCommitted: proto.Uint64(second.Offset())}
				synctest.Wait()
				expectTiming(t, "first ack", timings.ack, 11*time.Second)
				expectTiming(t, "second ack", timings.ack, 4*time.Second)
				expectTiming(t, "first commit", timings.commit, 11*time.Second)
				expectTiming(t, "second commit", timings.commit, tc.queue+4*time.Second)
				for _, ack := range []*Ack{first, second} {
					if err := ack.Wait(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				expectNoTiming(t, "write while Send is blocked", timings.write)

				time.Sleep(2 * time.Second)
				stream.written <- nil
				stream.responses <- &pb.IngestionResponse{LastCommitted: proto.Uint64(second.Offset())}
				synctest.Wait()
				expectTiming(t, "second queue", timings.queue, tc.queue)
				expectTiming(t, "second write", timings.write, 6*time.Second)
				expectNoTiming(t, "ack for duplicate commit", timings.ack)
				expectNoTiming(t, "duplicate commit", timings.commit)
			})
		})
	}
}

func TestProducerTimingFailedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, stream, timings := newTimingProducer(t, ProducerOptions{}, true)
		first, err := p.Send(t.Context(), timedInvocation(0))
		if err != nil {
			t.Fatal(err)
		}
		<-stream.requests
		second, err := p.Send(t.Context(), timedInvocation(0))
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		stream.written <- errors.New("test write failure")
		<-p.Done()
		synctest.Wait()
		expectTiming(t, "queue for failed write", timings.queue, 0)
		expectTiming(t, "failed write", timings.write, time.Second)
		expectNoTiming(t, "queue for invocation left unwritten", timings.queue)
		expectNoTiming(t, "write for invocation left unwritten", timings.write)
		expectNoTiming(t, "ack for failed stream", timings.ack)
		expectNoTiming(t, "commit for failed stream", timings.commit)
		for _, ack := range []*Ack{first, second} {
			if err := ack.Wait(t.Context()); err == nil {
				t.Fatal("failed stream returned a successful acknowledgement")
			}
		}
	})
}

func TestProducerTimingDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, stream, _ := newTimingProducer(t, ProducerOptions{}, false)
		ack, err := p.Send(t.Context(), timedInvocation(0))
		if err != nil {
			t.Fatal(err)
		}
		<-stream.requests
		p.mu.Lock()
		admitted, sendStarted := p.head.admitted, p.head.sendStarted
		p.mu.Unlock()
		if !admitted.IsZero() || !sendStarted.IsZero() {
			t.Fatalf("recorded timestamps with timing disabled: admission %s, send start %s", admitted, sendStarted)
		}
		stream.written <- nil
		stream.responses <- &pb.IngestionResponse{LastCommitted: proto.Uint64(ack.Offset())}
		if err := ack.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
