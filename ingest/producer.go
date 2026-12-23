package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

const (
	initialCredit       = 32 << 10
	DefaultMaxPending   = 1024
	DefaultBufferMemory = 32 << 20
	DefaultMaxPayload   = 1 << 20
)

// ErrBackpressure means that TrySend could not reserve stream capacity.
var ErrBackpressure = errors.New("ingestion producer is at capacity")

// ErrUnconfirmed marks an admitted record whose acceptance could not be verified.
// Reuse the same event identity when retrying it on a fresh producer.
var ErrUnconfirmed = errors.New("ingestion acceptance unconfirmed")

var (
	errInvalidCommit    = errors.New("invalid gRPC ingestion commit offset")
	errInvalidRejection = errors.New("invalid gRPC ingestion rejection offset")
)

// ProducerOptions controls a single stream. Zero limits select the defaults.
// Optional hooks can run concurrently. They must return promptly and must not
// wait for the producer.
type ProducerOptions struct {
	// WaitForCredit reserves wire credit during admission. By default
	// records can queue locally while the server window is exhausted.
	WaitForCredit bool
	// BufferByWindow bounds queued, unsent bytes using recent server credit
	// increments. It is mutually exclusive with WaitForCredit.
	BufferByWindow bool
	BearerToken    string
	MaxPending     int
	BufferMemory   int64
	// MaxPayloadBytes should not exceed the ingress payload limit.
	MaxPayloadBytes int
	OnStall         func()
	// OnQueueLimit reports the initial and updated unsent byte targets
	// when BufferByWindow is enabled. The absolute buffer limit still applies.
	OnQueueLimit func(int64)
	// OnQueue measures from admission to the start of gRPC Send.
	// It reports after Send returns, including on a write failure.
	OnQueue func(time.Duration)
	// OnWrite measures the gRPC Send call, including on failure. A successful
	// Send hands the frame to the transport and gives no delivery guarantee.
	OnWrite func(time.Duration)
	// OnAck measures from the start of gRPC Send to observing a commit. The
	// producer may observe a commit while Send is still in progress.
	OnAck func(time.Duration)
	// OnCommit measures from admission to observing a commit.
	OnCommit func(time.Duration)
}

func (o *ProducerOptions) validate(secure bool) error {
	if o.WaitForCredit && o.BufferByWindow {
		return errors.New("windowed ingestion buffering cannot be used with WaitForCredit")
	}
	if len(o.BearerToken) > 8192 || !secure && o.BearerToken != "" {
		return errors.New("bearer token requires HTTPS and at most 8192 bytes")
	}
	for i := 0; i < len(o.BearerToken); i++ {
		if b := o.BearerToken[i]; b < '!' || b > '~' {
			return errors.New("invalid bearer token")
		}
	}
	if o.MaxPending == 0 {
		o.MaxPending = DefaultMaxPending
	}
	if o.BufferMemory == 0 {
		o.BufferMemory = DefaultBufferMemory
	}
	if o.MaxPayloadBytes == 0 {
		o.MaxPayloadBytes = DefaultMaxPayload
	}
	if o.MaxPending < 1 || o.BufferMemory < 1 || o.MaxPayloadBytes < 1 {
		return errors.New("ingestion limits must be positive")
	}
	return nil
}

// Producer is a single, concurrent-safe stream. It never reconnects or retries.
// Use stable idempotency keys when resubmitting ambiguous records on a new stream.
type Producer struct {
	client     *Client
	producerID string // empty for stream-local offsets
	opts       ProducerOptions
	rpc        pb.IngestionSvc_IngestClient
	cancel     context.CancelFunc
	work       chan struct{}
	done       chan struct{}

	mu                            sync.Mutex
	changed                       chan struct{}
	credit, buffered              int64
	queuedBytes, queueLimit       int64
	pending                       int
	lastAdmitted, committed       uint64
	hasAdmitted, hasCommitted     bool
	head, tail, unsent            *record
	closing, halfClosed, terminal bool
	err                           error
	admissionErr                  error
}

type record struct {
	msg         *pb.IngestionInvocation
	ack         *Ack
	size        int64
	admitted    time.Time
	sendStarted time.Time
	next        *record
}

// Send waits for admission and returns an acknowledgement, not a commit.
// The caller may reuse the payload after return. ctx bounds admission only.
func (p *Producer) Send(ctx context.Context, inv Invocation) (*Ack, error) {
	ack, _, err := p.submit(ctx, 0, inv, true)
	return ack, err
}

// TrySend never waits for capacity or network I/O. On ErrBackpressure the
// returned channel closes when capacity may have changed or the stream ends.
func (p *Producer) TrySend(inv Invocation) (*Ack, <-chan struct{}, error) {
	return p.submit(context.Background(), 0, inv, false)
}

func (p *Producer) submit(ctx context.Context, offset uint64, inv Invocation, wait bool) (*Ack, <-chan struct{}, error) {
	if len(inv.Payload) > p.opts.MaxPayloadBytes {
		return nil, nil, errors.New("invocation exceeds the payload limit")
	}
	if err := inv.validate(p.producerID != ""); err != nil {
		return nil, nil, err
	}
	msg := &pb.IngestionInvocation{
		Service: &inv.Service, Handler: &inv.Handler,
		AdditionalHeaders: map[string]string{"content-type": inv.ContentType}, Payload: inv.Payload,
	}
	// The string pointers above keep inv alive until the frame is written.
	// Only retain the owned copy of the payload once admitted.
	inv.Payload = nil
	if inv.IdempotencyKey != "" {
		msg.IdempotencyKey = &inv.IdempotencyKey
	}
	if inv.Key != "" {
		msg.Key = &inv.Key
	}
	if inv.TraceParent != "" {
		msg.Traceparent = &inv.TraceParent
	}
	if inv.TraceState != "" {
		msg.Tracestate = &inv.TraceState
	}
	base := int64(proto.Size(msg))
	observed := false
	for {
		p.mu.Lock()
		if p.closing || p.terminal {
			err := p.admissionErr
			p.mu.Unlock()
			if err == nil {
				err = ErrClosed
			}
			return nil, nil, err
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, nil, err
		}
		// Recheck the offset after each capacity wait. A concurrent send may
		// have advanced the stream while the lock was released.
		if p.hasAdmitted {
			if p.producerID == "" {
				if p.lastAdmitted == math.MaxUint64 {
					p.mu.Unlock()
					return nil, nil, errors.New("ingestion stream exhausted its offsets")
				}
				offset = p.lastAdmitted + 1
			} else if offset <= p.lastAdmitted {
				p.mu.Unlock()
				return nil, nil, ErrInvalidOffset
			}
		}
		size := base
		if offset != 0 {
			size += int64(protowire.SizeTag(1) + protowire.SizeVarint(offset))
		}
		if size > p.opts.BufferMemory {
			p.mu.Unlock()
			return nil, nil, errors.New("invocation exceeds the ingestion buffer limit")
		}
		hasCredit := !p.opts.WaitForCredit || p.credit > 0
		// An empty queue can admit a single record larger than the target.
		hasQueueRoom := !p.opts.BufferByWindow || p.unsent == nil || size <= p.queueLimit-p.queuedBytes
		if hasCredit && hasQueueRoom && p.pending < p.opts.MaxPending && size <= p.opts.BufferMemory-p.buffered {
			msg.Offset = offset
			msg.Payload = bytes.Clone(msg.Payload)
			ack := &Ack{offset: offset, done: make(chan struct{})}
			r := &record{msg: msg, size: size, ack: ack}
			if p.opts.OnQueue != nil || p.opts.OnCommit != nil {
				r.admitted = time.Now()
			}
			p.lastAdmitted, p.hasAdmitted = offset, true
			p.pending++
			if p.opts.WaitForCredit {
				p.credit -= size
			}
			if p.opts.BufferByWindow {
				p.queuedBytes += size
			}
			p.buffered += size
			if p.tail == nil {
				p.head = r
			} else {
				p.tail.next = r
			}
			p.tail = r
			if p.unsent == nil {
				p.unsent = r
				p.wakeWriter()
			}
			p.mu.Unlock()
			return ack, nil, nil
		}
		if p.changed == nil {
			p.changed = make(chan struct{})
		}
		changed := p.changed
		p.mu.Unlock()
		if !observed && p.opts.OnStall != nil {
			p.opts.OnStall()
			observed = true
		}
		if !wait {
			return nil, changed, ErrBackpressure
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (p *Producer) wakeWriter() {
	select {
	case p.work <- struct{}{}:
	default:
	}
}

func (p *Producer) notify() {
	if p.changed != nil {
		close(p.changed)
		p.changed = nil
	}
}

// One writer owns Send and CloseSend. Credit covers the inner protobuf only.
func (p *Producer) write() {
	onQueue, onWrite := p.opts.OnQueue, p.opts.OnWrite
	timeSend := onQueue != nil || onWrite != nil || p.opts.OnAck != nil
	stalled := false
	for {
		p.mu.Lock()
		if p.terminal {
			p.mu.Unlock()
			return
		}
		r := p.unsent
		if r == nil || (!p.opts.WaitForCredit && p.credit <= 0) {
			if p.closing && p.head == nil {
				p.halfClosed = true
				p.mu.Unlock()
				if err := p.rpc.CloseSend(); err != nil && !errors.Is(err, io.EOF) {
					p.failRPC(err)
				}
				return
			}
			p.mu.Unlock()
			if r != nil && !stalled && p.opts.OnStall != nil {
				p.opts.OnStall()
				stalled = true
			}
			select {
			case <-p.work:
				continue
			case <-p.done:
				return
			}
		}
		stalled = false
		if !p.opts.WaitForCredit {
			p.credit -= r.size
		}
		p.unsent = r.next
		if p.opts.BufferByWindow {
			p.queuedBytes -= r.size
			p.notify()
		}
		request := &pb.IngestionRequest{Kind: &pb.IngestionRequest_Invocation{Invocation: r.msg}}
		r.msg = nil
		var sendStarted time.Time
		if timeSend {
			sendStarted = time.Now()
			if p.opts.OnAck != nil {
				// Publish the timestamp before allowing the reader to commit
				// the record. Recv can observe a commit during Send.
				r.sendStarted = sendStarted
			}
		}
		p.mu.Unlock()
		err := p.rpc.Send(request)
		var writeDuration time.Duration
		if onWrite != nil {
			writeDuration = time.Since(sendStarted)
		}
		if onQueue != nil {
			onQueue(sendStarted.Sub(r.admitted))
		}
		if onWrite != nil {
			onWrite(writeDuration)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				// Recv may still return a final commit and a more precise status.
				p.mu.Lock()
				p.closing = true
				if !p.terminal {
					p.admissionErr = Transient(errors.New("ingestion stream stopped accepting invocations"))
				}
				p.notify()
				p.mu.Unlock()
			} else {
				p.failRPC(err)
			}
			return
		}
	}
}

func (p *Producer) failRPC(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client.ctx.Err() != nil {
		p.finish(ErrClosed, nil)
		return
	}
	if errors.Is(err, io.EOF) && p.halfClosed && p.head == nil {
		p.finish(nil, nil)
		return
	}
	p.finish(p.client.rpcError(err), nil)
}

// pendingOnWire checks the sent prefix under mu. Sparse offsets can have
// gaps, so a range check alone cannot validate a server acknowledgement.
func (p *Producer) pendingOnWire(offset uint64) bool {
	for r := p.head; r != p.unsent; r = r.next {
		if r.ack.offset >= offset {
			return r.ack.offset == offset
		}
	}
	return false
}

func (p *Producer) read() {
	onAck, onCommit := p.opts.OnAck, p.opts.OnCommit
	for {
		res, err := p.rpc.Recv()
		if err != nil {
			p.failRPC(err)
			return
		}
		p.mu.Lock()
		if p.terminal {
			p.mu.Unlock()
			return
		}
		failure := res.GetError()
		if failure != nil && failure.InvocationOffset != nil {
			rejected := *failure.InvocationOffset
			if !p.pendingOnWire(rejected) || res.LastCommitted != nil && rejected <= *res.LastCommitted {
				p.finish(errInvalidRejection, nil)
				p.mu.Unlock()
				return
			}
		}
		before := p.head
		var committedAt time.Time
		// Window updates can repeat the latest committed offset.
		if res.LastCommitted != nil && (!p.hasCommitted || *res.LastCommitted != p.committed) {
			last := *res.LastCommitted
			if !p.pendingOnWire(last) {
				p.finish(errInvalidCommit, nil)
				p.mu.Unlock()
				return
			}
			if onAck != nil || onCommit != nil {
				committedAt = time.Now()
			}
			p.committed, p.hasCommitted = last, true
			for p.head != nil && p.head.ack.offset <= last {
				r := p.head
				p.head = r.next
				p.pending--
				p.buffered -= r.size
				close(r.ack.done)
			}
			if p.head == nil {
				p.tail = nil
				if p.closing {
					p.wakeWriter()
				}
			}
			p.notify()
		}
		after := p.head
		var newLimit int64
		if failure != nil {
			p.finish(protocolError(failure.Kind), failure.InvocationOffset)
		} else if add := res.GetWindowUpdate().GetIncrementBytes(); add != 0 {
			p.credit += int64(add)
			if p.opts.BufferByWindow {
				// Weight the newest increment at 25 percent. A lower limit
				// only restricts new admissions, so the writer can drain an
				// existing queue that exceeds the new limit.
				limit := max(initialCredit, (3*p.queueLimit+int64(add))/4)
				if limit > p.queueLimit {
					p.notify()
				}
				if limit != p.queueLimit {
					newLimit = limit
				}
				p.queueLimit = limit
			}
			if p.opts.WaitForCredit {
				p.notify()
			} else if p.unsent != nil {
				p.wakeWriter()
			}
		}
		p.mu.Unlock()
		if newLimit != 0 && p.opts.OnQueueLimit != nil {
			p.opts.OnQueueLimit(newLimit)
		}
		if !committedAt.IsZero() {
			for r := before; r != after; r = r.next {
				if onAck != nil {
					onAck(committedAt.Sub(r.sendStarted))
				}
				if onCommit != nil {
					onCommit(committedAt.Sub(r.admitted))
				}
			}
		}
		if failure != nil {
			return
		}
	}
}

// finish runs with mu held. Every unsettled ack is resolved exactly once.
func (p *Producer) finish(err error, rejected *uint64) {
	if p.terminal {
		return
	}
	p.terminal = true
	p.err = err
	// A caller may reopen as soon as a failed acknowledgement wakes it.
	p.cancel()
	p.client.releaseProducerID(p.producerID)
	peerErr := err
	if rejected != nil && !IsTransient(err) {
		peerErr = Transient(errors.New("ingestion stream ended after rejecting another invocation"))
	}
	// A malformed response permanently fails the stream and leaves pending
	// records unconfirmed. Replay from the verified prefix.
	invalidResponse := err == errInvalidCommit || err == errInvalidRejection
	// Callers waiting for capacity can retry on a new stream. They never
	// submitted a record, so their errors must not include ErrUnconfirmed.
	p.admissionErr = peerErr
	if invalidResponse {
		p.admissionErr = Transient(err)
	}
	if invalidResponse || errors.Is(err, ErrClosed) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || IsTransient(err) {
		peerErr = Transient(fmt.Errorf("%w: %w", ErrUnconfirmed, err))
	}
	for r := p.head; r != nil; r = r.next {
		r.ack.err = peerErr
		if rejected != nil && r.ack.offset == *rejected {
			r.ack.err = err
		}
		close(r.ack.done)
	}
	p.head, p.tail, p.unsent = nil, nil, nil
	p.pending = 0
	p.queuedBytes = 0
	p.notify()
	close(p.done)
}

// Done closes when the producer becomes terminal.
func (p *Producer) Done() <-chan struct{} { return p.done }

// Err returns the terminal error, or nil while active or after a clean close.
func (p *Producer) Err() error { p.mu.Lock(); defer p.mu.Unlock(); return p.err }

// LastCommitted returns the highest confirmed offset and whether one exists.
func (p *Producer) LastCommitted() (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.committed, p.hasCommitted
}

// Flush waits only for records admitted before this call. It also returns
// the current watermark, including on timeout. It never closes the stream.
func (p *Producer) Flush(ctx context.Context) (uint64, bool, error) {
	p.mu.Lock()
	tail, err := p.tail, p.err
	p.mu.Unlock()
	if tail != nil {
		err = tail.ack.Wait(ctx)
	}
	last, ok := p.LastCommitted()
	return last, ok, err
}

// Close stops admission, drains the writer, half-closes the stream and waits
// for final commits and the server's terminal status. A timeout aborts the stream.
func (p *Producer) Close(ctx context.Context) error {
	p.mu.Lock()
	if !p.closing && !p.terminal {
		p.closing = true
		p.notify()
		p.wakeWriter()
	}
	p.mu.Unlock()
	select {
	case <-p.done:
	case <-ctx.Done():
		p.mu.Lock()
		p.finish(ctx.Err(), nil)
		p.mu.Unlock()
	}
	return p.Err()
}

// Abort immediately cancels the stream. Unconfirmed invocations are ambiguous.
func (p *Producer) Abort() {
	p.mu.Lock()
	p.finish(ErrClosed, nil)
	p.mu.Unlock()
}
