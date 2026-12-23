package ingest

import (
	"context"
	"errors"
)

// ErrInvalidOffset means an offset was already admitted or a later one
// was admitted first on this stream.
var ErrInvalidOffset = errors.New("ingestion offsets must strictly increase")

// ErrProducerInUse means this client already has a stream with the same ID.
var ErrProducerInUse = errors.New("ingestion producer ID already in use")

// ExactlyOnceProducer uses Restate's offset-based deduplication for a single
// ordered source. An acknowledgement covers ingestion, including a replay.
// Handler completion and external side effects are outside this guarantee.
type ExactlyOnceProducer struct {
	stream *Producer
}

// NewExactlyOnceProducer opens a stream with a stable producer ID of 1 to 256
// visible ASCII bytes. The placeholder "null" is reserved. ctx bounds startup.
//
// Use one ID per ordered source and route. This client rejects concurrent use
// of an ID, but callers must fence other clients and processes. After a failure,
// reopen with the same ID and replay from the first unconfirmed record in order.
// Restate may silently discard a late record below a committed offset.
func (c *Client) NewExactlyOnceProducer(ctx context.Context, producerID string, opts ProducerOptions) (*ExactlyOnceProducer, error) {
	if len(producerID) > 256 || !ValidID(producerID) {
		return nil, errors.New("invalid ingestion producer ID")
	}
	p, err := c.newProducer(ctx, producerID, opts)
	if err != nil {
		return nil, err
	}
	return &ExactlyOnceProducer{stream: p}, nil
}

// Send admits an invocation at its original source offset. Offsets can start
// at zero and have gaps. Submit in source order, since a concurrent call can
// advance the stream first. IdempotencyKey is optional. ctx bounds admission.
func (p *ExactlyOnceProducer) Send(ctx context.Context, offset uint64, inv Invocation) (*Ack, error) {
	ack, _, err := p.stream.submit(ctx, offset, inv, true)
	return ack, err
}

// TrySend attempts admission without waiting. On ErrBackpressure, wait for
// the returned channel and retry the same record before advancing.
func (p *ExactlyOnceProducer) TrySend(offset uint64, inv Invocation) (*Ack, <-chan struct{}, error) {
	return p.stream.submit(context.Background(), offset, inv, false)
}

// LastSent reports the highest offset admitted locally, including queued records.
// Use LastCommitted for checkpointing.
func (p *ExactlyOnceProducer) LastSent() (uint64, bool) {
	p.stream.mu.Lock()
	defer p.stream.mu.Unlock()
	return p.stream.lastAdmitted, p.stream.hasAdmitted
}

// LastCommitted reports the highest offset confirmed on this stream, if any.
func (p *ExactlyOnceProducer) LastCommitted() (uint64, bool) {
	return p.stream.LastCommitted()
}

// Flush waits for the admitted prefix and returns the latest confirmed offset,
// including on timeout. The boolean distinguishes zero from no confirmation.
func (p *ExactlyOnceProducer) Flush(ctx context.Context) (uint64, bool, error) {
	return p.stream.Flush(ctx)
}

// Close drains the stream and checks the final server status. A timeout aborts it.
func (p *ExactlyOnceProducer) Close(ctx context.Context) error { return p.stream.Close(ctx) }

// Abort cancels the stream. Replay unconfirmed records with their original offsets.
func (p *ExactlyOnceProducer) Abort() { p.stream.Abort() }

// Done closes when the stream becomes terminal.
func (p *ExactlyOnceProducer) Done() <-chan struct{} { return p.stream.Done() }

// Err reports the terminal error, or nil while active or after a clean close.
func (p *ExactlyOnceProducer) Err() error { return p.stream.Err() }
