package ingest

import "context"

// Ack reports the durable outcome of one admitted invocation.
type Ack struct {
	offset uint64
	done   chan struct{}
	err    error
}

// Offset returns the stream-local offset or the source offset supplied to
// an ExactlyOnceProducer.
func (a *Ack) Offset() uint64 { return a.offset }

// Done closes on commit or terminal failure.
func (a *Ack) Done() <-chan struct{} { return a.done }

// Err returns the terminal error after Done closes, or nil while pending.
func (a *Ack) Err() error {
	select {
	case <-a.done:
		return a.err
	default:
		return nil
	}
}

// Wait waits for durable acceptance, including a deduplicated replay.
// Canceling the wait leaves the pending invocation and its acknowledgement intact.
func (a *Ack) Wait(ctx context.Context) error {
	select {
	case <-a.done:
		return a.err
	case <-ctx.Done():
		select {
		case <-a.done:
			return a.err
		default:
			return ctx.Err()
		}
	}
}
