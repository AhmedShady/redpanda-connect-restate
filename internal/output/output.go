package output

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

type output struct {
	transport            string
	singleBatch          bool
	perKey               bool
	writing              atomic.Bool
	sharedSlots          chan struct{}
	replay               *replay
	concurrency          int
	sender               transport.Sender
	client               transport.Config
	route                ingest.Invocation
	namespace            string
	id, key, orderingKey lookup
	timeout              time.Duration
	retries              int
}

func (o *output) Connect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := o.client.Token()
	return err
}

func (o *output) Close(ctx context.Context) error {
	if o.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, o.timeout)
		defer cancel()
	}
	return errors.Join(transport.Shutdown(ctx, o.sender), o.client.Telemetry.Close(ctx))
}

func (o *output) invocation(msg *service.Message) (ingest.Invocation, error) {
	var empty ingest.Invocation
	if msg.GetError() != nil {
		return empty, errors.New("upstream processing failed")
	}
	data, err := msg.AsBytes()
	if err != nil {
		return empty, errors.New("could not read message payload")
	}
	if len(data) > ingest.DefaultMaxPayload {
		return empty, errors.New("payload exceeds 1 MiB")
	}
	id, ok := o.id(msg)
	if !ok || !ingest.ValidID(id) {
		return empty, errors.New("idempotency_key must resolve to a non-empty string of visible ASCII characters")
	}
	inv := o.route
	inv.Payload = data
	inv.IdempotencyKey = o.namespace + "/" + id
	if o.key != nil {
		key, ok := o.key(msg)
		if !ok || strings.TrimSpace(key) == "" || strings.EqualFold(key, "null") {
			return empty, errors.New("key must resolve to a non-empty string")
		}
		inv.Key = key
	}
	return inv, inv.Validate()
}

// The ordering group is local scheduling state. Only inv.Key is sent to Restate.
func (o *output) event(msg *service.Message) (event, error) {
	inv, err := o.invocation(msg)
	if err != nil {
		return event{}, err
	}
	e := event{inv: inv}
	if o.orderingKey != nil {
		group, ok := o.orderingKey(msg)
		if !ok || len(group) > 1024 || strings.TrimSpace(group) == "" || strings.EqualFold(group, "null") ||
			!utf8.ValidString(group) || strings.IndexFunc(group, unicode.IsControl) >= 0 {
			return event{}, errors.New("ordering_key must resolve to a non-empty string of at most 1024 bytes")
		}
		e.group = group
	} else if o.perKey {
		e.group = inv.Key
	}
	return e, nil
}

func (o *output) send(ctx context.Context, index int, msg *service.Message) error {
	e, err := o.event(msg)
	if err != nil {
		return err
	}
	if o.replay.contains(index, e) {
		o.client.Telemetry.ReplaySkip(o.transport)
		return nil
	}
	return o.deliver(ctx, msg, e.inv)
}

func failureClass(ctx context.Context, err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		if ctx.Err() == context.Canceled && !errors.Is(context.Cause(ctx), context.Canceled) {
			return "aborted"
		}
		return "canceled"
	case ingest.IsTransient(err):
		return "transient"
	default:
		return "permanent"
	}
}

func (o *output) deliver(ctx context.Context, msg *service.Message, inv ingest.Invocation) (result error) {
	t := o.client.Telemetry
	if t != nil {
		if b, _ := ctx.Value(batchTimingKey{}).(*batchTiming); b != nil {
			b.start()
			defer b.finish()
		}
		started := time.Now()
		t.AddPending(o.transport, 1)
		parent, _ := msg.MetaGet("traceparent")
		state, _ := msg.MetaGet("tracestate")
		var finish func(error)
		ctx, finish = t.Begin(ctx, o.transport, parent, state)
		defer func() {
			t.AddPending(o.transport, -1)
			t.ObserveDuration(o.transport, time.Since(started))
			if result == nil {
				t.DurableAccept(o.transport)
			}
			finish(result)
		}()
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			t.Retry(o.transport)
		}
		sendCtx, cancel := context.WithTimeout(ctx, o.timeout)
		err := o.sender.Send(sendCtx, inv)
		cancel()
		if err != nil && t != nil {
			t.SendFailure(o.transport, failureClass(ctx, err))
		}
		if err == nil || attempt >= o.retries || !(ingest.IsTransient(err) || errors.Is(err, context.DeadlineExceeded)) {
			return err
		}
		delay := min(100*time.Millisecond<<attempt, 5*time.Second)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
	}
}

func (o *output) WriteBatch(ctx context.Context, batch service.MessageBatch) (err error) {
	if o.singleBatch {
		if !o.writing.CompareAndSwap(false, true) {
			return failFrom(batch, 0, errors.New("unexpected concurrent write with max_in_flight set to 1"))
		}
		defer func() {
			if err == nil {
				o.replay = nil
			}
			o.writing.Store(false)
		}()
		if r := o.replay; r != nil && (r.size != len(batch) || time.Now().After(r.expires)) {
			o.replay = nil
		}
	}
	if o.sharedSlots != nil {
		return o.writeShared(ctx, batch)
	}
	if t := o.client.Telemetry; t.MetricsAddress() != "" && len(batch) > 0 {
		begin := time.Now()
		b := &batchTiming{capacity: min(o.concurrency, len(batch))}
		ctx = context.WithValue(ctx, batchTimingKey{}, b)
		defer func() {
			if err == nil && !b.lastStart.IsZero() {
				t.ObserveBatch(o.transport, time.Since(begin), b.changed.Sub(b.lastStart), b.idle/time.Duration(b.capacity))
			}
		}()
	}
	if o.concurrency > 1 && len(batch) > 1 {
		return o.writeConcurrent(ctx, batch)
	}
	for i, msg := range batch {
		if err := o.send(ctx, i, msg); err != nil {
			o.remember(batch, i, nil)
			return failFrom(batch, i, err)
		}
	}
	return nil
}

// The RPC bridge may replay the whole batch. The same identity must be used
// even for events that were already accepted beyond the first gap.
func failFrom(batch service.MessageBatch, start int, err error) error {
	failed := service.NewBatchError(batch, err)
	for i := start; i < len(batch); i++ {
		failed.Failed(i, err)
	}
	return failed
}
