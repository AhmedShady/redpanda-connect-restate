package grpcingest

import (
	"context"
	"errors"
	"hash/fnv"
	"sync/atomic"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

// NewPool creates independent ingestion streams to the same endpoint. Each stream
// tracks its own credits, offsets and commits. Callers serialize dependent events.
func NewPool(cfg transport.Config, streams int) (transport.Sender, error) {
	if streams < 1 || streams > 8 {
		return nil, errors.New("grpc_streams must be between 1 and 8")
	}
	if streams == 1 {
		return New(cfg)
	}
	p := &pool{load: make([]atomic.Int64, streams)}
	for i := range streams {
		s, err := newSender(cfg, i)
		if err != nil {
			_ = p.Close()
			return nil, err
		}
		p.senders = append(p.senders, s)
	}
	return p, nil
}

type pool struct {
	senders []transport.Sender
	next    atomic.Uint64
	load    []atomic.Int64
}

func (p *pool) Send(ctx context.Context, inv ingest.Invocation) error {
	// Keep a keyed route on one stream across batches. The caller still
	// waits for each commit before submitting the next event for that key.
	n := len(p.senders)
	var index int
	if inv.Key != "" {
		h := fnv.New64a()
		_, _ = h.Write([]byte(inv.Key))
		index = int(h.Sum64() % uint64(n))
	} else {
		// Rotate ties, but avoid piling up behind a slow stream when
		// the destination has no key affinity.
		first := int((p.next.Add(1) - 1) % uint64(n))
		index = first
		best := p.load[index].Load()
		for i := 1; i < n && best > 0; i++ {
			candidate := (first + i) % n
			if load := p.load[candidate].Load(); load < best {
				index, best = candidate, load
			}
		}
	}
	p.load[index].Add(1)
	defer p.load[index].Add(-1)
	return p.senders[index].Send(ctx, inv)
}

func (p *pool) Close() error {
	var err error
	for _, s := range p.senders {
		err = errors.Join(err, s.Close())
	}
	return err
}

func (p *pool) Shutdown(ctx context.Context) error {
	var err error
	for _, s := range p.senders {
		err = errors.Join(err, transport.Shutdown(ctx, s))
	}
	return err
}
