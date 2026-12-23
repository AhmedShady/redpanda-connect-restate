// Package grpcingest adapts a single-use Restate producer to Connect's
// synchronous acknowledgement contract. It owns reconnects and token rotation.
package grpcingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

type sender struct {
	cfg      transport.Config
	index    int
	client   *ingest.Client
	slot     chan struct{}
	done     chan struct{}
	current  atomic.Pointer[session] // replaced only by the holder of slot
	once     sync.Once
	closeErr error
}

type session struct {
	producer   *ingest.Producer
	credential [sha256.Size]byte
	waiters    atomic.Int64
	retired    atomic.Bool
}

// The zero value means no commit. A commit at offset zero still identifies
// its session, and offsets on different sessions are never interchangeable.
type commitPosition struct {
	stream *session
	offset uint64
}

func (st *session) position() commitPosition {
	if st != nil {
		if last, ok := st.producer.LastCommitted(); ok {
			return commitPosition{st, last}
		}
	}
	return commitPosition{}
}

func New(cfg transport.Config) (transport.Sender, error) {
	return newSender(cfg, 0)
}

func newSender(cfg transport.Config, index int) (transport.Sender, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	client, err := ingest.NewClient(ingest.ClientOptions{
		Endpoint: cfg.Endpoint, TLS: cfg.TLS, Integration: "restate-connect/dev",
		Keepalive: 5 * time.Minute,
	})
	if err != nil {
		return nil, err
	}
	return &sender{cfg: cfg, index: index, client: client, slot: make(chan struct{}, 1), done: make(chan struct{})}, nil
}

func (s *sender) Send(ctx context.Context, inv ingest.Invocation) error {
	if len(inv.Payload) > ingest.DefaultMaxPayload {
		return errors.New("invocation exceeds the payload limit")
	}
	if s.cfg.Telemetry != nil {
		s.cfg.Telemetry.Inject(ctx, func(k, v string) {
			switch k {
			case "traceparent":
				inv.TraceParent = v
			case "tracestate":
				inv.TraceState = v
			}
		})
	}
	var started time.Time
	if t := s.cfg.Telemetry; t.MetricsAddress() != "" {
		t.GRPCStreamAttempt(s.index)
		started = time.Now()
	}
	// A caller queued behind a drain must count commits made while waiting
	// for the admission slot, even if little time remains once it gets it.
	before := s.current.Load().position()
	select {
	case s.slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ingest.ErrClosed
	}
	st, ack, err := s.admit(ctx, inv, before)
	<-s.slot
	if err != nil {
		return err
	}
	if !started.IsZero() {
		s.cfg.Telemetry.ObserveAdmission(time.Since(started))
	}
	err = ack.Wait(ctx)
	remaining := st.waiters.Add(-1)
	if err == nil {
		return nil
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		// A timeout on a stalled stream must allow a fresh attempt. Leave
		// a progressing stream alone. Sibling cancellation is not evidence
		// of a stall, and the stream can carry unrelated batches.
		if remaining == 0 || st.position() == before {
			st.retire()
		}
		return ctx.Err()
	}
	return err
}

func (st *session) retire() {
	st.retired.Store(true)
	st.producer.Abort()
}

// Only admission is serialized. Other callers may be awaiting commits.
func (s *sender) admit(ctx context.Context, inv ingest.Invocation, before commitPosition) (*session, *ingest.Ack, error) {
	select {
	case <-s.done:
		return nil, nil, ingest.ErrClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	token, err := s.cfg.Token()
	if err != nil {
		return nil, nil, err
	}
	hash := sha256.Sum256([]byte(token))
	st := s.current.Load()
	if st != nil {
		select {
		case <-st.producer.Done():
			st = nil
		default:
		}
	}
	if st != nil && hash != st.credential {
		// Authorization applies to the entire stream. Give earlier
		// submissions a chance to commit before switching credentials.
		if _, _, err := st.producer.Flush(ctx); err != nil && ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && st.position() == before {
				// The next retry can reopen the stalled stream with the new token.
				st.retire()
			}
			return nil, nil, ctx.Err()
		}
		st.retire()
		st = nil
	}
	if st == nil {
		opts := ingest.ProducerOptions{
			MaxPending:     s.cfg.GRPCMaxPending,
			BearerToken:    token,
			WaitForCredit:  s.cfg.GRPCAdmission == "" || s.cfg.GRPCAdmission == "credit",
			BufferByWindow: s.cfg.GRPCAdmission == "windowed",
		}
		if t := s.cfg.Telemetry; t.MetricsAddress() != "" {
			opts.OnCommit = t.ObserveCommitLatency
			opts.OnStall = t.GRPCStall
			opts.OnQueue = t.ObserveQueue
			opts.OnWrite = t.ObserveWrite
			opts.OnAck = t.ObserveAck
			opts.OnQueueLimit = func(limit int64) { t.SetQueueLimit(s.index, limit) }
		}
		p, err := s.client.NewProducer(ctx, opts)
		if err != nil {
			return nil, nil, err
		}
		st = &session{producer: p, credential: hash}
		s.current.Store(st)
	}
	ack, err := st.producer.Send(ctx, inv)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && st.position() == before {
			st.retire()
		}
		if errors.Is(err, ingest.ErrClosed) && st.retired.Load() {
			err = ingest.Transient(errors.New("ingestion stream retired before admission"))
		}
		return nil, nil, err
	}
	st.waiters.Add(1)
	return st, ack, nil
}

// Close aborts blocked sends. Shutdown is used for bounded graceful draining.
func (s *sender) Close() error                       { return s.shutdown(context.Background(), false) }
func (s *sender) Shutdown(ctx context.Context) error { return s.shutdown(ctx, true) }

func (s *sender) shutdown(ctx context.Context, drain bool) error {
	s.once.Do(func() {
		close(s.done)
		if drain {
			select {
			case s.slot <- struct{}{}:
				if st := s.current.Load(); st != nil {
					s.closeErr = st.producer.Close(ctx)
				}
				<-s.slot
			case <-ctx.Done():
				s.closeErr = ctx.Err()
			}
		}
		s.closeErr = errors.Join(s.closeErr, s.client.Close())
	})
	return s.closeErr
}
