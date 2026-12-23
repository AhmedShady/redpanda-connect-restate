package grpcingest

import (
	"errors"
	"testing"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

func TestPoolIsolatesCommitsAndFailures(t *testing.T) {
	svc, addr := listen(t)
	cfg := transport.Config{Endpoint: "http://" + addr}
	for _, n := range []int{-1, 0, 9} {
		if _, err := NewPool(cfg, n); err == nil {
			t.Fatalf("accepted %d streams", n)
		}
	}
	s, err := NewPool(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first := send(t, s, event("first"))
	a := nextStream(t, svc)
	invocation(t, a, 0, event("first"))
	second := send(t, s, event("second"))
	b := nextStream(t, svc)
	invocation(t, b, 0, event("second"))
	success(t, b, 0, second)
	mustWait(t, first)
	a.end <- errors.New("connection lost")
	if err := take(t, first); !ingest.IsTransient(err) {
		t.Fatalf("failed stream: %v", err)
	}
	retry := send(t, s, event("first"))
	c := nextStream(t, svc)
	invocation(t, c, 0, event("first"))
	third := send(t, s, event("third"))
	invocation(t, b, 1, event("third"))
	success(t, c, 0, retry)
	mustWait(t, third)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := take(t, third); !errors.Is(err, ingest.ErrClosed) {
		t.Fatalf("pending send on close: %v", err)
	}
	if err := s.Send(t.Context(), event("later")); !errors.Is(err, ingest.ErrClosed) {
		t.Fatalf("pool send after close: %v", err)
	}
}

func TestPoolKeepsKeyOnOneStream(t *testing.T) {
	svc, addr := listen(t)
	s, err := NewPool(transport.Config{Endpoint: "http://" + addr}, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	inv := event("first")
	inv.Key = "tenant-a"
	first := send(t, s, inv)
	stream := nextStream(t, svc)
	invocation(t, stream, 0, inv)
	success(t, stream, 0, first)
	inv.IdempotencyKey = "second"
	second := send(t, s, inv)
	invocation(t, stream, 1, inv)
	success(t, stream, 1, second)
}

func TestUnkeyedTrafficAvoidsBusyStream(t *testing.T) {
	svc, addr := listen(t)
	s, err := NewPool(transport.Config{Endpoint: "http://" + addr}, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first := send(t, s, event("slow"))
	a := nextStream(t, svc)
	invocation(t, a, 0, event("slow"))
	second := send(t, s, event("second"))
	b := nextStream(t, svc)
	invocation(t, b, 0, event("second"))
	success(t, b, 0, second)
	third := send(t, s, event("third"))
	invocation(t, b, 1, event("third"))
	success(t, b, 1, third)
	mustWait(t, first)
	success(t, a, 0, first)
}
