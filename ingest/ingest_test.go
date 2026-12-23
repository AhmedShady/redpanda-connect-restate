package ingest

import (
	"errors"
	"strings"
	"testing"
)

func TestTransient(t *testing.T) {
	if Transient(nil) != nil || IsTransient(nil) || IsTransient(ErrClosed) {
		t.Fatal("unexpected transient result")
	}
	cause := errors.New("test")
	wrapped := Transient(cause)
	if !IsTransient(wrapped) || !errors.Is(wrapped, cause) {
		t.Fatal("lost retry marker or cause")
	}
}

func TestTraceHeaderValidation(t *testing.T) {
	inv := Invocation{Service: "Orders", Handler: "ingest", ContentType: "application/json", IdempotencyKey: "orders/1"}
	for _, invalid := range []string{"trace\r\nvalue", "\x00", "\xff", strings.Repeat("x", 513)} {
		inv.TraceParent, inv.TraceState = invalid, ""
		if inv.Validate() == nil {
			t.Fatal("invalid traceparent accepted")
		}
		inv.TraceParent, inv.TraceState = "", invalid
		if inv.Validate() == nil {
			t.Fatal("invalid tracestate accepted")
		}
	}
}
