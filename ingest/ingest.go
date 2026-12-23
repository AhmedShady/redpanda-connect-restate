// Package ingest sends asynchronous invocations over Restate's streaming gRPC ingestion API.
//
// The API is experimental and may change before v1. Use [Client.NewProducer]
// with stable idempotency keys or [Client.NewExactlyOnceProducer] with a
// single ordered, replayable source. A successful [Ack.Wait] confirms durable
// acceptance, including a deduplicated replay. Track handler completion and
// external effects separately. Callers own checkpointing and replay.
package ingest

import (
	"errors"
	"mime"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Invocation targets a service or a keyed object handler.
type Invocation struct {
	Service, Handler, Key   string
	IdempotencyKey          string
	ContentType             string
	TraceParent, TraceState string
	Payload                 []byte
}

var routeName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$`)

// Validate checks an invocation that requires an idempotency key.
func (i Invocation) Validate() error {
	return i.validate(false)
}

func (i Invocation) validate(optionalKey bool) error {
	if (!optionalKey || i.IdempotencyKey != "") && !ValidID(i.IdempotencyKey) {
		return errors.New("invalid idempotency key")
	}
	for _, value := range []string{i.TraceParent, i.TraceState} {
		if len(value) > 512 || strings.IndexFunc(value, func(r rune) bool { return r < ' ' || r > '~' }) >= 0 {
			return errors.New("invalid trace header")
		}
	}
	return i.ValidateRoute()
}

// ValidateRoute checks the destination and media type independently of the event.
func (i Invocation) ValidateRoute() error {
	if !routeName.MatchString(i.Service) || !routeName.MatchString(i.Handler) {
		return errors.New("invalid service or handler name")
	}
	if len(i.Key) > 1024 || i.Key == "." || i.Key == ".." || !utf8.ValidString(i.Key) || strings.IndexFunc(i.Key, unicode.IsControl) >= 0 {
		return errors.New("invalid object key")
	}
	if len(i.ContentType) > 255 || !utf8.ValidString(i.ContentType) || strings.IndexFunc(i.ContentType, unicode.IsControl) >= 0 {
		return errors.New("invalid content type")
	}
	if _, _, err := mime.ParseMediaType(i.ContentType); err != nil {
		return errors.New("invalid content type")
	}
	return nil
}

// ValidID restricts identities to visible ASCII so both transports send identical bytes.
func ValidID(s string) bool {
	if len(s) == 0 || len(s) > 1024 || strings.EqualFold(s, "null") {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// ErrClosed indicates a send on a closed transport.
var ErrClosed = errors.New("ingest sender closed")

type transient struct{ error }

func (e transient) Unwrap() error { return e.error }

// Transient marks failures that are safe to retry with the same event identity.
func Transient(err error) error {
	if err == nil {
		return nil
	}
	return transient{err}
}

// IsTransient reports whether a transport marked err as retryable.
func IsTransient(err error) bool {
	var t transient
	return errors.As(err, &t)
}
