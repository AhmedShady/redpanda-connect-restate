package httpingest

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

const maxAcknowledgementBytes = 16 << 10

type sender struct {
	config    transport.Config
	endpoint  url.URL
	transport *http.Transport
	lifetime  context.Context
	cancel    context.CancelFunc
}

// New creates a sender that reuses connections to a Restate HTTP ingress.
func New(cfg transport.Config) (transport.Sender, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	endpoint, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return nil, errors.New("invalid Restate HTTP endpoint")
	}

	var tlsConfig *tls.Config
	if cfg.TLS != nil {
		tlsConfig = cfg.TLS.Clone()
	}
	lifetime, cancel := context.WithCancel(context.Background())
	dialer := net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return &sender{
		config:   cfg,
		endpoint: *endpoint,
		transport: &http.Transport{
			DialContext:            dialer.DialContext,
			TLSClientConfig:        tlsConfig,
			TLSHandshakeTimeout:    10 * time.Second,
			ForceAttemptHTTP2:      true,
			MaxIdleConnsPerHost:    1024,
			IdleConnTimeout:        90 * time.Second,
			MaxResponseHeaderBytes: 64 << 10,
			DisableCompression:     true,
		},
		lifetime: lifetime,
		cancel:   cancel,
	}, nil
}

func (s *sender) Send(ctx context.Context, inv ingest.Invocation) error {
	if err := s.contextError(ctx); err != nil {
		return err
	}
	if err := inv.Validate(); err != nil {
		return err
	}
	token, err := s.config.Token()
	if err != nil {
		return err
	}

	requestCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.lifetime, cancel)
	defer cancel()
	defer stop()
	if err := s.contextError(ctx); err != nil {
		return err
	}

	destination := invocationURL(s.endpoint, inv)
	// A non-rewindable body keeps net/http from replaying the POST after an
	// ambiguous connection failure, even when an Idempotency-Key is present.
	req := (&http.Request{
		Method: http.MethodPost,
		URL:    &destination,
		Header: http.Header{
			"Accept":          {"application/json"},
			"Content-Type":    {inv.ContentType},
			"Idempotency-Key": {inv.IdempotencyKey},
		},
		Body:          io.NopCloser(bytes.NewReader(inv.Payload)),
		ContentLength: int64(len(inv.Payload)),
	}).WithContext(requestCtx)
	s.config.Telemetry.Inject(ctx, req.Header.Set)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	res, err := s.transport.RoundTrip(req)
	if err != nil {
		if ctxErr := s.contextError(ctx); ctxErr != nil {
			return ctxErr
		}
		var certErr *tls.CertificateVerificationError
		var recordErr tls.RecordHeaderError
		if errors.As(err, &certErr) || errors.As(err, &recordErr) {
			return errors.New("failed TLS verification for HTTP ingress")
		}
		return ingest.Transient(errors.New("failed to send HTTP request"))
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusAccepted {
		// Reuse the connection on small error responses without reading an
		// unbounded error body or including it in the returned error.
		if res.ContentLength > 0 && res.ContentLength <= maxAcknowledgementBytes {
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxAcknowledgementBytes+1))
		}
		err := fmt.Errorf("HTTP ingress returned status %d", res.StatusCode)
		if res.StatusCode == http.StatusRequestTimeout || res.StatusCode == http.StatusTooManyRequests || res.StatusCode >= 500 && res.StatusCode <= 599 {
			return ingest.Transient(err)
		}
		return err
	}

	if res.ContentLength > maxAcknowledgementBytes {
		return ingest.Transient(errors.New("oversized HTTP acknowledgement"))
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxAcknowledgementBytes+1))
	if err != nil {
		if ctxErr := s.contextError(ctx); ctxErr != nil {
			return ctxErr
		}
		return ingest.Transient(errors.New("could not read Restate HTTP acknowledgement"))
	}
	if len(data) > maxAcknowledgementBytes {
		return ingest.Transient(errors.New("oversized HTTP acknowledgement"))
	}
	var ack struct {
		Status       string `json:"status"`
		InvocationID string `json:"invocationId"`
	}
	if err := json.Unmarshal(data, &ack); err != nil ||
		(ack.Status != "Accepted" && ack.Status != "PreviouslyAccepted") ||
		strings.TrimSpace(ack.InvocationID) == "" {
		return ingest.Transient(errors.New("invalid Restate HTTP acknowledgement"))
	}
	if ack.Status == "PreviouslyAccepted" {
		s.config.Telemetry.HTTPDuplicateAccept()
	}
	return nil
}

func (s *sender) contextError(ctx context.Context) error {
	if s.lifetime.Err() != nil {
		return ingest.ErrClosed
	}
	err := ctx.Err()
	if err == context.DeadlineExceeded {
		return ingest.Transient(err)
	}
	return err
}

func (s *sender) Close() error {
	s.cancel()
	s.transport.CloseIdleConnections()
	return nil
}

func invocationURL(endpoint url.URL, inv ingest.Invocation) url.URL {
	// Service and handler names have already been validated as path-safe ASCII.
	if inv.Key == "" {
		endpoint.Path = "/" + inv.Service + "/" + inv.Handler + "/send"
		return endpoint
	}
	endpoint.Path = "/" + inv.Service + "/" + inv.Key + "/" + inv.Handler + "/send"
	if key := url.PathEscape(inv.Key); key != inv.Key {
		endpoint.RawPath = "/" + inv.Service + "/" + key + "/" + inv.Handler + "/send"
	}
	return endpoint
}
