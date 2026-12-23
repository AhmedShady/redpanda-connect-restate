package httpingest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

const accepted = `{"status":"Accepted","invocationId":"inv_sensitive","executionTime":"2026-12-19T00:00:00Z"}`

func testInvocation() ingest.Invocation {
	return ingest.Invocation{
		Service:        "Orders",
		Handler:        "ingest",
		IdempotencyKey: "event-42-sensitive",
		ContentType:    "application/json",
		Payload:        []byte(`{"id":42}`),
	}
}

func newTestSender(t *testing.T, cfg transport.Config) transport.Sender {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func send(s transport.Sender, inv ingest.Invocation) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.Send(ctx, inv)
}

func TestRequestAndConnectionReuse(t *testing.T) {
	type request struct {
		method, path, key, contentType, accept, payload, remoteAddr string
		readErr                                                     error
	}
	requests := make(chan request, 3)
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		requests <- request{
			r.Method, r.RequestURI, r.Header.Get("Idempotency-Key"), r.Header.Get("Content-Type"),
			r.Header.Get("Accept"), string(body), r.RemoteAddr, err,
		}
		w.WriteHeader(http.StatusAccepted)
		if attempts.Add(1) == 1 {
			fmt.Fprint(w, accepted)
		} else {
			fmt.Fprint(w, `{"status":"PreviouslyAccepted","invocationId":"inv_sensitive"}`)
		}
	}))
	t.Cleanup(server.Close)
	s := newTestSender(t, transport.Config{Endpoint: server.URL})
	inv := testInvocation()

	var firstAddr string
	for i, tc := range []struct {
		path, key, contentType string
		payload                []byte
	}{
		{"/Orders/ingest/send", "", "application/json", inv.Payload},
		{"/Orders/caf%C3%A9%2F100%25%20%3F%23/ingest/send", "café/100% ?#", "application/json", nil},
		{"/Orders/ingest/send", "", "application/x-custom; version=1", []byte{0xff, 0x00, 0x0a}},
	} {
		inv.Key, inv.ContentType, inv.Payload = tc.key, tc.contentType, tc.payload
		if err := send(s, inv); err != nil {
			t.Fatal(err)
		}
		got := <-requests
		if got.method != http.MethodPost || got.path != tc.path {
			t.Errorf("request = %s %s, want POST %s", got.method, got.path, tc.path)
		}
		if got.key != inv.IdempotencyKey || got.contentType != inv.ContentType || got.accept != "application/json" {
			t.Errorf("invalid headers on request %d", i+1)
		}
		if got.readErr != nil || got.payload != string(inv.Payload) {
			t.Errorf("invalid body on request %d: %q, %v", i+1, got.payload, got.readErr)
		}
		if i == 0 {
			firstAddr = got.remoteAddr
		} else if got.remoteAddr != firstAddr {
			t.Error("sender did not reuse its HTTP connection")
		}
	}
}

func TestConnectionReuseAfterRejection(t *testing.T) {
	peers := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peers <- r.RemoteAddr
		http.Error(w, "busy", http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	s := newTestSender(t, transport.Config{Endpoint: server.URL})
	for range 2 {
		if err := send(s, testInvocation()); !ingest.IsTransient(err) {
			t.Fatalf("expected a retryable rejection, got %v", err)
		}
	}
	if len(peers) != 2 {
		t.Fatalf("expected two requests, got %d", len(peers))
	}
	if first, second := <-peers, <-peers; first != second {
		t.Errorf("connection changed after a small HTTP error response: %s to %s", first, second)
	}
}

func TestAcknowledgementAndStatusClassification(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		transient bool
	}{
		{"unexpected-success", http.StatusOK, accepted, false},
		{"missing-route", http.StatusNotFound, "route-sensitive", false},
		{"unauthorized", http.StatusUnauthorized, "credentials-sensitive", false},
		{"forbidden", http.StatusForbidden, "", false},
		{"bad-request", http.StatusBadRequest, "", false},
		{"request-timeout", http.StatusRequestTimeout, "", true},
		{"too-many-requests", http.StatusTooManyRequests, "", true},
		{"server-error", http.StatusInternalServerError, "", true},
		{"gateway-timeout", http.StatusGatewayTimeout, "", true},
		{"empty-acknowledgement", http.StatusAccepted, `{}`, true},
		{"missing-status", http.StatusAccepted, `{"invocationId":"inv_sensitive"}`, true},
		{"unknown-status", http.StatusAccepted, `{"status":"Failed","invocationId":"inv_sensitive"}`, true},
		{"missing-id", http.StatusAccepted, `{"status":"Accepted"}`, true},
		{"empty-id", http.StatusAccepted, `{"status":"Accepted","invocationId":" "}`, true},
		{"invalid-json", http.StatusAccepted, "{", true},
		{"extra-json", http.StatusAccepted, accepted + "{}", true},
		{"oversized", http.StatusAccepted, accepted + strings.Repeat(" ", maxAcknowledgementBytes), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			t.Cleanup(server.Close)
			s := newTestSender(t, transport.Config{Endpoint: server.URL})
			inv := testInvocation()
			err := send(s, inv)
			if err == nil || ingest.IsTransient(err) != tc.transient {
				t.Fatalf("expected failure with transient=%t, got %v", tc.transient, err)
			}
			for _, sensitive := range []string{"sensitive", server.URL, inv.IdempotencyKey, string(inv.Payload)} {
				if strings.Contains(err.Error(), sensitive) {
					t.Errorf("error includes request or response data: %v", err)
				}
			}
		})
	}
}

func TestAdvertisedOversizedAcknowledgement(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(maxAcknowledgementBytes+1))
		w.WriteHeader(http.StatusAccepted)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	s := newTestSender(t, transport.Config{Endpoint: server.URL})
	if err := send(s, testInvocation()); !ingest.IsTransient(err) || err.Error() != "oversized HTTP acknowledgement" {
		t.Fatalf("expected oversized acknowledgement error, got %v", err)
	}
}

func TestDroppedResponseIsNotReplayed(t *testing.T) {
	for _, payload := range [][]byte{nil, []byte("payload-sensitive")} {
		t.Run(fmt.Sprintf("%d-bytes", len(payload)), func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				if requests.Add(1) == 2 {
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					conn.Close()
					return
				}
				w.WriteHeader(http.StatusAccepted)
				fmt.Fprint(w, accepted)
			}))
			t.Cleanup(server.Close)
			s := newTestSender(t, transport.Config{Endpoint: server.URL})
			inv := testInvocation()
			inv.Payload = payload
			if err := send(s, inv); err != nil {
				t.Fatal(err)
			}
			if err := send(s, inv); !ingest.IsTransient(err) {
				t.Fatalf("expected transient error, got %v", err)
			}
			if got := requests.Load(); got != 2 {
				t.Fatalf("server got %d requests, want 2", got)
			}
		})
	}
}

func TestIncompleteAcknowledgement(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1024")
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, accepted)
	}))
	t.Cleanup(server.Close)
	s := newTestSender(t, transport.Config{Endpoint: server.URL})
	if err := send(s, testInvocation()); !ingest.IsTransient(err) {
		t.Fatalf("expected transient error, got %v", err)
	}
}

func TestTLSBearerRotationAndRedirect(t *testing.T) {
	targetCalls := atomic.Int32{}
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetCalls.Add(1)
	}))
	t.Cleanup(redirectTarget.Close)

	requests := make(chan string, 2)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Header.Get("Authorization")
		http.Redirect(w, r, redirectTarget.URL, http.StatusTemporaryRedirect)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	const tokenEnv = "RESTATE_HTTP_TEST_TOKEN"
	t.Setenv(tokenEnv, "first-sensitive")
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	s := newTestSender(t, transport.Config{Endpoint: server.URL, TLS: &tls.Config{RootCAs: roots}, TokenEnv: tokenEnv})
	for _, token := range []string{"first-sensitive", "second-sensitive"} {
		t.Setenv(tokenEnv, token)
		err := send(s, testInvocation())
		if err == nil || ingest.IsTransient(err) || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), redirectTarget.URL) {
			t.Fatalf("expected permanent, redacted redirect error, got %v", err)
		}
		select {
		case got := <-requests:
			if got != "Bearer "+token {
				t.Error("request used the wrong credential")
			}
		default:
			t.Fatal("server did not receive request")
		}
	}
	if got := targetCalls.Load(); got != 0 {
		t.Fatalf("followed redirect %d times", got)
	}

	untrusted := newTestSender(t, transport.Config{Endpoint: server.URL})
	if err := send(untrusted, testInvocation()); err == nil || ingest.IsTransient(err) || strings.Contains(err.Error(), server.URL) {
		t.Fatalf("expected permanent, redacted TLS error, got %v", err)
	}
}

func TestCancellationAndClose(t *testing.T) {
	for _, closeSender := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%t", closeSender), func(t *testing.T) {
			entered := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusAccepted)
				w.(http.Flusher).Flush()
				close(entered)
				<-r.Context().Done()
			}))
			t.Cleanup(server.Close)
			s := newTestSender(t, transport.Config{Endpoint: server.URL})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- s.Send(ctx, testInvocation()) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("request did not arrive")
			}

			wantErr := context.Canceled
			if closeSender {
				wantErr = ingest.ErrClosed
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
			select {
			case err := <-result:
				if !errors.Is(err, wantErr) || ingest.IsTransient(err) {
					t.Fatalf("expected permanent %v, got %v", wantErr, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("send did not stop")
			}
			if closeSender {
				if err := send(s, testInvocation()); !errors.Is(err, ingest.ErrClosed) {
					t.Fatalf("expected ErrClosed, got %v", err)
				}
			}
		})
	}
}

func TestConcurrentSends(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, accepted)
	}))
	t.Cleanup(server.Close)
	s := newTestSender(t, transport.Config{Endpoint: server.URL})
	var pending sync.WaitGroup
	for range 24 {
		pending.Go(func() {
			if err := send(s, testInvocation()); err != nil {
				t.Error(err)
			}
		})
	}
	pending.Wait()
}

func TestValidationAndExpiredDeadline(t *testing.T) {
	if s, err := New(transport.Config{Endpoint: "http://user:secret@example.invalid"}); s != nil || err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("expected a redacted configuration error, got %v", err)
	}
	s := newTestSender(t, transport.Config{Endpoint: "http://127.0.0.1:1"})
	bad := testInvocation()
	bad.Key = "../\n"
	if err := send(s, bad); err == nil || ingest.IsTransient(err) {
		t.Fatalf("expected a permanent validation error, got %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if err := s.Send(ctx, testInvocation()); !errors.Is(err, context.DeadlineExceeded) || !ingest.IsTransient(err) {
		t.Fatalf("expected transient deadline error, got %v", err)
	}
}
