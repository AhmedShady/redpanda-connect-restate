// Package transport defines the connector's blocking delivery contract.
package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/telemetry"
)

// Sender accepts concurrent calls. Send returns nil only after durable acceptance.
// Callers must supply a deadline and reuse the same invocation on an ambiguous retry.
type Sender interface {
	Send(context.Context, ingest.Invocation) error
	Close() error
}

// Config supplies an ingress origin and an optional bearer token source.
type Config struct {
	Endpoint       string
	TLS            *tls.Config
	TokenEnv       string
	TokenFile      string
	GRPCAdmission  string
	GRPCMaxPending int
	Telemetry      *telemetry.Telemetry
}

func (c Config) Validate() error {
	if c.TokenEnv != "" && c.TokenFile != "" {
		return errors.New("configure only one of token_env and token_file")
	}
	if (c.TokenEnv != "" || c.TokenFile != "") && !strings.HasPrefix(c.Endpoint, "https://") {
		return errors.New("authentication requires https")
	}
	return (ingest.ClientOptions{Endpoint: c.Endpoint, TLS: c.TLS}).Validate()
}

// Token reads the current credential without copying it into configuration errors.
func (c Config) Token() (string, error) {
	const limit = 8192
	var token string
	switch {
	case c.TokenFile != "":
		f, err := os.Open(c.TokenFile)
		if err != nil {
			return "", ingest.Transient(errors.New("cannot open token file"))
		}
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, limit+1))
		if err != nil {
			return "", ingest.Transient(errors.New("cannot read token file"))
		}
		if len(b) > limit {
			return "", errors.New("token too long")
		}
		token = strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	case c.TokenEnv != "":
		token = os.Getenv(c.TokenEnv)
	default:
		return "", nil
	}
	if len(token) == 0 || len(token) > limit || strings.IndexFunc(token, func(r rune) bool { return r < 0x21 || r > 0x7e }) >= 0 {
		err := errors.New("missing or invalid bearer token")
		if c.TokenFile != "" {
			// A non-atomic rotation may briefly expose an incomplete file.
			err = ingest.Transient(err)
		}
		return "", err
	}
	return token, nil
}

// Shutdown drains senders that support graceful shutdown.
func Shutdown(ctx context.Context, s Sender) error {
	if graceful, ok := s.(interface{ Shutdown(context.Context) error }); ok {
		return graceful.Shutdown(ctx)
	}
	return s.Close()
}
