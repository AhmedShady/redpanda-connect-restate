package ingest

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"

	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

// ClientOptions configures a single ingress origin.
type ClientOptions struct {
	Endpoint string
	TLS      *tls.Config
	// Integration identifies the caller in the start frame, up to 64 bytes.
	Integration string
	// Keepalive sets the ping interval for idle streams. Zero disables pings.
	// Choose an interval allowed by the server's keepalive policy.
	Keepalive time.Duration
}

// Validate restricts plaintext to local development and forbids URL credentials.
func (c ClientOptions) Validate() error {
	if c.Keepalive < 0 {
		return errors.New("invalid keepalive interval")
	}
	if len(c.Integration) > 64 || (c.Integration != "" && !ValidID(c.Integration)) {
		return errors.New("invalid integration name")
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || strings.ContainsAny(c.Endpoint, "?#%") || strings.HasSuffix(u.Host, ":") {
		return errors.New("endpoint must be an HTTP(S) origin without credentials, path, query or fragment")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.ParseUint(p, 10, 16); err != nil || n == 0 {
			return errors.New("invalid endpoint port")
		}
	}
	switch u.Scheme {
	case "https":
		if c.TLS != nil && c.TLS.InsecureSkipVerify {
			return errors.New("TLS certificate verification is required")
		}
	case "http":
		addr, _ := netip.ParseAddr(u.Hostname())
		if !addr.IsLoopback() {
			return errors.New("plaintext HTTP is restricted to loopback IP literals. For local development, use http://127.0.0.1:8080 or http://[::1]:8080. Use HTTPS for other hosts")
		}
		if c.TLS != nil {
			return errors.New("TLS and authentication require https")
		}
	default:
		return errors.New("endpoint scheme must be http or https")
	}
	return nil
}

// Client owns the connection shared by its independent producers.
type Client struct {
	conn        *grpc.ClientConn
	rpc         pb.IngestionSvcClient
	invalidTLS  *atomic.Bool
	secure      bool
	integration string
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	producerIDs map[string]struct{}
	active      sync.WaitGroup
	closeOnce   sync.Once
	closeErr    error
}

// NewClient creates a client. Opening the first producer connects to the server.
func NewClient(cfg ClientOptions) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	u, _ := url.Parse(cfg.Endpoint)
	port := u.Port()
	creds := insecure.NewCredentials()
	var invalidTLS *atomic.Bool
	if u.Scheme == "https" {
		if port == "" {
			port = "443"
		}
		tlsConfig := cfg.TLS
		if tlsConfig == nil {
			tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		invalidTLS = &atomic.Bool{}
		creds = &verifiedCredentials{TransportCredentials: credentials.NewTLS(tlsConfig), invalidTLS: invalidTLS}
	} else if port == "" {
		port = "80"
	}
	host := net.JoinHostPort(u.Hostname(), port)
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithNoProxy(),
		grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxRetryRPCBufferSize(0)),
	}
	if cfg.Keepalive > 0 {
		opts = append(opts, grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: cfg.Keepalive}))
	}
	conn, err := grpc.NewClient("passthrough:///"+host, opts...)
	if err != nil {
		return nil, errors.New("cannot create gRPC ingestion client")
	}
	if cfg.Integration == "" {
		cfg.Integration = "restate-ingest-go/dev"
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		conn: conn, rpc: pb.NewIngestionSvcClient(conn), invalidTLS: invalidTLS,
		ctx: ctx, cancel: cancel, secure: u.Scheme == "https", integration: cfg.Integration,
	}, nil
}

// NewProducer opens one stream. ctx bounds startup. The producer then lives
// until Close, Abort, a terminal stream error or the client shutting down.
func (c *Client) NewProducer(ctx context.Context, opts ProducerOptions) (*Producer, error) {
	return c.newProducer(ctx, "", opts)
}

func (c *Client) newProducer(ctx context.Context, producerID string, opts ProducerOptions) (*Producer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := opts.validate(c.secure); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.ctx.Err() != nil {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	start := &pb.IngestionStart{Integration: c.integration}
	if producerID != "" {
		if _, exists := c.producerIDs[producerID]; exists {
			c.mu.Unlock()
			return nil, ErrProducerInUse
		}
		if c.producerIDs == nil {
			c.producerIDs = make(map[string]struct{})
		}
		c.producerIDs[producerID] = struct{}{}
		start.ProducerId = producerID
		start.DeduplicationMode = pb.DeduplicationMode_OFFSET_BASED
	}
	// Keep the counter positive until both stream workers have been added.
	c.active.Add(1)
	c.mu.Unlock()
	defer c.active.Done()

	streamCtx, cancel := context.WithCancel(c.ctx)
	stop := context.AfterFunc(ctx, cancel)
	if opts.BearerToken != "" {
		streamCtx = metadata.AppendToOutgoingContext(streamCtx, "authorization", "Bearer "+opts.BearerToken)
		opts.BearerToken = ""
	}
	rpc, err := c.rpc.Ingest(streamCtx)
	if err == nil {
		err = rpc.Send(&pb.IngestionRequest{Kind: &pb.IngestionRequest_Start{Start: start}})
		if errors.Is(err, io.EOF) {
			// Recv carries the actual status when the peer rejects startup.
			if _, recvErr := rpc.Recv(); recvErr != nil {
				err = recvErr
			}
		}
	}
	stop()
	if err != nil || ctx.Err() != nil || c.ctx.Err() != nil {
		cancel()
		c.releaseProducerID(producerID)
		if c.ctx.Err() != nil {
			return nil, ErrClosed
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, c.rpcError(err)
	}
	p := &Producer{
		client: c, producerID: producerID, opts: opts, rpc: rpc, cancel: cancel,
		credit: initialCredit, queueLimit: initialCredit, done: make(chan struct{}), work: make(chan struct{}, 1),
	}
	if opts.BufferByWindow && opts.OnQueueLimit != nil {
		opts.OnQueueLimit(initialCredit)
	}
	c.active.Go(p.write)
	c.active.Go(p.read)
	return p, nil
}

func (c *Client) releaseProducerID(id string) {
	if id != "" {
		c.mu.Lock()
		delete(c.producerIDs, id)
		c.mu.Unlock()
	}
}

// Close aborts any remaining producers. Close each producer first to flush it.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.cancel()
		c.mu.Unlock()
		if c.conn.Close() != nil {
			c.closeErr = errors.New("cannot close ingestion client")
		}
		c.active.Wait()
	})
	return c.closeErr
}
