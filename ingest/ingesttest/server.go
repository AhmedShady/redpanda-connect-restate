// Package ingesttest provides a controllable ingestion service for testing
// applications against a real gRPC transport. Its API is experimental and
// may change before v1.
package ingesttest

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

// Stream is the server side of one producer connection.
type Stream struct{ rpc pb.IngestionSvc_IngestServer }

// Request contains the start frame or an invocation received from a producer.
type Request struct {
	Start      *Start
	Invocation *Invocation
}

type Start struct {
	Integration         string
	OffsetDeduplication bool
}

// Invocation includes the encoded size charged against the wire window.
type Invocation struct {
	ingest.Invocation
	Offset    uint64
	WireBytes int
	HasKey    bool
}

// Response can commit an inclusive prefix along with a window update or error.
type Response struct {
	LastCommitted *uint64
	increment     uint32
	rejection     *pb.Error
}

func (s Stream) Context() context.Context { return s.rpc.Context() }

func (s Stream) Recv() (*Request, error) {
	req, err := s.rpc.Recv()
	if err != nil {
		return nil, err
	}
	if start := req.GetStart(); start != nil {
		return &Request{Start: &Start{
			Integration:         start.Integration,
			OffsetDeduplication: start.DeduplicationMode != pb.DeduplicationMode_DISABLED,
		}}, nil
	}
	inv := req.GetInvocation()
	if inv == nil {
		return &Request{}, nil
	}
	return &Request{Invocation: &Invocation{
		Invocation: ingest.Invocation{
			Service: inv.GetService(), Handler: inv.GetHandler(), Key: inv.GetKey(),
			ContentType: inv.AdditionalHeaders["content-type"], IdempotencyKey: inv.GetIdempotencyKey(),
			TraceParent: inv.GetTraceparent(), TraceState: inv.GetTracestate(), Payload: inv.Payload,
		},
		Offset: inv.Offset, WireBytes: proto.Size(inv), HasKey: inv.Key != nil,
	}}, nil
}

func (s Stream) Send(r *Response) error {
	msg := &pb.IngestionResponse{LastCommitted: r.LastCommitted}
	if r.rejection != nil {
		msg.Response = &pb.IngestionResponse_Error{Error: r.rejection}
	} else if r.increment > 0 {
		msg.Response = &pb.IngestionResponse_WindowUpdate{WindowUpdate: &pb.WindowUpdate{IncrementBytes: r.increment}}
	}
	return s.rpc.Send(msg)
}

type service struct {
	pb.UnimplementedIngestionSvcServer
	run func(Stream) error
}

func (s service) Ingest(rpc pb.IngestionSvc_IngestServer) error { return s.run(Stream{rpc: rpc}) }

// Register attaches an ingestion stream handler to an unstarted gRPC server.
func Register(server *grpc.Server, handler func(Stream) error) {
	pb.RegisterIngestionSvcServer(server, service{run: handler})
}

// Window grants the producer additional wire credit.
func Window(n uint32) *Response {
	return &Response{increment: n}
}

// Reject returns a terminal record-scoped rejection.
func Reject(offset uint64, retryable bool) *Response {
	kind := pb.ErrorKind_ERROR_KIND_NOT_FOUND
	if retryable {
		kind = pb.ErrorKind_ERROR_KIND_UNAVAILABLE
	}
	return &Response{rejection: &pb.Error{InvocationOffset: &offset, Kind: kind, Message: "private server detail"}}
}
