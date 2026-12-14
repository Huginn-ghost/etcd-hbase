package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Keep only the latest bounded diagnostic bytes if the client retries repeatedly.
type boundedKeepAliveDiagnostics struct {
	mu   sync.Mutex
	data []byte
}

func (diagnostics *boundedKeepAliveDiagnostics) Write(value []byte) (int, error) {
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	diagnostics.data = append(diagnostics.data, value...)
	if len(diagnostics.data) > 2048 {
		diagnostics.data = append([]byte(nil), diagnostics.data[len(diagnostics.data)-2048:]...)
	}
	return len(value), nil
}

func (diagnostics *boundedKeepAliveDiagnostics) String() string {
	diagnostics.mu.Lock()
	defer diagnostics.mu.Unlock()
	return string(diagnostics.data)
}

// KeepAliveOnce can return EOF from Send before exposing the server's final status.
// Capture that status on failure without logging requests, responses, or status messages.
func traceKeepAliveStreamErrors(output io.Writer) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, connection *grpc.ClientConn,
		method string, streamer grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, connection, method, options...)
		if err != nil || method != "/etcdserverpb.Lease/LeaseKeepAlive" {
			return stream, err
		}
		return &diagnosticKeepAliveStream{ClientStream: stream, output: output}, nil
	}
}

type diagnosticKeepAliveStream struct {
	grpc.ClientStream
	output io.Writer
}

func (stream *diagnosticKeepAliveStream) SendMsg(message any) error {
	err := stream.ClientStream.SendMsg(message)
	if errors.Is(err, io.EOF) {
		var response etcdserverpb.LeaseKeepAliveResponse
		terminal := stream.ClientStream.RecvMsg(&response)
		_, _ = fmt.Fprintf(stream.output, "KeepAlive stream send EOF; terminal code=%s reason=%s\n",
			status.Code(terminal), keepAliveFailureReason(terminal))
	} else if err != nil {
		_, _ = fmt.Fprintf(stream.output, "KeepAlive stream send failed; code=%s\n", status.Code(err))
	}
	return err
}

func (stream *diagnosticKeepAliveStream) RecvMsg(message any) error {
	err := stream.ClientStream.RecvMsg(message)
	if err != nil {
		_, _ = fmt.Fprintf(stream.output, "KeepAlive stream receive failed; code=%s eof=%t reason=%s\n",
			status.Code(err), errors.Is(err, io.EOF), keepAliveFailureReason(err))
	}
	return err
}

// Only expose known fixed server descriptions; arbitrary backend messages remain private.
func keepAliveFailureReason(err error) string {
	switch status.Convert(err).Message() {
	case "runtime is draining":
		return "draining"
	case "runtime admission is unavailable":
		return "admission-unavailable"
	case "backend is unavailable":
		return "backend-unavailable"
	case "invocation result protection is unavailable":
		return "result-protection-unavailable"
	case "authentication endpoint is not ready":
		return "auth-not-ready"
	case "table-group data path is not ready":
		return "data-not-ready"
	case "lease time source is unavailable":
		return "lease-clock-unavailable"
	case "table-group data path is not ready (RECOVERY_UNAVAILABLE)":
		return "recovery-unavailable"
	case "table-group data path is not ready (OWNER_UNAVAILABLE)":
		return "owner-unavailable"
	case "table-group data path is not ready (CAPACITY_UNAVAILABLE)":
		return "capacity-unavailable"
	case "table-group data path is not ready (HISTORY_UNAVAILABLE)":
		return "history-unavailable"
	default:
		return "other"
	}
}

func (stream *diagnosticKeepAliveStream) CloseSend() error {
	err := stream.ClientStream.CloseSend()
	if err != nil {
		_, _ = fmt.Fprintf(stream.output, "KeepAlive stream close failed; code=%s eof=%t\n",
			status.Code(err), errors.Is(err, io.EOF))
	}
	return err
}
