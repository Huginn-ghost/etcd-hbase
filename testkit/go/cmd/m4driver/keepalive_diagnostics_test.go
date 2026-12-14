package main

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type failingKeepAliveStream struct{ grpc.ClientStream }

func (failingKeepAliveStream) SendMsg(any) error { return io.EOF }
func (failingKeepAliveStream) RecvMsg(any) error {
	return status.Error(codes.Unavailable, "private diagnostic detail")
}

func TestKeepAliveSendEOFReportsTerminalCodeWithoutChangingError(t *testing.T) {
	var output bytes.Buffer
	stream := &diagnosticKeepAliveStream{ClientStream: failingKeepAliveStream{}, output: &output}
	if err := stream.SendMsg(nil); err != io.EOF {
		t.Fatalf("send error changed: %v", err)
	}
	if !strings.Contains(output.String(), "terminal code=Unavailable") ||
		strings.Contains(output.String(), "private diagnostic detail") {
		t.Fatalf("unexpected diagnostic: %q", output.String())
	}
}

func TestKeepAliveFailureReasonOnlyExposesKnownDescriptions(t *testing.T) {
	if got := keepAliveFailureReason(status.Error(codes.Unavailable,
		"table-group data path is not ready (RECOVERY_UNAVAILABLE)")); got != "recovery-unavailable" {
		t.Fatalf("expected recovery category, got %q", got)
	}
	if got := keepAliveFailureReason(status.Error(codes.Unavailable, "private detail")); got != "other" {
		t.Fatalf("unexpected arbitrary status classification: %q", got)
	}
}
