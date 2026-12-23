package main

import (
	"context"
	"net"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type rangeServer struct {
	etcdserverpb.UnimplementedKVServer
}

func (*rangeServer) Range(_ context.Context, request *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	switch string(request.Key) {
	case "empty":
		return &etcdserverpb.RangeResponse{Header: &etcdserverpb.ResponseHeader{ClusterId: 42}}, nil
	case "unavailable":
		return nil, status.Error(codes.Unavailable, "backend unavailable")
	case "unauthenticated":
		return nil, status.Error(codes.Unauthenticated, "expired authorization")
	case "revoked":
		return nil, status.Error(codes.PermissionDenied, "etcdserver: permission denied")
	default:
		return nil, status.Error(codes.DeadlineExceeded, "remote backend read timed out")
	}
}

func TestObserveRangeDistinguishesEmptyFromBackendErrors(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	etcdserverpb.RegisterKVServer(server, &rangeServer{})
	t.Cleanup(server.Stop)
	go server.Serve(listener)

	for _, tc := range []struct {
		key, code, identity string
	}{
		{key: "empty"},
		{key: "unavailable", code: "Unavailable", identity: "unclassified"},
		{key: "unauthenticated", code: "Unauthenticated", identity: "unclassified"},
		{key: "revoked", code: "PermissionDenied", identity: "etcd/PermissionDenied"},
		{key: "timeout", code: "DeadlineExceeded", identity: "unclassified"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			record, err := probe(listener.Addr().String(), "", time.Second, tc.key, "")
			if err != nil {
				t.Fatal(err)
			}
			if tc.code == "" {
				if record.Error != nil || record.Count == nil || *record.Count != 0 || record.ClusterID != "42" {
					t.Fatalf("incorrect successful empty observation: %+v", record)
				}
				return
			}
			if record.Error == nil || record.Error.GRPCCode != tc.code ||
				record.Error.SemanticKind != tc.identity || record.Count != nil || record.ClusterID != "" {
				t.Fatalf("incorrect failure observation: %+v, client error %+v", record, record.Error)
			}
		})
	}
}
