package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type cleanupKV struct {
	pb.UnimplementedKVServer
	mu      sync.Mutex
	deleted []string
}

func (kv *cleanupKV) Put(context.Context, *pb.PutRequest) (*pb.PutResponse, error) {
	return nil, status.Error(codes.InvalidArgument, "seed refused")
}

func (kv *cleanupKV) DeleteRange(_ context.Context, request *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.deleted = append(kv.deleted, string(request.Key))
	return &pb.DeleteRangeResponse{Header: &pb.ResponseHeader{}}, nil
}

func newCleanupSession(t *testing.T) (*session, *cleanupKV) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	kv := &cleanupKV{}
	pb.RegisterKVServer(server, kv)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{"http://bufconn:2379"}, DialTimeout: time.Second,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() })},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &session{options: options{timeout: time.Second}, dataClient: client, prefix: "j56-test/", seen: make(map[string]struct{})}, kv
}

func assertCleanup(t *testing.T, kv *cleanupKV) {
	t.Helper()
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if len(kv.deleted) != 1 || kv.deleted[0] != "j56-test/" {
		t.Fatalf("cleanup requests: %v", kv.deleted)
	}
}

func TestSessionInitializationFailureCleansPrefix(t *testing.T) {
	session, kv := newCleanupSession(t)
	output := &bytes.Buffer{}
	err := serveSession(context.Background(), session,
		func() error { return session.initializeWatch(context.Background(), output) }, strings.NewReader(""), output)
	if err == nil {
		t.Fatal("expected seed failure")
	}
	assertCleanup(t, kv)
}

func TestSessionCommandFailureCleansPrefix(t *testing.T) {
	session, kv := newCleanupSession(t)
	err := serveSession(context.Background(), session, func() error { return nil },
		strings.NewReader("{\"operation\":\"put\",\"phase\":\"BAD\"}\n"), &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "phase name") {
		t.Fatalf("unexpected command error: %v", err)
	}
	assertCleanup(t, kv)
}

func TestSessionCloseCleansOnceAndReportsSuccess(t *testing.T) {
	session, kv := newCleanupSession(t)
	var output bytes.Buffer
	if err := serveSession(context.Background(), session, func() error { return nil },
		strings.NewReader("{\"operation\":\"close\"}\n"), &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"cleanup_checked":true`) {
		t.Fatalf("missing cleanup confirmation: %s", output.String())
	}
	assertCleanup(t, kv)
}

type acceptingAuth struct{ pb.UnimplementedAuthServer }

func (acceptingAuth) Authenticate(context.Context, *pb.AuthenticateRequest) (*pb.AuthenticateResponse, error) {
	return &pb.AuthenticateResponse{Token: "token"}, nil
}

func TestFreshAuthenticationRejectsUnreachableNewConnection(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	pb.RegisterAuthServer(server, &acceptingAuth{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	makeClient := func(dial func(context.Context, string) (net.Conn, error)) (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{Endpoints: []string{"http://bufconn:2379"}, DialTimeout: 200 * time.Millisecond,
			DialOptions: []grpc.DialOption{grpc.WithContextDialer(dial)}})
	}
	old, err := makeClient(func(context.Context, string) (net.Conn, error) { return listener.Dial() })
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	options := options{username: "user", timeout: 250 * time.Millisecond}
	if _, err := authenticate(context.Background(), old, options, "password"); err != nil {
		t.Fatal(err)
	}
	s := &session{authClient: old, options: options, password: "password"}
	var output bytes.Buffer
	err = s.freshAuthenticate(context.Background(), &output, func() (*clientv3.Client, error) {
		return makeClient(func(context.Context, string) (net.Conn, error) { return nil, fmt.Errorf("new dial refused") })
	})
	if err == nil || output.Len() != 0 {
		t.Fatalf("fresh authentication unexpectedly succeeded: %v %s", err, output.String())
	}
	if _, err := authenticate(context.Background(), old, options, "password"); err != nil {
		t.Fatalf("existing connection should remain usable: %v", err)
	}
	err = s.freshAuthenticate(context.Background(), &output, func() (*clientv3.Client, error) {
		return makeClient(func(context.Context, string) (net.Conn, error) { return listener.Dial() })
	})
	if err != nil || !strings.Contains(output.String(), `"status":"fresh-authenticated"`) {
		t.Fatalf("reachable new connection was not confirmed: %v %s", err, output.String())
	}
}
