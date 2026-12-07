package main

import (
	"context"
	"io"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthTokenCredentialsRequireTLSAndAttachEtcdTokenMetadata(t *testing.T) {
	credentials := &authTokenCredentials{}
	if !credentials.RequireTransportSecurity() {
		t.Fatal("auth token credentials must require TLS")
	}
	if _, err := credentials.GetRequestMetadata(context.Background()); err == nil {
		t.Fatal("auth token credentials accepted an empty token")
	}

	credentials.setToken("opaque-test-token")
	metadata, err := credentials.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatalf("GetRequestMetadata returned error: %v", err)
	}
	if len(metadata) != 1 || metadata[rpctypes.TokenFieldNameGRPC] != "opaque-test-token" {
		t.Fatalf("unexpected auth metadata: %#v", metadata)
	}

	credentials.setToken("refreshed-test-token")
	metadata, err = credentials.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatalf("GetRequestMetadata returned error after token refresh: %v", err)
	}
	if metadata[rpctypes.TokenFieldNameGRPC] != "refreshed-test-token" {
		t.Fatalf("refreshed token was not attached to auth metadata: %#v", metadata)
	}
}

func TestInvalidTokenProbeRecognizesEtcdAuthFailure(t *testing.T) {
	err := status.Error(codes.Unauthenticated, "etcdserver: invalid auth token")
	if rpctypes.Error(err) != rpctypes.ErrInvalidAuthToken {
		t.Fatalf("invalid auth token was not mapped to the etcd sentinel: %v", rpctypes.Error(err))
	}
}

func TestParseOptionsRequiresExplicitTLSAndBothServices(t *testing.T) {
	valid := []string{
		"--auth-endpoint", "auth.j56-test.svc:2379",
		"--data-endpoint", "data.j56-test.svc:2379",
		"--tls-server-name", "etcd-hbase.j56-test.svc.cluster.local",
		"--expected-client-url", "https://etcd-hbase.j56-test.svc.cluster.local:2379",
		"--ca", "/tmp/ca.pem",
		"--username", "test-user",
	}
	parsed, err := parseOptions(valid, io.Discard)
	if err != nil {
		t.Fatalf("parseOptions returned error for explicit TLS endpoints: %v", err)
	}
	if parsed.authEndpoint != "auth.j56-test.svc:2379" || parsed.dataEndpoint != "data.j56-test.svc:2379" ||
		parsed.serverName != "etcd-hbase.j56-test.svc.cluster.local" || parsed.passwordEnv != defaultPasswordEnv ||
		parsed.clientURL != "https://etcd-hbase.j56-test.svc.cluster.local:2379" ||
		parsed.timeout != 2*time.Minute {
		t.Fatalf("unexpected parsed options: %#v", parsed)
	}
}

func TestParseOptionsRequiresTLSForServiceAndAdvertisedEndpoints(t *testing.T) {
	base := []string{
		"--auth-endpoint", "auth.j56-test.svc:2379",
		"--data-endpoint", "data.j56-test.svc:2379",
		"--tls-server-name", "etcd-hbase.j56-test.svc.cluster.local",
		"--expected-client-url", "https://etcd-hbase.j56-test.svc.cluster.local:2379",
		"--ca", "/tmp/ca.pem",
		"--username", "test-user",
	}
	for _, replacement := range []struct {
		flag  string
		value string
	}{
		{flag: "--auth-endpoint", value: "http://auth.j56-test.svc:2379"},
		{flag: "--expected-client-url", value: "https://etcd-hbase.j56-test.svc.cluster.local"},
	} {
		args := append([]string(nil), base...)
		for index := 0; index < len(args)-1; index++ {
			if args[index] == replacement.flag {
				args[index+1] = replacement.value
				break
			}
		}
		if _, err := parseOptions(args, io.Discard); err == nil {
			t.Fatalf("parseOptions accepted %s=%q", replacement.flag, replacement.value)
		}
	}
}

func TestParseOptionsRejectsIncompleteClientCertificate(t *testing.T) {
	args := []string{
		"--auth-endpoint", "auth.j56-test.svc:2379",
		"--data-endpoint", "data.j56-test.svc:2379",
		"--tls-server-name", "etcd-hbase.j56-test.svc.cluster.local",
		"--expected-client-url", "https://etcd-hbase.j56-test.svc.cluster.local:2379",
		"--ca", "/tmp/ca.pem",
		"--cert", "/tmp/client.pem",
		"--username", "test-user",
	}
	if _, err := parseOptions(args, io.Discard); err == nil {
		t.Fatal("parseOptions accepted a client certificate without its key")
	}
}

func TestParseOptionsRejectsUnboundedTimeoutAndBadPhase(t *testing.T) {
	args := []string{
		"--auth-endpoint", "auth.j56-test.svc:2379",
		"--data-endpoint", "data.j56-test.svc:2379",
		"--tls-server-name", "etcd-hbase.j56-test.svc.cluster.local",
		"--expected-client-url", "https://etcd-hbase.j56-test.svc.cluster.local:2379",
		"--ca", "/tmp/ca.pem",
		"--username", "test-user",
		"--timeout", "11m",
	}
	if _, err := parseOptions(args, io.Discard); err == nil {
		t.Fatal("parseOptions accepted an operation timeout above the limit")
	}
	for _, test := range []struct {
		phase string
		valid bool
	}{
		{phase: "pod-delete", valid: true},
		{phase: "full-cluster-rebuild", valid: true},
		{phase: "scale-up", valid: true},
		{phase: "Scale-Up", valid: false},
		{phase: "", valid: false},
	} {
		if phasePattern.MatchString(test.phase) != test.valid {
			t.Fatalf("phase validation for %q differed from %v", test.phase, test.valid)
		}
	}
}
