package main

import (
	"context"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
)

func TestJ65ProtocolSequencesAgainstEmbeddedEtcd(t *testing.T) {
	client, closeServer := startJ65Etcd(t)
	defer closeServer()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	settings := options{rootPath: "milvus-m6", cdcPrefix: "milvus-m6/cdc/replicate-meta/"}
	var audit rangeAudit

	cdcPrefix, err := runCDCProtocol(ctx, client, settings, &audit)
	if err != nil {
		t.Fatal("CDC request sequence failed")
	}
	telemetryPrefixes, err := runTelemetryProtocol(ctx, client, settings, &audit)
	if err != nil {
		t.Fatal("Telemetry request sequence failed")
	}
	cleanupPrefixes := append([][]byte{cdcPrefix}, telemetryPrefixes...)
	if err := cleanupTemporaryKeys(ctx, client, cleanupPrefixes); err != nil {
		t.Fatal("temporary J65 keys were not removed")
	}
	if audit.ExactGet == 0 || audit.UnlimitedRange == 0 || audit.RevisionFilteredRange != 1 {
		t.Fatal("J65 request audit omitted expected Range request classes")
	}
	for _, prefix := range cleanupPrefixes {
		response, err := client.Get(ctx, string(prefix), clientv3.WithPrefix())
		if err != nil || len(response.Kvs) != 0 {
			t.Fatal("J65 cleanup left a temporary key behind")
		}
	}
}

func TestScopedPrefixMustUseConfiguredRootPath(t *testing.T) {
	if _, err := scopedPrefix("milvus-m6", "other-root/cdc/"); err == nil {
		t.Fatal("CDC prefix outside rootPath was accepted")
	}
	if _, err := scopedPrefix("/", "cdc/"); err == nil {
		t.Fatal("empty rootPath was accepted")
	}
}

func startJ65Etcd(t *testing.T) (*clientv3.Client, func()) {
	t.Helper()
	configuration := embed.NewConfig()
	configuration.Name = "j65-test"
	configuration.Dir = filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(configuration.Dir, 0o700); err != nil {
		t.Fatal("embedded etcd data directory could not be created")
	}
	peerURL := j65LoopbackURL(t)
	clientURL := j65LoopbackURL(t)
	configuration.ListenPeerUrls = []url.URL{peerURL}
	configuration.AdvertisePeerUrls = []url.URL{peerURL}
	configuration.ListenClientUrls = []url.URL{clientURL}
	configuration.AdvertiseClientUrls = []url.URL{clientURL}
	configuration.InitialCluster = configuration.InitialClusterFromName(configuration.Name)
	configuration.LogLevel = "error"
	configuration.LogOutputs = []string{"stderr"}
	server, err := embed.StartEtcd(configuration)
	if err != nil {
		t.Fatal("embedded etcd could not start")
	}
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		server.Close()
		t.Fatal("embedded etcd did not become ready")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{clientURL.Host}, DialTimeout: 5 * time.Second, Logger: zap.NewNop(),
	})
	if err != nil {
		server.Close()
		t.Fatal("embedded etcd client could not connect")
	}
	return client, func() {
		_ = client.Close()
		server.Close()
	}
}

func j65LoopbackURL(t *testing.T) url.URL {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("embedded etcd port could not be allocated")
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal("embedded etcd port could not be released")
	}
	parsed, err := url.Parse("http://" + address)
	if err != nil {
		t.Fatal("embedded etcd endpoint is invalid")
	}
	return *parsed
}
