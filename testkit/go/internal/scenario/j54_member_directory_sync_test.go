package scenario

import (
	"context"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

func TestJ54MemberDirectorySyncGet(t *testing.T) {
	initialRaw := os.Getenv("J54_SYNC_INITIAL_ENDPOINTS")
	expectedRaw := os.Getenv("J54_SYNC_EXPECTED_ENDPOINTS")
	key := os.Getenv("J54_SYNC_KEY")
	value := os.Getenv("J54_SYNC_VALUE")
	if initialRaw == "" && expectedRaw == "" && key == "" && value == "" {
		t.Skip("J54 live member-directory endpoints were not configured")
	}
	if initialRaw == "" || expectedRaw == "" || key == "" || value == "" {
		t.Fatal("J54 live member-directory test configuration is incomplete")
	}

	initialEndpoints := splitJ54Endpoints(t, initialRaw)
	expectedEndpoints := splitJ54Endpoints(t, expectedRaw)
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   initialEndpoints,
		DialTimeout: 5 * time.Second,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("create clientv3 client: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close clientv3 client: %v", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.Sync(ctx); err != nil {
		t.Fatalf("clientv3 Sync: %v", err)
	}
	assertJ54EndpointSet(t, client.Endpoints(), expectedEndpoints)

	response, err := client.Get(ctx, key)
	if err != nil {
		t.Fatalf("clientv3 Get after Sync: %v", err)
	}
	if len(response.Kvs) != 1 || string(response.Kvs[0].Key) != key ||
		string(response.Kvs[0].Value) != value {
		t.Fatalf("clientv3 Get returned unexpected key/value: %#v", response.Kvs)
	}
}

func splitJ54Endpoints(t *testing.T, raw string) []string {
	t.Helper()
	parts := strings.Split(raw, ",")
	endpoints := make([]string, 0, len(parts))
	for _, endpoint := range parts {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint == "" {
			t.Fatal("J54 endpoint list contains an empty endpoint")
		}
		endpoints = append(endpoints, endpoint)
	}
	return endpoints
}

func assertJ54EndpointSet(t *testing.T, actual, expected []string) {
	t.Helper()
	actual = append([]string(nil), actual...)
	expected = append([]string(nil), expected...)
	sort.Strings(actual)
	sort.Strings(expected)
	if strings.Join(actual, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("clientv3 endpoints after Sync = %v, want %v", actual, expected)
	}
}
