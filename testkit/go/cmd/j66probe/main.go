// j66probe records one exact etcd Range using the pinned Go client.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Reidddddd/etcd-hbase/testkit/go/internal/client"
	"github.com/Reidddddd/etcd-hbase/testkit/go/internal/trace"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
)

type observation struct {
	Schema    string       `json:"schema"`
	ClusterID string       `json:"cluster_id,omitempty"`
	Count     *int64       `json:"count,omitempty"`
	Error     *trace.Error `json:"error,omitempty"`
}

func main() {
	endpoint := flag.String("endpoint", "", "isolated etcd-hbase endpoint")
	caFile := flag.String("cacert", "", "optional PEM CA bundle for HTTPS")
	timeout := flag.Duration("timeout", 10*time.Second, "overall Range deadline")
	flag.Parse()
	if flag.NArg() != 0 {
		fail(errors.New("unexpected positional arguments"))
	}
	record, err := probe(*endpoint, *caFile, *timeout, os.Getenv("J66_RANGE_KEY"), os.Getenv("J66_AUTH_TOKEN"))
	if err != nil {
		fail(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(record); err != nil {
		fail(errors.New("could not write Range observation"))
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func probe(endpoint, caFile string, timeout time.Duration, key, token string) (observation, error) {
	options := client.Options{Endpoint: endpoint, Timeout: timeout}
	if err := options.Validate(); err != nil {
		return observation{}, err
	}
	if key == "" || timeout > time.Minute {
		return observation{}, errors.New("set J66_RANGE_KEY and a timeout no longer than one minute")
	}
	secure := strings.HasPrefix(endpoint, "https://")
	if !secure && (caFile != "" || token != "") {
		return observation{}, errors.New("a CA bundle or auth token requires HTTPS")
	}
	var tlsConfig *tls.Config
	if secure {
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		if caFile != "" {
			certificate, err := os.ReadFile(caFile)
			roots := x509.NewCertPool()
			if err != nil || !roots.AppendCertsFromPEM(certificate) {
				return observation{}, errors.New("could not load CA bundle")
			}
			tlsConfig.RootCAs = roots
		}
	}
	store, err := clientv3.New(clientv3.Config{
		Endpoints: []string{endpoint}, DialTimeout: timeout, TLS: tlsConfig, Logger: zap.NewNop(),
		// Preserve the first remote failure before client retries consume the overall deadline.
		MaxUnaryRetries: 1,
	})
	if err != nil {
		return observation{}, errors.New("could not initialize Go client")
	}
	defer store.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "token", token)
	}
	return observeRange(ctx, store, key)
}

func observeRange(ctx context.Context, kv clientv3.KV, key string) (observation, error) {
	result := observation{Schema: "c26-go-range/v1"}
	reply, err := kv.Get(ctx, key)
	if err != nil {
		result.Error = trace.ClassifyError(err)
		return result, nil
	}
	if reply == nil || reply.Header == nil || reply.Header.ClusterId == 0 ||
		reply.Count < 0 || reply.Count > 1 || int64(len(reply.Kvs)) != reply.Count ||
		(reply.Count == 1 && (reply.Kvs[0] == nil || string(reply.Kvs[0].Key) != key)) {
		return observation{}, errors.New("invalid exact Range response")
	}
	result.ClusterID = strconv.FormatUint(reply.Header.ClusterId, 10)
	result.Count = &reply.Count
	return result, nil
}
