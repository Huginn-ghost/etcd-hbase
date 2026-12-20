// Command j59e2e exercises a running J59 packaged runtime with the pinned etcd client.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type scenario struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Failure string `json:"failure,omitempty"`
}

type result struct {
	ClientVersion string     `json:"client_version"`
	Endpoint      string     `json:"endpoint"`
	Scenarios     []scenario `json:"scenarios"`
}

var requiredScenarios = []string{
	"authenticate", "authenticate-rejection", "kv", "txn", "lease-grant-register", "lease-keepalive",
	"watch", "lease-expiry", "lease-revoke", "compact", "graceful-close",
	"request-timeout", "request-cancellation",
}

var scenarioRunNonce string

type grantFunc func(context.Context, int64) (*clientv3.LeaseGrantResponse, error)

type scenarioFailure struct {
	code  string
	cause error
}

type scenarioExecutionFailure struct {
	name    string
	failure string
	cause   error
}

func (failure *scenarioExecutionFailure) Error() string {
	return "scenario " + failure.name + " failed"
}

func (failure *scenarioExecutionFailure) Unwrap() error {
	return failure.cause
}

func (failure *scenarioFailure) Error() string {
	return failure.code
}

func (failure *scenarioFailure) Unwrap() error {
	return failure.cause
}

func main() {
	if err := run(); err != nil {
		diagnostic := "unknown.unknown"
		var execution *scenarioExecutionFailure
		if errors.As(err, &execution) && execution.failure != "" {
			diagnostic = execution.name + "." + execution.failure
		}
		fmt.Fprintln(os.Stderr, "J59.3 client scenario failed ["+diagnostic+"]")
		os.Exit(1)
	}
}

func run() error {
	endpoint := requiredEnv("J59_E2E_ENDPOINT")
	caPath := requiredEnv("J59_E2E_CA_FILE")
	username, password, err := readCredentials(requiredEnv("J59_E2E_CREDENTIAL_FILE"))
	if err != nil {
		return err
	}
	if strings.ContainsAny(endpoint+username, "\r\n") || password == "" {
		return errors.New("invalid runtime client configuration")
	}
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return errors.New("scenario key namespace could not be generated")
	}
	scenarioRunNonce = base64.RawURLEncoding.EncodeToString(nonce)
	clear(nonce)
	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		return errors.New("TLS trust material is unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caBytes) {
		return errors.New("TLS trust material is invalid")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{endpoint}, Username: username, Password: password,
		DialTimeout: 10 * time.Second, TLS: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	})
	if err != nil {
		return errors.New("authenticated etcd client creation failed")
	}
	rawDialContext, rawDialCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer rawDialCancel()
	rawConnection, err := grpc.DialContext(
		rawDialContext, strings.TrimPrefix(endpoint, "https://"),
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS12, RootCAs: roots,
		})),
		grpc.WithBlock(),
	)
	if err != nil {
		_ = client.Close()
		return errors.New("raw LeaseGrant connection creation failed")
	}
	defer rawConnection.Close()
	rawLease := etcdserverpb.NewLeaseClient(rawConnection)
	authToken := ""
	grant := func(grantContext context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
		if authToken == "" {
			return nil, errors.New("lease grant has no authenticated session")
		}
		id, err := freshLeaseID()
		if err != nil {
			return nil, err
		}
		response, err := rawLease.LeaseGrant(
			metadata.NewOutgoingContext(grantContext, metadata.Pairs("token", authToken)),
			&etcdserverpb.LeaseGrantRequest{ID: int64(id), TTL: ttl},
		)
		if err != nil {
			return nil, err
		}
		if clientv3.LeaseID(response.ID) != id || response.TTL <= 0 || response.Error != "" {
			return nil, errors.New("LeaseGrant did not retain the requested lease ID")
		}
		return &clientv3.LeaseGrantResponse{
			ResponseHeader: response.Header, ID: id, TTL: response.TTL,
		}, nil
	}
	clientClosed := false
	defer func() {
		if !clientClosed {
			_ = client.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	observed := make([]scenario, 0, len(requiredScenarios))
	runStep := func(name string, action func() error) error {
		if err := action(); err != nil {
			failure := scenarioFailureDiagnostic(err)
			observed = append(observed, scenario{
				Name: name, Status: "failed", Failure: failure,
			})
			return &scenarioExecutionFailure{name: name, failure: failure, cause: err}
		}
		observed = append(observed, scenario{Name: name, Status: "passed"})
		return nil
	}
	steps := []struct {
		name   string
		action func() error
	}{
		{"authenticate", func() error {
			auth, err := client.Auth.Authenticate(ctx, username, password)
			if err == nil {
				authToken = auth.Token
			}
			return err
		}},
		{"authenticate-rejection", func() error { return authenticateRejected(endpoint, roots, username) }},
		{"kv", func() error { return keyValue(client, ctx) }},
		{"txn", func() error { return transaction(client, ctx) }},
		{"lease-grant-register", func() error {
			time.Sleep(3 * time.Second)
			return registerLease(client, ctx, grant)
		}},
		{"lease-keepalive", func() error { return keepAlive(client, ctx, grant) }},
		{"watch", func() error { return watch(client, ctx) }},
		{"lease-expiry", func() error { return expiry(client, ctx, grant) }},
		{"lease-revoke", func() error { return revoke(client, ctx, grant) }},
		{"request-timeout", func() error { return requestTimeout(client, ctx) }},
		{"request-cancellation", func() error { return requestCanceled(client, ctx) }},
		{"compact", func() error { return compact(client, ctx) }},
		{"graceful-close", func() error {
			err := client.Close()
			clientClosed = true
			return err
		}},
	}
	for _, step := range steps {
		if err := runStep(step.name, step.action); err != nil {
			if reportErr := writeResult(endpoint, observed); reportErr != nil {
				return errors.New("failed scenario evidence could not be written")
			}
			return fmt.Errorf("scenario %s failed", step.name)
		}
	}
	return writeResult(endpoint, observed)
}

func freshLeaseID() (clientv3.LeaseID, error) {
	var material [8]byte
	if _, err := rand.Read(material[:]); err != nil {
		return 0, errors.New("lease ID could not be generated")
	}
	id := int64(binary.BigEndian.Uint64(material[:]) & 0x7fffffffffffffff)
	if id == 0 {
		id = 1
	}
	return clientv3.LeaseID(id), nil
}

func scenarioFailureDiagnostic(err error) string {
	var classified *scenarioFailure
	if errors.As(err, &classified) && classified.code != "" {
		return classified.code + "." + grpcStatusCode(classified.cause)
	}
	return "unknown.unknown"
}

func grpcStatusCode(err error) string {
	code := status.Code(err).String()
	var result strings.Builder
	for index, value := range strings.ToLower(code) {
		if value >= 'a' && value <= 'z' || value >= '0' && value <= '9' {
			result.WriteRune(value)
		} else if index > 0 {
			result.WriteByte('-')
		}
	}
	if result.Len() == 0 {
		return "unknown"
	}
	return result.String()
}

func requiredEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		fmt.Fprintln(os.Stderr, "missing required runtime input:", name)
		os.Exit(2)
	}
	return value
}

func readCredentials(path string) (string, string, error) {
	material, err := os.ReadFile(path)
	if err != nil {
		return "", "", errors.New("temporary authentication material is unavailable")
	}
	defer os.Remove(path)
	separator := bytes.IndexByte(material, '\n')
	if separator < 1 || separator == len(material)-1 || bytes.Contains(material[separator+1:], []byte{'\n'}) {
		clear(material)
		return "", "", errors.New("temporary authentication material is invalid")
	}
	username := string(material[:separator])
	password := string(material[separator+1:])
	clear(material)
	if username == "" || password == "" {
		return "", "", errors.New("temporary authentication material is invalid")
	}
	return username, password, nil
}

func authenticate(client *clientv3.Client, ctx context.Context, username string, password string) error {
	_, err := client.Auth.Authenticate(ctx, username, password)
	return err
}

func keyValue(client *clientv3.Client, ctx context.Context) error {
	key, value := freshKey("kv"), []byte("j59.3-value")
	if _, err := client.Put(ctx, key, string(value)); err != nil {
		return err
	}
	response, err := client.Get(ctx, key)
	if err != nil {
		return err
	}
	if len(response.Kvs) != 1 || string(response.Kvs[0].Value) != string(value) {
		return errors.New("KV round trip mismatch")
	}
	return nil
}

func transaction(client *clientv3.Client, ctx context.Context) error {
	key := freshKey("txn")
	response, err := client.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, "committed")).
		Commit()
	if err != nil {
		return err
	}
	if !response.Succeeded || len(response.Responses) != 1 {
		return errors.New("transaction did not commit its selected branch")
	}
	return nil
}

func registerLease(client *clientv3.Client, ctx context.Context, grant grantFunc) error {
	lease, err := grant(ctx, 30)
	if err != nil {
		return &scenarioFailure{code: "grant", cause: err}
	}
	key := freshKey("lease-register")
	_, err = client.Put(ctx, key, "registered", clientv3.WithLease(lease.ID))
	if err != nil {
		_ = revokeForCleanup(client, lease.ID)
		return &scenarioFailure{code: "register-put", cause: err}
	}
	registered, err := client.Get(ctx, key)
	if err != nil {
		_ = revokeForCleanup(client, lease.ID)
		return &scenarioFailure{code: "register-get", cause: err}
	}
	if len(registered.Kvs) != 1 || registered.Kvs[0].Lease != int64(lease.ID) {
		_ = revokeForCleanup(client, lease.ID)
		return &scenarioFailure{
			code: "register-mismatch", cause: errors.New("lease registration did not retain its grant"),
		}
	}
	if _, err := client.Revoke(ctx, lease.ID); err != nil {
		_ = revokeForCleanup(client, lease.ID)
		return &scenarioFailure{code: "register-revoke", cause: err}
	}
	return nil
}

func keepAlive(client *clientv3.Client, ctx context.Context, grant grantFunc) error {
	lease, err := grant(ctx, 30)
	if err != nil {
		return &scenarioFailure{code: "keepalive-grant", cause: err}
	}
	revoked := false
	defer func() {
		if !revoked {
			_ = revokeForCleanup(client, lease.ID)
		}
	}()
	keepAliveContext, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	responses, err := client.KeepAlive(keepAliveContext, lease.ID)
	if err != nil {
		return &scenarioFailure{code: "keepalive-stream", cause: err}
	}
	select {
	case response, open := <-responses:
		if !open || response == nil || response.TTL <= 0 {
			return &scenarioFailure{
				code:  "keepalive-response",
				cause: errors.New("KeepAlive stream did not renew the granted lease"),
			}
		}
		cancel()
		_, err = client.Revoke(ctx, lease.ID)
		revoked = err == nil
		if err != nil {
			return &scenarioFailure{code: "keepalive-revoke", cause: err}
		}
		if err := awaitStreamClosed(ctx, responses); err != nil {
			return &scenarioFailure{code: "keepalive-close", cause: err}
		}
		return nil
	case <-ctx.Done():
		return &scenarioFailure{code: "keepalive-context", cause: ctx.Err()}
	case <-keepAliveContext.Done():
		return &scenarioFailure{code: "keepalive-context", cause: keepAliveContext.Err()}
	}
}

func awaitStreamClosed[T any](ctx context.Context, responses <-chan T) error {
	closed, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		select {
		case _, open := <-responses:
			if !open {
				return nil
			}
		case <-closed.Done():
			return errors.New("stream did not close within its bound")
		}
	}
}

func authenticateRejected(endpoint string, roots *x509.CertPool, username string) error {
	invalidPassword, err := makeInvalidPassword()
	if err != nil {
		return errors.New("temporary rejection credential could not be generated")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 5 * time.Second,
		TLS:         &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	})
	if err != nil {
		return errors.New("rejected-credential client could not be created")
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.Auth.Authenticate(ctx, username, invalidPassword)
	if err == nil || rpctypes.Error(err) != rpctypes.ErrAuthFailed {
		return errors.New("invalid credentials did not produce the etcd authentication rejection")
	}
	return nil
}

func makeInvalidPassword() (string, error) {
	material := make([]byte, 32)
	if _, err := rand.Read(material); err != nil {
		return "", err
	}
	encoded := base64.RawStdEncoding.EncodeToString(material)
	for index := range material {
		material[index] = 0
	}
	return encoded, nil
}

func revokeForCleanup(client *clientv3.Client, lease clientv3.LeaseID) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := client.Revoke(ctx, lease)
	return err
}

func watch(client *clientv3.Client, ctx context.Context) error {
	key := freshKey("watch")
	watchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	responses := client.Watch(watchCtx, key, clientv3.WithCreatedNotify())
	select {
	case response, open := <-responses:
		if !open {
			return errors.New("Watch closed before confirming creation")
		}
		if response.Err() != nil {
			return fmt.Errorf("Watch creation failed: %w", response.Err())
		}
		if !response.Created {
			return fmt.Errorf(
				"Watch did not confirm creation: canceled=%t compact_revision=%d",
				response.Canceled,
				response.CompactRevision,
			)
		}
	case <-watchCtx.Done():
		return watchCtx.Err()
	}
	if _, err := client.Put(ctx, key, "observed"); err != nil {
		return err
	}
	select {
	case response, open := <-responses:
		if !open || response.Err() != nil || len(response.Events) != 1 {
			return errors.New("Watch did not return the registered Put")
		}
		if response.Events[0].Type != mvccpb.PUT || string(response.Events[0].Kv.Key) != key {
			return errors.New("Watch returned a different event")
		}
		cancel()
		return awaitStreamClosed(ctx, responses)
	case <-watchCtx.Done():
		return watchCtx.Err()
	}
}

func expiry(client *clientv3.Client, ctx context.Context, grant grantFunc) error {
	lease, err := grant(ctx, 3)
	if err != nil {
		return &scenarioFailure{code: "expiry-grant", cause: err}
	}
	key := freshKey("lease-expiry")
	if _, err := client.Put(ctx, key, "expires", clientv3.WithLease(lease.ID)); err != nil {
		return &scenarioFailure{code: "expiry-put", cause: err}
	}
	deadline := time.NewTimer(12 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			response, getErr := client.Get(ctx, key)
			if getErr != nil {
				return &scenarioFailure{code: "expiry-get", cause: getErr}
			}
			if len(response.Kvs) == 0 {
				return nil
			}
		case <-deadline.C:
			return &scenarioFailure{
				code: "expiry-timeout", cause: errors.New("lease-bound key did not expire"),
			}
		case <-ctx.Done():
			return &scenarioFailure{code: "expiry-context", cause: ctx.Err()}
		}
	}
}

func revoke(client *clientv3.Client, ctx context.Context, grant grantFunc) error {
	lease, err := grant(ctx, 30)
	if err != nil {
		return err
	}
	revoked := false
	defer func() {
		if !revoked {
			_ = revokeForCleanup(client, lease.ID)
		}
	}()
	key := freshKey("lease-revoke")
	if _, err := client.Put(ctx, key, "revoked", clientv3.WithLease(lease.ID)); err != nil {
		return err
	}
	if _, err := client.Revoke(ctx, lease.ID); err != nil {
		return err
	}
	revoked = true
	response, err := client.Get(ctx, key)
	if err != nil {
		return err
	}
	if len(response.Kvs) != 0 {
		return errors.New("revoked lease retained its registered key")
	}
	return nil
}

func compact(client *clientv3.Client, ctx context.Context) error {
	key := freshKey("compact")
	first, err := client.Put(ctx, key, "before")
	if err != nil {
		return err
	}
	if _, err := client.Put(ctx, key, "after"); err != nil {
		return err
	}
	if _, err := client.Compact(ctx, first.Header.Revision); err != nil {
		return err
	}
	_, err = client.Get(ctx, key, clientv3.WithRev(first.Header.Revision-1))
	if err == nil || !strings.Contains(err.Error(), "compacted") {
		return errors.New("compacted historical read was not rejected")
	}
	return nil
}

func requestTimeout(client *clientv3.Client, parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	responses := client.Watch(ctx, freshKey("timeout"), clientv3.WithCreatedNotify())
	if err := awaitWatchCreation(ctx, responses); err != nil {
		return err
	}
	return awaitWatchTermination(ctx, responses, codes.DeadlineExceeded)
}

func requestCanceled(client *clientv3.Client, parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	responses := client.Watch(ctx, freshKey("canceled"), clientv3.WithCreatedNotify())
	if err := awaitWatchCreation(ctx, responses); err != nil {
		cancel()
		return err
	}
	cancel()
	return awaitWatchTermination(ctx, responses, codes.Canceled)
}

func awaitWatchCreation(ctx context.Context, responses clientv3.WatchChan) error {
	select {
	case response, open := <-responses:
		if !open || response.Err() != nil || !response.Created {
			return errors.New("Watch did not confirm creation")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func awaitWatchTermination(ctx context.Context, responses clientv3.WatchChan,
	expectedCode codes.Code) error {
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	contextDone := ctx.Done()
	for {
		select {
		case <-contextDone:
			contextDone = nil
		case response, open := <-responses:
			if !open {
				if !contextTerminationMatches(ctx, expectedCode) {
					return errors.New("Watch closed before its cancellation or deadline")
				}
				return nil
			}
			if response.Err() == nil || status.Code(response.Err()) != expectedCode {
				return errors.New("terminated Watch returned an unexpected response")
			}
		case <-deadline.C:
			return errors.New("terminated Watch did not release its response stream")
		}
	}
}

func contextTerminationMatches(ctx context.Context, expectedCode codes.Code) bool {
	if expectedCode == codes.DeadlineExceeded {
		return errors.Is(ctx.Err(), context.DeadlineExceeded)
	}
	return errors.Is(ctx.Err(), context.Canceled)
}

func freshKey(suffix string) string {
	return "j59.3/" + strings.ReplaceAll(os.Getenv("J59_E2E_RUN_ID"), "-", "") + "/" + scenarioRunNonce + "/" + suffix
}

func writeResult(endpoint string, scenarios []scenario) error {
	encoded, err := json.Marshal(result{ClientVersion: "v3.5.23", Endpoint: endpoint, Scenarios: scenarios})
	if err != nil {
		return errors.New("scenario evidence encoding failed")
	}
	path := os.Getenv("J59_E2E_RESULT")
	if path == "" {
		return errors.New("scenario evidence path is missing")
	}
	if err := os.WriteFile(path, append(encoded, '\n'), 0o600); err != nil {
		return errors.New("scenario evidence could not be written")
	}
	return nil
}
