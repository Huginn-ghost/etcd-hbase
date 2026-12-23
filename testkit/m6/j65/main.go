package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	cdcScenarioID       = "J65-cdc-conditional-delete"
	telemetryScenarioID = "J65-telemetry-global-prefix"
	telemetryPrefix     = "/client-telemetry/configs/"
)

type options struct {
	clusterID   uint64
	endpointEnv string
	usernameEnv string
	passwordEnv string
	caEnv       string
	certEnv     string
	keyEnv      string
	rootPath    string
	cdcPrefix   string
	timeout     time.Duration
}

type rangeAudit struct {
	ExactGet                       int  `json:"exact_get"`
	UnlimitedRange                 int  `json:"unlimited_range"`
	LimitedRange                   int  `json:"limited_range"`
	ExactCountOnly                 int  `json:"exact_count_only"`
	RangeCountOnlyLimit1           int  `json:"range_count_only_limit_1"`
	RangeCountOnlyOtherRejected    int  `json:"range_count_only_other_rejected"`
	RevisionFilteredRange          int  `json:"revision_filtered_range"`
	UnexpectedTotalCountDependency bool `json:"unexpected_total_count_dependency_detected"`
}

type scenarioResult struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	DurationMS int64  `json:"duration_ms"`
	Notes      string `json:"notes"`
}

type driverResult struct {
	Status    string           `json:"status"`
	Scenarios []scenarioResult `json:"scenarios"`
	Audit     rangeAudit       `json:"r10_range_audit"`
	Cleanup   struct {
		TemporaryKeysRemoved bool `json:"temporary_keys_removed"`
	} `json:"cleanup"`
}

type watchEvents struct {
	responses <-chan clientv3.WatchResponse
	pending   []*clientv3.Event
}

type cdcFixture struct {
	prefix   []byte
	taskKey  []byte
	revision int64
	events   *watchEvents
	cancel   context.CancelFunc
}

type telemetryFixture struct {
	configKey       []byte
	staleKey        []byte
	rootKey         []byte
	rootPrefix      []byte
	unprefixedKey   []byte
	specialKey      []byte
	cleanupPrefixes [][]byte
}

func main() {
	os.Exit(runMain())
}

func runMain() int {
	settings, err := parseOptions()
	if err != nil {
		writeFailure(err)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), settings.timeout-10*time.Second)
	defer cancel()

	client, err := newClient(settings)
	if err != nil {
		writeFailure(err)
		return 1
	}
	defer client.Close()

	for _, endpoint := range client.Endpoints() {
		status, err := client.Status(ctx, endpoint)
		if err != nil || status == nil || status.Header == nil || status.Header.ClusterId != settings.clusterID {
			writeFailure(errors.New("endpoint cluster ID did not match the J65 environment manifest"))
			return 1
		}
	}

	result := execute(ctx, client, settings)
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return 1
	}
	if result.Status != "passed" {
		return 1
	}
	return 0
}

func parseOptions() (options, error) {
	var settings options
	flag.Uint64Var(&settings.clusterID, "cluster-id", 0, "etcd cluster ID from the environment manifest")
	flag.StringVar(&settings.endpointEnv, "endpoint-env", "", "environment variable containing comma-separated endpoints")
	flag.StringVar(&settings.usernameEnv, "username-env", "", "environment variable containing the username")
	flag.StringVar(&settings.passwordEnv, "password-env", "", "environment variable containing the password")
	flag.StringVar(&settings.caEnv, "ca-env", "", "environment variable containing the CA file path")
	flag.StringVar(&settings.certEnv, "cert-env", "", "environment variable containing the client certificate path")
	flag.StringVar(&settings.keyEnv, "key-env", "", "environment variable containing the client key path")
	flag.StringVar(&settings.rootPath, "root-path", "milvus-m6", "configured Milvus etcd rootPath")
	flag.StringVar(&settings.cdcPrefix, "cdc-prefix", "", "CDC replicate-meta key prefix")
	var timeoutSeconds int
	flag.IntVar(&timeoutSeconds, "timeout-seconds", 900, "bounded protocol deadline in seconds")
	flag.Parse()
	if flag.NArg() != 0 || settings.clusterID == 0 || settings.endpointEnv == "" || settings.cdcPrefix == "" || timeoutSeconds < 60 || timeoutSeconds > 3600 {
		return options{}, errors.New("required driver options are invalid")
	}
	if (settings.usernameEnv == "") != (settings.passwordEnv == "") || (settings.certEnv == "") != (settings.keyEnv == "") {
		return options{}, errors.New("credential environment variables must be paired")
	}
	settings.timeout = time.Duration(timeoutSeconds) * time.Second
	if _, err := scopedPrefix(settings.rootPath, settings.cdcPrefix); err != nil {
		return options{}, err
	}
	for _, name := range []string{settings.endpointEnv, settings.usernameEnv, settings.passwordEnv, settings.caEnv, settings.certEnv, settings.keyEnv} {
		if name == "" {
			continue
		}
		if os.Getenv(name) == "" {
			return options{}, errors.New("a required environment value is missing")
		}
	}
	return settings, nil
}

func newClient(settings options) (*clientv3.Client, error) {
	endpoints := strings.Split(os.Getenv(settings.endpointEnv), ",")
	for index, endpoint := range endpoints {
		endpoints[index] = strings.TrimSpace(endpoint)
		if endpoints[index] == "" {
			return nil, errors.New("endpoint list contains an empty value")
		}
	}
	configuration := clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 10 * time.Second,
	}
	if settings.usernameEnv != "" {
		configuration.Username = os.Getenv(settings.usernameEnv)
		configuration.Password = os.Getenv(settings.passwordEnv)
	}
	if settings.caEnv != "" {
		transport, err := clientTLS(settings)
		if err != nil {
			return nil, errors.New("TLS client configuration is invalid")
		}
		configuration.TLS = transport
	}
	return clientv3.New(configuration)
}

func clientTLS(settings options) (*tls.Config, error) {
	caBytes, err := os.ReadFile(filepath.Clean(os.Getenv(settings.caEnv)))
	if err != nil {
		return nil, err
	}
	rootPool := x509.NewCertPool()
	if !rootPool.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("CA file contains no certificates")
	}
	configuration := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: rootPool}
	if settings.certEnv != "" {
		certificate, err := tls.LoadX509KeyPair(
			filepath.Clean(os.Getenv(settings.certEnv)), filepath.Clean(os.Getenv(settings.keyEnv)),
		)
		if err != nil {
			return nil, err
		}
		configuration.Certificates = []tls.Certificate{certificate}
	}
	return configuration, nil
}

func execute(ctx context.Context, client *clientv3.Client, settings options) driverResult {
	result := driverResult{Status: "passed"}
	cdcStarted := time.Now()
	cdcPrefix, cdcErr := runCDCProtocol(ctx, client, settings, &result.Audit)
	result.Scenarios = append(result.Scenarios, scenarioFromError(cdcScenarioID, cdcStarted, cdcErr))

	telemetryStarted := time.Now()
	telemetryPrefixes, telemetryErr := runTelemetryProtocol(ctx, client, settings, &result.Audit)
	result.Scenarios = append(result.Scenarios, scenarioFromError(telemetryScenarioID, telemetryStarted, telemetryErr))

	cleanupPrefixes := append([][]byte{cdcPrefix}, telemetryPrefixes...)
	cleanupErr := cleanupTemporaryKeys(ctx, client, cleanupPrefixes)
	result.Cleanup.TemporaryKeysRemoved = cleanupErr == nil
	for _, scenario := range result.Scenarios {
		if scenario.Status != "passed" {
			result.Status = "failed"
		}
	}
	if cleanupErr != nil {
		result.Status = "failed"
		result.Scenarios = append(result.Scenarios, scenarioResult{
			ID: "J65-cleanup", Status: "failed", Notes: "temporary key cleanup failed",
		})
	}
	return result
}

func runCDCProtocol(
	ctx context.Context, client *clientv3.Client, settings options, audit *rangeAudit,
) ([]byte, error) {
	fixture, err := prepareCDCWatch(ctx, client, settings, audit)
	if err != nil {
		return fixture.prefix, err
	}
	defer fixture.cancel()
	if err := conditionalDelete(ctx, client, fixture.taskKey, fixture.revision, true); err != nil {
		return fixture.prefix, err
	}
	if err := fixture.events.requireDelete(ctx, fixture.taskKey, []byte("task-r1"), fixture.revision); err != nil {
		return fixture.prefix, errors.New("CDC watch omitted the exact previous task KV")
	}
	if err := verifyCDCStaleProtection(ctx, client, fixture, audit); err != nil {
		return fixture.prefix, err
	}
	return fixture.prefix, nil
}

func prepareCDCWatch(
	ctx context.Context, client *clientv3.Client, settings options, audit *rangeAudit,
) (cdcFixture, error) {
	basePrefix, err := scopedPrefix(settings.rootPath, settings.cdcPrefix)
	if err != nil {
		return cdcFixture{}, err
	}
	runID, err := randomID()
	if err != nil {
		return cdcFixture{}, errors.New("CDC test identifier could not be generated")
	}
	prefix := append(append([]byte(nil), basePrefix...), []byte(runID+"/")...)
	taskKey := append(append([]byte(nil), prefix...), []byte("task")...)
	decoyKey := append(append([]byte(nil), prefix...), []byte("task-z")...)
	if _, err := client.Put(ctx, string(decoyKey), "decoy"); err != nil {
		return cdcFixture{prefix: prefix}, errors.New("CDC list fixture could not be created")
	}
	created, err := client.Put(ctx, string(taskKey), "task-r1")
	if err != nil || created == nil || created.Header == nil {
		return cdcFixture{prefix: prefix}, errors.New("CDC task fixture could not be created")
	}
	audit.UnlimitedRange++
	listed, err := client.Get(ctx, string(prefix), clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
	if err != nil || listed == nil || len(listed.Kvs) != 2 || string(listed.Kvs[0].Key) != string(taskKey) ||
		string(listed.Kvs[1].Key) != string(decoyKey) || listed.Header == nil ||
		listed.Kvs[0].ModRevision != created.Header.Revision {
		return cdcFixture{prefix: prefix}, errors.New("CDC prefix listing did not return ordered revisioned tasks")
	}
	watchContext, cancelWatch := context.WithCancel(ctx)
	watchChannel := client.Watcher.Watch(watchContext, string(prefix), clientv3.WithPrefix(),
		clientv3.WithPrevKV(), clientv3.WithRev(listed.Header.Revision+1))
	return cdcFixture{
		prefix: prefix, taskKey: taskKey, revision: created.Header.Revision,
		events: &watchEvents{responses: watchChannel}, cancel: cancelWatch,
	}, nil
}

func verifyCDCStaleProtection(
	ctx context.Context, client *clientv3.Client, fixture cdcFixture, audit *rangeAudit,
) error {
	key := fixture.taskKey
	r2, err := client.Put(ctx, string(key), "task-r2")
	if err != nil || r2 == nil || r2.Header == nil || r2.Header.Revision <= fixture.revision {
		return errors.New("CDC task recreation failed")
	}
	r3, err := client.Put(ctx, string(key), "task-r3")
	if err != nil || r3 == nil || r3.Header == nil || r3.Header.Revision <= r2.Header.Revision {
		return errors.New("CDC task update failed")
	}
	if err := conditionalDelete(ctx, client, key, r2.Header.Revision, false); err != nil {
		return err
	}
	if err := requireTaskValue(ctx, client, key, []byte("task-r3"), r3.Header.Revision, audit); err != nil {
		return err
	}
	if err := conditionalDelete(ctx, client, key, r3.Header.Revision, true); err != nil {
		return err
	}
	if err := fixture.events.requireDelete(ctx, key, []byte("task-r3"), r3.Header.Revision); err != nil {
		return errors.New("CDC current task delete event is invalid")
	}
	if err := conditionalDelete(ctx, client, key, r3.Header.Revision, false); err != nil {
		return err
	}
	barrierKey := append(append([]byte(nil), fixture.prefix...), []byte("barrier")...)
	if _, err := client.Put(ctx, string(barrierKey), "barrier"); err != nil {
		return errors.New("CDC duplicate-delete barrier could not be created")
	}
	if err := fixture.events.rejectTaskDeleteThrough(ctx, barrierKey, key); err != nil {
		return err
	}
	return nil
}

func conditionalDelete(ctx context.Context, client *clientv3.Client, key []byte, revision int64, wantSuccess bool) error {
	response, err := client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(string(key)), "=", revision)).
		Then(clientv3.OpDelete(string(key))).Commit()
	if err != nil {
		return errors.New("CDC ModRevision conditional transaction failed")
	}
	if response.Succeeded != wantSuccess {
		return errors.New("CDC ModRevision transaction returned an unexpected result")
	}
	return nil
}

func requireTaskValue(
	ctx context.Context, client *clientv3.Client, key, value []byte, revision int64, audit *rangeAudit,
) error {
	audit.ExactGet++
	response, err := client.Get(ctx, string(key))
	if err != nil || response == nil || len(response.Kvs) != 1 || string(response.Kvs[0].Value) != string(value) ||
		response.Kvs[0].ModRevision != revision {
		return errors.New("stale CDC delete removed or changed the current task")
	}
	return nil
}

func runTelemetryProtocol(
	ctx context.Context, client *clientv3.Client, settings options, audit *rangeAudit,
) ([][]byte, error) {
	runID, err := randomID()
	if err != nil {
		return nil, errors.New("Telemetry test identifier could not be generated")
	}
	fixture := newTelemetryFixture(settings.rootPath, runID)
	leaseIDsBefore, err := leaseIDs(ctx, client)
	if err != nil {
		return fixture.cleanupPrefixes, errors.New("LeaseLeases baseline could not be read")
	}
	if err := populateTelemetryFixtures(ctx, client, fixture, audit); err != nil {
		return fixture.cleanupPrefixes, err
	}
	if err := verifyTelemetryNamespaces(ctx, client, fixture, audit); err != nil {
		return fixture.cleanupPrefixes, err
	}
	if err := probeServerReadError(ctx, client, []byte(telemetryPrefix), audit); err != nil {
		return fixture.cleanupPrefixes, err
	}
	leaseIDsAfter, err := leaseIDs(ctx, client)
	if err != nil || hasNewLease(leaseIDsBefore, leaseIDsAfter) {
		return fixture.cleanupPrefixes, errors.New("Telemetry commands created an unexpected server Lease")
	}
	return fixture.cleanupPrefixes, nil
}

func newTelemetryFixture(rootPath, runID string) telemetryFixture {
	globalPrefix := append([]byte(telemetryPrefix), []byte(runID+"/")...)
	rootPrefix := []byte(strings.Trim(rootPath, "/") + "/j65/" + runID + "/")
	specialKey := append(append([]byte(nil), globalPrefix...), []byte("special/")...)
	specialKey = append(specialKey, 0x00, 0xff)
	return telemetryFixture{
		configKey:     append(append([]byte(nil), globalPrefix...), []byte("config")...),
		staleKey:      append(append([]byte(nil), globalPrefix...), []byte("stale")...),
		rootKey:       append(append([]byte(nil), rootPrefix...), []byte("root-probe")...),
		rootPrefix:    rootPrefix,
		unprefixedKey: []byte("global-probe/" + runID + "/k1"),
		specialKey:    specialKey,
		cleanupPrefixes: [][]byte{
			globalPrefix, rootPrefix, []byte("global-probe/" + runID + "/"),
		},
	}
}

func populateTelemetryFixtures(
	ctx context.Context, client *clientv3.Client, fixture telemetryFixture, audit *rangeAudit,
) error {
	for _, item := range []struct{ key, value []byte }{
		{fixture.staleKey, []byte("old")},
		{fixture.configKey, []byte("old-config")},
	} {
		if err := putUnleased(ctx, client, item.key, item.value); err != nil {
			return err
		}
	}
	if err := putUnleased(ctx, client, fixture.configKey, []byte("new-config")); err != nil {
		return err
	}
	if err := requireOverwrittenValue(ctx, client, fixture.configKey, []byte("new-config"), audit); err != nil {
		return err
	}
	audit.UnlimitedRange++
	loaded, err := client.Get(ctx, telemetryPrefix, clientv3.WithPrefix())
	if err != nil || loaded == nil || !containsKeyValue(loaded, fixture.configKey, []byte("new-config")) ||
		!containsKeyValue(loaded, fixture.staleKey, []byte("old")) || hasLease(loaded) {
		return errors.New("Telemetry prefix load did not return current unleased configuration")
	}
	if err := deletePoint(ctx, client, fixture.staleKey, []byte("old")); err != nil {
		return err
	}
	return putGlobalAndRootProbes(ctx, client, fixture, audit)
}

func putGlobalAndRootProbes(
	ctx context.Context, client *clientv3.Client, fixture telemetryFixture, audit *rangeAudit,
) error {
	for _, item := range []struct{ key, value []byte }{
		{fixture.rootKey, []byte("root-only")},
		{fixture.unprefixedKey, []byte("global-only")},
		{fixture.specialKey, []byte("special-bytes")},
	} {
		if err := putUnleased(ctx, client, item.key, item.value); err != nil {
			return err
		}
	}
	for _, item := range []struct{ key, value []byte }{
		{fixture.unprefixedKey, []byte("global-only")},
		{fixture.specialKey, []byte("special-bytes")},
	} {
		if err := requirePointValue(ctx, client, item.key, item.value, audit); err != nil {
			return err
		}
	}
	return nil
}

func verifyTelemetryNamespaces(
	ctx context.Context, client *clientv3.Client, fixture telemetryFixture, audit *rangeAudit,
) error {
	audit.UnlimitedRange++
	globalView, err := client.Get(ctx, telemetryPrefix, clientv3.WithPrefix())
	if err != nil {
		return errors.New("Telemetry global prefix read failed")
	}
	audit.UnlimitedRange++
	rootView, err := client.Get(ctx, string(fixture.rootPrefix), clientv3.WithPrefix())
	if err != nil || globalView == nil || rootView == nil || containsKey(globalView, fixture.rootKey) ||
		!containsKeyValue(rootView, fixture.rootKey, []byte("root-only")) ||
		containsKey(rootView, fixture.configKey) || containsKey(rootView, fixture.specialKey) ||
		containsKey(rootView, fixture.unprefixedKey) {
		return errors.New("Telemetry global prefix and rootPath namespaces interfered")
	}
	if !containsKeyValue(globalView, fixture.configKey, []byte("new-config")) ||
		!containsKeyValue(globalView, fixture.specialKey, []byte("special-bytes")) ||
		containsKey(globalView, fixture.unprefixedKey) || hasLease(globalView) || hasLease(rootView) {
		return errors.New("Telemetry global prefix or byte-key read omitted a stored value")
	}
	return nil
}

func putUnleased(ctx context.Context, client *clientv3.Client, key, value []byte) error {
	response, err := client.Put(ctx, string(key), string(value))
	if err != nil || response == nil || response.Header == nil {
		return errors.New("Telemetry point Put failed")
	}
	return nil
}

func requirePointValue(ctx context.Context, client *clientv3.Client, key, value []byte, audit *rangeAudit) error {
	audit.ExactGet++
	response, err := client.Get(ctx, string(key))
	if err != nil || response == nil || len(response.Kvs) != 1 || string(response.Kvs[0].Value) != string(value) || response.Kvs[0].Lease != 0 {
		return errors.New("Telemetry point read did not preserve value and no-Lease semantics")
	}
	return nil
}

func requireOverwrittenValue(
	ctx context.Context, client *clientv3.Client, key, value []byte, audit *rangeAudit,
) error {
	audit.ExactGet++
	response, err := client.Get(ctx, string(key))
	if err != nil || response == nil || len(response.Kvs) != 1 {
		return errors.New("Telemetry overwritten key could not be read")
	}
	keyValue := response.Kvs[0]
	if string(keyValue.Value) != string(value) || keyValue.Version != 2 ||
		keyValue.ModRevision <= keyValue.CreateRevision || keyValue.Lease != 0 {
		return errors.New("Telemetry overwrite did not advance an unleased key version")
	}
	return nil
}

func deletePoint(ctx context.Context, client *clientv3.Client, key, previousValue []byte) error {
	response, err := client.Delete(ctx, string(key), clientv3.WithPrevKV())
	if err != nil || response == nil || response.Deleted != 1 || len(response.PrevKvs) != 1 ||
		string(response.PrevKvs[0].Value) != string(previousValue) || response.PrevKvs[0].Lease != 0 {
		return errors.New("Telemetry point Delete did not return the previous unleased key")
	}
	return nil
}

func probeServerReadError(ctx context.Context, client *clientv3.Client, prefix []byte, audit *rangeAudit) error {
	audit.RevisionFilteredRange++
	_, err := client.Get(ctx, string(prefix), clientv3.WithPrefix(), clientv3.WithRev(math.MaxInt64))
	if !errors.Is(err, rpctypes.ErrFutureRev) {
		return errors.New("Telemetry future revision read did not return the expected server error")
	}
	return nil
}

func leaseIDs(ctx context.Context, client *clientv3.Client) (map[clientv3.LeaseID]struct{}, error) {
	response, err := client.Lease.Leases(ctx)
	if err != nil {
		return nil, err
	}
	if response == nil {
		return nil, errors.New("LeaseLeases returned no response")
	}
	ids := make(map[clientv3.LeaseID]struct{}, len(response.Leases))
	for _, lease := range response.Leases {
		ids[lease.ID] = struct{}{}
	}
	return ids, nil
}

func hasNewLease(before, after map[clientv3.LeaseID]struct{}) bool {
	for id := range after {
		if _, existed := before[id]; !existed {
			return true
		}
	}
	return false
}

func hasLease(response *clientv3.GetResponse) bool {
	if response == nil {
		return true
	}
	for _, keyValue := range response.Kvs {
		if keyValue.Lease != 0 {
			return true
		}
	}
	return false
}

func containsKey(response *clientv3.GetResponse, key []byte) bool {
	if response == nil {
		return false
	}
	for _, keyValue := range response.Kvs {
		if string(keyValue.Key) == string(key) {
			return true
		}
	}
	return false
}

func containsKeyValue(response *clientv3.GetResponse, key, value []byte) bool {
	if response == nil {
		return false
	}
	for _, keyValue := range response.Kvs {
		if string(keyValue.Key) == string(key) && string(keyValue.Value) == string(value) {
			return true
		}
	}
	return false
}

func cleanupTemporaryKeys(ctx context.Context, client *clientv3.Client, prefixes [][]byte) error {
	var cleanupErrors []string
	cleanupContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, prefix := range prefixes {
		if len(prefix) == 0 {
			continue
		}
		if _, err := client.Delete(cleanupContext, string(prefix), clientv3.WithPrefix()); err != nil {
			cleanupErrors = append(cleanupErrors, "delete")
		}
	}
	if len(cleanupErrors) > 0 {
		return errors.New("temporary key cleanup failed")
	}
	return nil
}

func scopedPrefix(rootPath, cdcPrefix string) ([]byte, error) {
	root := strings.Trim(rootPath, "/")
	if root == "" || strings.ContainsRune(root, 0) || hasDotSegment(root) {
		return nil, errors.New("rootPath is invalid")
	}
	prefix := strings.TrimLeft(cdcPrefix, "/")
	if !strings.HasPrefix(prefix, root+"/") || strings.ContainsRune(prefix, 0) || hasDotSegment(prefix) {
		return nil, errors.New("CDC prefix must be scoped beneath rootPath")
	}
	return []byte(prefix), nil
}

func hasDotSegment(value string) bool {
	for _, segment := range strings.Split(value, "/") {
		if segment == "." || segment == ".." {
			return true
		}
	}
	return false
}

func randomID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

func (watch *watchEvents) next(ctx context.Context) (*clientv3.Event, error) {
	for len(watch.pending) == 0 {
		select {
		case <-ctx.Done():
			return nil, errors.New("CDC watch timed out")
		case response, ok := <-watch.responses:
			if !ok || response.Err() != nil {
				return nil, errors.New("CDC watch returned an error")
			}
			watch.pending = append(watch.pending, response.Events...)
		}
	}
	event := watch.pending[0]
	watch.pending = watch.pending[1:]
	return event, nil
}

func (watch *watchEvents) rejectTaskDeleteThrough(ctx context.Context, barrierKey, taskKey []byte) error {
	for {
		event, err := watch.next(ctx)
		if err != nil {
			return err
		}
		if event.Type == clientv3.EventTypeDelete && string(event.Kv.Key) == string(taskKey) {
			return errors.New("stale or duplicate CDC delete emitted a DELETE event")
		}
		if event.Type == clientv3.EventTypePut && string(event.Kv.Key) == string(barrierKey) {
			return nil
		}
	}
}

func (watch *watchEvents) requireDelete(ctx context.Context, key, value []byte, revision int64) error {
	for {
		event, err := watch.next(ctx)
		if err != nil {
			return err
		}
		if event.Type == clientv3.EventTypeDelete && string(event.Kv.Key) == string(key) {
			if !validDeleteEvent(event, key, value, revision) {
				return errors.New("CDC DELETE event contains incorrect PrevKV")
			}
			return nil
		}
	}
}

func validDeleteEvent(event *clientv3.Event, key, value []byte, revision int64) bool {
	return event != nil && event.Type == clientv3.EventTypeDelete && event.Kv != nil &&
		event.PrevKv != nil && string(event.Kv.Key) == string(key) &&
		event.Kv.ModRevision > revision &&
		string(event.PrevKv.Key) == string(key) && string(event.PrevKv.Value) == string(value) &&
		event.PrevKv.ModRevision == revision && event.PrevKv.Lease == 0
}

func scenarioFromError(id string, started time.Time, err error) scenarioResult {
	result := scenarioResult{ID: id, Status: "passed", DurationMS: time.Since(started).Milliseconds()}
	if err != nil {
		result.Status = "failed"
		result.Notes = "protocol assertion failed; detailed backend output was withheld"
		return result
	}
	result.Notes = "fixed etcd v3.5.23 Go client completed the single-cluster metadata protocol sequence"
	if id == telemetryScenarioID {
		result.Notes = "Go client checked Telemetry key shapes and a server-rejected read; HBase fault injection and Milvus manager loadCache were not exercised"
	}
	return result
}

func writeFailure(errorValue error) {
	if errorValue == nil {
		return
	}
	message := "J65 Go protocol driver could not start"
	fmt.Fprintln(os.Stderr, message)
}
