package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Reidddddd/etcd-hbase/testkit/go/internal/client"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const (
	defaultPasswordEnv = "ETCD_HBASE_J56_PASSWORD"
	maxDriverTimeout   = 10 * time.Minute
)

var phasePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

type options struct {
	authEndpoint string
	dataEndpoint string
	serverName   string
	clientURL    string
	caFile       string
	certFile     string
	keyFile      string
	username     string
	passwordEnv  string
	timeout      time.Duration
}

type input struct {
	Operation string `json:"operation"`
	Phase     string `json:"phase,omitempty"`
}

type output struct {
	Status          string `json:"status"`
	Phase           string `json:"phase,omitempty"`
	Revision        int64  `json:"revision,omitempty"`
	AuthChecked     bool   `json:"auth_checked,omitempty"`
	DataAuthChecked bool   `json:"data_auth_checked,omitempty"`
	RangeChecked    bool   `json:"range_checked,omitempty"`
	WatchChecked    bool   `json:"watch_checked,omitempty"`
	MembersChecked  bool   `json:"members_checked,omitempty"`
	CleanupChecked  bool   `json:"cleanup_checked,omitempty"`
}

// authTokenCredentials keeps the service-issued token in memory for TLS RPC metadata.
type authTokenCredentials struct {
	mu    sync.RWMutex
	token string
}

var _ credentials.PerRPCCredentials = (*authTokenCredentials)(nil)

func (credentials *authTokenCredentials) setToken(token string) {
	credentials.mu.Lock()
	credentials.token = token
	credentials.mu.Unlock()
}

func (credentials *authTokenCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	credentials.mu.RLock()
	token := credentials.token
	credentials.mu.RUnlock()
	if token == "" {
		return nil, errors.New("J56 authentication token is unavailable")
	}
	return map[string]string{rpctypes.TokenFieldNameGRPC: token}, nil
}

func (*authTokenCredentials) RequireTransportSecurity() bool {
	return true
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	options, err := parseOptions(args, stderr)
	if err != nil {
		return err
	}
	password := os.Getenv(options.passwordEnv)
	if password == "" {
		return errors.New("J56 Kubernetes client password environment variable is empty")
	}
	tlsConfig, err := loadTLSConfig(options)
	if err != nil {
		return err
	}
	return runSession(ctx, options, password, tlsConfig, stdin, stdout)
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	flags := flag.NewFlagSet("j56k8s", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var result options
	flags.StringVar(&result.authEndpoint, "auth-endpoint", "", "explicit authentication Service endpoint")
	flags.StringVar(&result.dataEndpoint, "data-endpoint", "", "explicit data Service endpoint")
	flags.StringVar(&result.serverName, "tls-server-name", "", "TLS certificate name expected from both endpoints")
	flags.StringVar(&result.clientURL, "expected-client-url", "", "member-directory client URL that must remain advertised")
	flags.StringVar(&result.caFile, "ca", "", "PEM trust bundle for the Kubernetes Service certificate")
	flags.StringVar(&result.certFile, "cert", "", "optional client certificate for mTLS")
	flags.StringVar(&result.keyFile, "key", "", "optional client private key for mTLS")
	flags.StringVar(&result.username, "username", "", "etcd Authenticate username")
	flags.StringVar(&result.passwordEnv, "password-env", defaultPasswordEnv, "environment variable containing the password")
	flags.DurationVar(&result.timeout, "timeout", 2*time.Minute, "deadline for each authentication, range, watch, and cleanup operation")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() != 0 || result.authEndpoint == "" || result.dataEndpoint == "" ||
		result.serverName == "" || result.clientURL == "" || result.caFile == "" || result.username == "" ||
		result.passwordEnv == "" || result.timeout <= 0 || result.timeout > maxDriverTimeout {
		return options{}, errors.New("J56 Kubernetes client requires auth/data endpoints, TLS identity, username, password environment, and a bounded timeout")
	}
	if (result.certFile == "") != (result.keyFile == "") {
		return options{}, errors.New("J56 Kubernetes client certificate and key must be supplied together")
	}
	for _, endpoint := range []string{result.authEndpoint, result.dataEndpoint} {
		if strings.Contains(endpoint, "://") && !strings.HasPrefix(endpoint, "https://") {
			return options{}, errors.New("J56 Kubernetes Service endpoints must use TLS")
		}
		if err := (client.Options{Endpoint: endpoint, Timeout: result.timeout}).Validate(); err != nil {
			return options{}, errors.New("J56 Kubernetes client endpoint is invalid")
		}
	}
	if strings.ContainsAny(result.serverName, "\x00\r\n /@") {
		return options{}, errors.New("J56 Kubernetes TLS server name is invalid")
	}
	clientURL, err := url.Parse(result.clientURL)
	if err != nil || clientURL.Scheme != "https" || clientURL.Hostname() == "" ||
		clientURL.User != nil || clientURL.Path != "" || clientURL.RawQuery != "" || clientURL.Fragment != "" {
		return options{}, errors.New("J56 Kubernetes advertised client URL must be an explicit HTTPS URL")
	}
	port, portErr := strconv.Atoi(clientURL.Port())
	if portErr != nil || port < 1 || port > 65535 {
		return options{}, errors.New("J56 Kubernetes advertised client URL requires an explicit port")
	}
	if !regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`).MatchString(result.passwordEnv) {
		return options{}, errors.New("J56 Kubernetes password environment name is invalid")
	}
	return result, nil
}

func loadTLSConfig(options options) (*tls.Config, error) {
	caPEM, err := os.ReadFile(options.caFile)
	if err != nil {
		return nil, errors.New("J56 Kubernetes CA file could not be read")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("J56 Kubernetes CA file contains no PEM certificates")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: options.serverName}
	if options.certFile != "" {
		certificate, err := tls.LoadX509KeyPair(options.certFile, options.keyFile)
		if err != nil {
			return nil, errors.New("J56 Kubernetes client certificate could not be loaded")
		}
		config.Certificates = []tls.Certificate{certificate}
	}
	return config, nil
}

type session struct {
	options               options
	password              string
	tlsConfig             *tls.Config
	authClient            *clientv3.Client
	dataClient            *clientv3.Client
	credentials           *authTokenCredentials
	prefix                string
	watch                 clientv3.WatchChan
	cancelWatch           context.CancelFunc
	cleanupDone           bool
	seen                  map[string]struct{}
	reauthenticationCount int
}

func runSession(ctx context.Context, options options, password string, tlsConfig *tls.Config,
	stdin io.Reader, stdout io.Writer) error {
	session := &session{options: options, password: password, tlsConfig: tlsConfig, seen: make(map[string]struct{})}
	return serveSession(ctx, session, func() error { return session.initialize(ctx, tlsConfig, stdout) }, stdin, stdout)
}

func serveSession(ctx context.Context, session *session, initialize func() error,
	stdin io.Reader, stdout io.Writer) (runErr error) {
	defer func() { runErr = errors.Join(runErr, session.release()) }()
	if err := initialize(); err != nil {
		return err
	}
	return session.commands(ctx, stdin, stdout)
}

func (s *session) initialize(ctx context.Context, tlsConfig *tls.Config, stdout io.Writer) error {
	var err error
	s.authClient, err = newClient(s.options.authEndpoint, s.options, tlsConfig, nil)
	if err != nil {
		return errors.New("J56 authentication client could not be initialized")
	}
	token, err := authenticate(ctx, s.authClient, s.options, s.password)
	if err != nil {
		return err
	}
	s.credentials = &authTokenCredentials{}
	s.credentials.setToken(token)
	s.dataClient, err = newClient(s.options.dataEndpoint, s.options, tlsConfig, s.credentials)
	if err != nil {
		return errors.New("J56 data client could not be initialized")
	}
	if err := verifyDataServiceRejectsInvalidToken(ctx, s.options, tlsConfig); err != nil {
		return err
	}
	s.prefix, err = freshPrefix()
	if err != nil {
		return errors.New("J56 client key prefix could not be generated")
	}
	return s.initializeWatch(ctx, stdout)
}

func (s *session) initializeWatch(ctx context.Context, stdout io.Writer) error {
	seedKey := s.prefix + "seed"
	seedContext, cancelSeed := context.WithTimeout(ctx, s.options.timeout)
	seed, err := clientv3.NewKV(s.dataClient).Put(seedContext, seedKey, "seed")
	cancelSeed()
	if err != nil || seed == nil || seed.Header == nil {
		return errors.New("J56 authenticated seed write failed")
	}
	readContext, cancelRead := context.WithTimeout(ctx, s.options.timeout)
	read, err := clientv3.NewKV(s.dataClient).Get(readContext, seedKey)
	cancelRead()
	if err != nil || read == nil || read.Header == nil || len(read.Kvs) != 1 ||
		string(read.Kvs[0].Key) != seedKey || string(read.Kvs[0].Value) != "seed" ||
		read.Header.Revision < seed.Header.Revision {
		return errors.New("J56 authenticated seed Range failed")
	}
	watchContext, cancelWatch := context.WithCancel(ctx)
	s.cancelWatch = cancelWatch
	s.watch = s.dataClient.Watcher.Watch(watchContext, s.prefix+"events/", clientv3.WithPrefix(),
		clientv3.WithRev(seed.Header.Revision+1), clientv3.WithCreatedNotify())
	readyContext, cancelReady := context.WithTimeout(ctx, s.options.timeout)
	err = awaitWatchCreated(readyContext, s.watch)
	cancelReady()
	if err != nil {
		return err
	}
	if err := s.verifyMembers(ctx); err != nil {
		return err
	}
	if err := emit(stdout, output{Status: "ready", AuthChecked: true, DataAuthChecked: true,
		RangeChecked: true, WatchChecked: true, MembersChecked: true}); err != nil {
		return errors.New("J56 client readiness evidence could not be written")
	}
	return nil
}

func (s *session) verifyMembers(ctx context.Context) error {
	memberContext, cancel := context.WithTimeout(ctx, s.options.timeout)
	defer cancel()
	return verifyMemberURL(memberContext, s.dataClient, s.options.clientURL)
}

func (s *session) commands(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	scanner := bufio.NewScanner(stdin)
	scanner.Buffer(make([]byte, 1024), 64*1024)
	for scanner.Scan() {
		var command input
		if err := json.Unmarshal(scanner.Bytes(), &command); err != nil {
			return errors.New("J56 client command is invalid JSON")
		}
		done, err := s.dispatch(ctx, command, stdout)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
	if scanner.Err() != nil {
		return errors.New("J56 client command stream could not be read")
	}
	return errors.New("J56 client command stream ended before cleanup")
}

func (s *session) dispatch(ctx context.Context, command input, stdout io.Writer) (bool, error) {
	switch command.Operation {
	case "reauthenticate":
		return false, s.reauthenticate(ctx, stdout)
	case "fresh-authenticate":
		return false, s.freshAuthenticate(ctx, stdout, func() (*clientv3.Client, error) {
			return newClient(s.options.authEndpoint, s.options, s.tlsConfig, nil)
		})
	case "put":
		return false, s.phase(ctx, command.Phase, stdout)
	case "close":
		return true, s.close(stdout)
	default:
		return false, errors.New("J56 client operation is unsupported")
	}
}

func (s *session) freshAuthenticate(ctx context.Context, stdout io.Writer,
	open func() (*clientv3.Client, error)) (result error) {
	client, err := open()
	if err != nil {
		return errors.New("J56 fresh authentication client could not be initialized")
	}
	defer func() { result = errors.Join(result, client.Close()) }()
	if _, err := authenticate(ctx, client, s.options, s.password); err != nil {
		return err
	}
	if err := emit(stdout, output{Status: "fresh-authenticated", AuthChecked: true}); err != nil {
		return errors.New("J56 fresh authentication evidence could not be written")
	}
	return nil
}

func (s *session) reauthenticate(ctx context.Context, stdout io.Writer) error {
	s.reauthenticationCount++
	if s.reauthenticationCount > 16 {
		return errors.New("J56 client reauthentication limit was exceeded")
	}
	token, err := authenticate(ctx, s.authClient, s.options, s.password)
	if err != nil {
		return err
	}
	s.credentials.setToken(token)
	if err := emit(stdout, output{Status: "reauthenticated", AuthChecked: true}); err != nil {
		return errors.New("J56 refreshed authentication evidence could not be written")
	}
	return nil
}

func (s *session) phase(ctx context.Context, phase string, stdout io.Writer) error {
	if !phasePattern.MatchString(phase) {
		return errors.New("J56 client phase name is invalid")
	}
	if _, exists := s.seen[phase]; exists {
		return errors.New("J56 client phase was repeated")
	}
	s.seen[phase] = struct{}{}
	if len(s.seen) > 32 {
		return errors.New("J56 client phase limit was exceeded")
	}
	revision, err := putAndObserve(ctx, s.dataClient, s.watch, s.options.timeout, s.prefix+"events/", phase)
	if err != nil {
		return err
	}
	if err := s.verifyMembers(ctx); err != nil {
		return err
	}
	if err := emit(stdout, output{Status: "phase_passed", Phase: phase, Revision: revision,
		RangeChecked: true, WatchChecked: true, MembersChecked: true}); err != nil {
		return errors.New("J56 client phase evidence could not be written")
	}
	return nil
}

func (s *session) close(stdout io.Writer) error {
	if s.cancelWatch != nil {
		s.cancelWatch()
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.options.timeout)
	deleted, err := clientv3.NewKV(s.dataClient).Delete(ctx, s.prefix, clientv3.WithPrefix())
	cancel()
	if err != nil || deleted == nil || deleted.Header == nil {
		return errors.New("J56 client test key cleanup failed")
	}
	s.cleanupDone = true
	if err := emit(stdout, output{Status: "closed", CleanupChecked: true}); err != nil {
		return errors.New("J56 client cleanup evidence could not be written")
	}
	return nil
}

func (s *session) release() (result error) {
	if s.cancelWatch != nil {
		s.cancelWatch()
	}
	if s.prefix != "" && !s.cleanupDone {
		ctx, cancel := context.WithTimeout(context.Background(), min(s.options.timeout, 10*time.Second))
		_, err := clientv3.NewKV(s.dataClient).Delete(ctx, s.prefix, clientv3.WithPrefix())
		cancel()
		if err != nil {
			result = errors.Join(result, errors.New("J56 client test key cleanup failed after an incomplete session"))
		}
	}
	if s.dataClient != nil {
		result = errors.Join(result, s.dataClient.Close())
	}
	if s.authClient != nil {
		result = errors.Join(result, s.authClient.Close())
	}
	return result
}

func newClient(endpoint string, options options, tlsConfig *tls.Config,
	tokenCredentials *authTokenCredentials) (*clientv3.Client, error) {
	config := clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: options.timeout,
		TLS:         tlsConfig.Clone(),
		Logger:      zap.NewNop(),
	}
	if tokenCredentials != nil {
		config.DialOptions = []grpc.DialOption{grpc.WithPerRPCCredentials(tokenCredentials)}
	}
	return clientv3.New(config)
}

func authenticate(parent context.Context, client *clientv3.Client, options options, password string) (string, error) {
	deadline := time.Now().Add(options.timeout)
	for {
		ctx, cancel := context.WithTimeout(parent, min(10*time.Second, options.timeout))
		response, err := client.Auth.Authenticate(ctx, options.username, password)
		cancel()
		if err == nil && response != nil && response.Token != "" {
			return response.Token, nil
		}
		if time.Now().After(deadline) || parent.Err() != nil {
			return "", errors.New("J56 authentication Service did not accept the supplied identity before its deadline")
		}
		select {
		case <-parent.Done():
			return "", errors.New("J56 authentication Service probe was canceled")
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func verifyDataServiceRejectsInvalidToken(parent context.Context, options options,
	tlsConfig *tls.Config) (runErr error) {
	invalidCredentials := &authTokenCredentials{}
	invalidCredentials.setToken("invalid-j56-auth-token")
	dataClient, err := newClient(options.dataEndpoint, options, tlsConfig, invalidCredentials)
	if err != nil {
		return errors.New("J56 invalid-token probe client could not be initialized")
	}
	defer func() { runErr = errors.Join(runErr, dataClient.Close()) }()

	ctx, cancel := context.WithTimeout(parent, options.timeout)
	defer cancel()
	_, err = clientv3.NewKV(dataClient).Get(ctx, "j56-kubernetes/auth-token-check")
	if err == nil || rpctypes.Error(err) != rpctypes.ErrInvalidAuthToken {
		return errors.New("J56 data Service did not reject an invalid auth token")
	}
	return nil
}

func awaitWatchCreated(ctx context.Context, watch clientv3.WatchChan) error {
	for {
		select {
		case response, open := <-watch:
			if !open {
				return errors.New("J56 data Service closed the Watch before it became ready")
			}
			if response.Err() != nil {
				return errors.New("J56 data Service Watch setup failed")
			}
			if response.Canceled {
				return errors.New("J56 data Service canceled the Watch during setup")
			}
			if response.Created {
				return nil
			}
		case <-ctx.Done():
			return errors.New("J56 data Service Watch did not become ready before its deadline")
		}
	}
}

func verifyMemberURL(ctx context.Context, client *clientv3.Client, expected string) error {
	response, err := client.MemberList(ctx)
	if err != nil || response == nil {
		return errors.New("J56 member-directory query failed")
	}
	expected = strings.TrimSuffix(expected, "/")
	for _, member := range response.Members {
		if member == nil {
			return errors.New("J56 member-directory response was malformed")
		}
		for _, clientURL := range member.ClientURLs {
			if strings.TrimSuffix(clientURL, "/") == expected {
				return nil
			}
		}
	}
	return errors.New("J56 advertised client URL is absent from the member directory")
}

func putAndObserve(parent context.Context, client *clientv3.Client, watch clientv3.WatchChan,
	timeout time.Duration, watchPrefix, phase string) (int64, error) {
	key := watchPrefix + phase
	value := "j56-kubernetes-" + phase
	ctx, cancel := context.WithTimeout(parent, timeout)
	put, err := clientv3.NewKV(client).Put(ctx, key, value)
	cancel()
	if err != nil || put == nil || put.Header == nil {
		return 0, errors.New("J56 data Service Put failed")
	}
	revision := put.Header.Revision
	ctx, cancel = context.WithTimeout(parent, timeout)
	rangeResponse, err := clientv3.NewKV(client).Get(ctx, key)
	cancel()
	if err != nil || rangeResponse == nil || rangeResponse.Header == nil || len(rangeResponse.Kvs) != 1 ||
		string(rangeResponse.Kvs[0].Key) != key || string(rangeResponse.Kvs[0].Value) != value ||
		rangeResponse.Header.Revision < revision {
		return 0, errors.New("J56 data Service Range did not read back the acknowledged value")
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case response, open := <-watch:
			if !open {
				return 0, errors.New("J56 data Service Watch closed during Kubernetes lifecycle change")
			}
			if response.Err() != nil {
				return 0, errors.New("J56 data Service Watch failed during Kubernetes lifecycle change")
			}
			if response.Canceled {
				return 0, errors.New("J56 data Service canceled the Watch during Kubernetes lifecycle change")
			}
			for _, event := range response.Events {
				if event == nil || event.Kv == nil {
					return 0, errors.New("J56 data Service Watch returned a malformed event")
				}
				if string(event.Kv.Key) == key && string(event.Kv.Value) == value && event.Kv.ModRevision == revision {
					return revision, nil
				}
			}
		case <-deadline.C:
			return 0, errors.New("J56 data Service Watch did not replay the post-change value before its deadline")
		case <-parent.Done():
			return 0, errors.New("J56 data Service Watch was canceled")
		}
	}
}

func freshPrefix() (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return "j56-kubernetes/" + hex.EncodeToString(random[:]) + "/", nil
}

func emit(writer io.Writer, value output) error {
	return json.NewEncoder(writer).Encode(value)
}
