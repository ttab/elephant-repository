package repository_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tmaxmax/go-sse"
	"github.com/ttab/eleconf"
	rpc "github.com/ttab/elephant-api/repository"
	"github.com/ttab/elephant-api/repository/repositoryconnect"
	itest "github.com/ttab/elephant-repository/internal/test"
	"github.com/ttab/elephant-repository/repository"
	"github.com/ttab/elephantine"
	"github.com/ttab/elephantine/pg/joblock"
	"github.com/ttab/elephantine/test"
)

func regenerateTestFixtures() bool {
	return os.Getenv("REGENERATE") == "true"
}

const bearerPrefix = "Bearer "

// rpcStack names one of the two protocol stacks the API is served on. The test
// clients are built for the stack the test context carries, so the whole suite
// can be run against either.
type rpcStack string

const (
	stackTwirp   rpcStack = "twirp"
	stackConnect rpcStack = "connect"
)

// stackEnvVar selects the stack the suite runs against when a test does not ask
// for one itself. Both stacks are always mounted; this only decides which
// client constructors the tests get.
const stackEnvVar = "TEST_RPC_STACK"

// defaultStack is the stack the suite runs against unless TEST_RPC_STACK says
// otherwise. Twirp is the default because it is the stack that is in production
// use; the CI test job runs the suite a second time with TEST_RPC_STACK=connect.
func defaultStack(t *testing.T) rpcStack {
	t.Helper()

	switch v := os.Getenv(stackEnvVar); v {
	case "", string(stackTwirp):
		return stackTwirp
	case string(stackConnect):
		return stackConnect
	default:
		t.Fatalf("unknown %s value %q, expected %q or %q",
			stackEnvVar, v, stackTwirp, stackConnect)

		return ""
	}
}

type TestContext struct {
	client *http.Client

	// Stack is the protocol stack the client constructors build for.
	Stack            rpcStack
	SigningKey       *ecdsa.PrivateKey
	DelegateKey      ed25519.PrivateKey
	Server           testServer
	Validator        *repository.Validator
	WorkflowProvider *repository.Workflows
	Documents        rpc.Documents
	Schemas          rpc.Schemas
	Workflows        rpc.Workflows
	Env              itest.Environment

	// DB is the connection pool of the server.
	DB *pgxpool.Pool

	// archiverOptions is what the server's archiver is created with, for
	// tests that run archivers of their own.
	archiverOptions repository.ArchiverOptions

	// workers tracks the goroutines started on the test's behalf, both the
	// server's background workers and the clients the helpers connect.
	workers *workerGroup
}

// StartArchiver runs an archiver beside the server, for tests that need more
// than the one the server can be started with: a server started without
// RunArchiver, and archivers that are started and stopped as the test goes.
// The returned function stops the archiver and waits for it.
func (tc *TestContext) StartArchiver(
	t *testing.T, hybridSignatures bool,
) (stop func()) {
	t.Helper()

	opts := tc.archiverOptions
	opts.HybridSignatures = hybridSignatures
	// Every archiver registers the same metrics.
	opts.MetricsRegisterer = prometheus.NewRegistry()

	archiver, err := repository.NewArchiver(opts)
	test.Mustf(t, err, "create archiver")

	// Cancelling the context is what stops an archiver. Archiver.Stop
	// does the same, but cannot be called before Run has got going.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	tc.workers.run(ctx, "archiver", func(ctx context.Context) error {
		defer close(done)

		return archiver.Run(ctx)
	})

	stop = func() {
		cancel()

		select {
		case <-done:
		case <-time.After(workerStopTimeout):
			t.Fatal("the archiver did not stop")
		}
	}

	t.Cleanup(stop)

	return stop
}

// testServer is the handle the suite has on the API server: the base URL to
// call it at, and the client to call it with. elephantine.NewTestAPIServer owns
// the underlying httptest server now, so this is what keeps the tests
// addressing it the way they always have.
type testServer struct {
	URL string

	client *http.Client
}

// Client returns the client the test server is reachable with.
func (s testServer) Client() *http.Client {
	return s.client
}

// bearerTransport attaches an access token to every request. Both stacks
// authenticate with the Authorization header, so putting it in the transport
// rather than in a Twirp client hook is what lets the two client constructors
// share everything but the constructor call.
type bearerTransport struct {
	token string
	next  http.RoundTripper
}

func (bt bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())

	r.Header.Set("Authorization", bearerPrefix+bt.token)

	res, err := bt.next.RoundTrip(r)
	if err != nil {
		return nil, fmt.Errorf("perform request: %w", err)
	}

	return res, nil
}

// authClient returns a copy of the base client that authenticates as claims.
func (tc *TestContext) authClient(
	t *testing.T, base *http.Client, claims elephantine.JWTClaims,
) *http.Client {
	t.Helper()

	token, err := itest.AccessToken(tc.SigningKey, claims)
	test.Mustf(t, err, "create access token")

	return rawTokenClient(base, token)
}

// rawTokenClient returns a copy of the base client that presents token verbatim
// as its bearer credential. It is how a test reaches the refusal path for a
// token the parser rejects, which authClient cannot produce: it signs a token
// that is valid by construction.
func rawTokenClient(base *http.Client, token string) *http.Client {
	next := base.Transport
	if next == nil {
		next = http.DefaultTransport
	}

	client := *base
	client.Transport = bearerTransport{token: token, next: next}

	return &client
}

// rpcResponse is the shape the raw response body goldens are stored in: the
// status the stack answered with, and the parsed body.
type rpcResponse struct {
	Status int            `json:"status"`
	Body   map[string]any `json:"body"`
}

// postJSON makes a JSON call against a raw path, the way a caller that does not
// use a generated client does, and returns what came back. It is what the body
// goldens are taken from, so it must not go through a client that would parse
// the response into a message: the point of those goldens is the JSON itself.
func (tc *TestContext) postJSON(
	t *testing.T, client *http.Client, path string, body string,
) rpcResponse {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(),
		http.MethodPost, tc.Server.URL+path,
		bytes.NewBufferString(body))
	test.Mustf(t, err, "create the request")

	req.Header.Set("Content-Type", "application/json")

	res, err := client.Do(req)
	test.Mustf(t, err, "perform the request")

	defer func() {
		_ = res.Body.Close()
	}()

	data, err := io.ReadAll(res.Body)
	test.Mustf(t, err, "read the response body")

	out := rpcResponse{Status: res.StatusCode}

	err = json.Unmarshal(data, &out.Body)
	test.Mustf(t, err, "unmarshal the response body %q", string(data))

	return out
}

func (tc *TestContext) SSEConnect(
	t *testing.T, topics []string, claims elephantine.JWTClaims,
) *sse.Connection {
	t.Helper()

	token, err := itest.AccessToken(tc.SigningKey, claims)
	test.Mustf(t, err, "create access token")

	u, err := url.Parse(tc.Server.URL)
	test.Mustf(t, err, "parse server URL")

	u = u.JoinPath("sse")
	u.RawQuery = url.Values{
		"topic": topics,
	}.Encode()

	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	test.Mustf(t, err, "create SSE request")

	req.Header.Set("Authorization", bearerPrefix+token)

	client := sse.Client{
		HTTPClient: tc.client,
	}

	conn := client.NewConnection(req.WithContext(t.Context()))

	tc.workers.run(t.Context(), "sse client connection",
		func(_ context.Context) error {
			return conn.Connect()
		})

	return conn
}

func (tc *TestContext) DocumentsClient(
	t *testing.T, claims elephantine.JWTClaims,
) rpc.Documents {
	t.Helper()

	client := tc.authClient(t, tc.client, claims)

	if tc.Stack == stackConnect {
		return repositoryconnect.NewDocumentsServiceClient(
			client, tc.Server.URL)
	}

	return rpc.NewDocumentsProtobufClient(tc.Server.URL, client)
}

func (tc *TestContext) WorkflowsClient(
	t *testing.T, claims elephantine.JWTClaims,
) rpc.Workflows {
	t.Helper()

	client := tc.authClient(t, tc.client, claims)

	if tc.Stack == stackConnect {
		return repositoryconnect.NewWorkflowsServiceClient(
			client, tc.Server.URL)
	}

	return rpc.NewWorkflowsProtobufClient(tc.Server.URL, client)
}

func (tc *TestContext) SchemasClient(
	t *testing.T, claims elephantine.JWTClaims,
) rpc.Schemas {
	t.Helper()

	// The schema client deliberately uses the untimed server client:
	// activating a generation is slower than the 5s the shared client
	// allows.
	client := tc.authClient(t, tc.Server.Client(), claims)

	if tc.Stack == stackConnect {
		return repositoryconnect.NewSchemasServiceClient(
			client, tc.Server.URL)
	}

	return rpc.NewSchemasProtobufClient(tc.Server.URL, client)
}

func (tc *TestContext) MetricsClient(
	t *testing.T, claims elephantine.JWTClaims,
) rpc.Metrics {
	t.Helper()

	client := tc.authClient(t, tc.client, claims)

	if tc.Stack == stackConnect {
		return repositoryconnect.NewMetricsServiceClient(
			client, tc.Server.URL)
	}

	return rpc.NewMetricsProtobufClient(tc.Server.URL, client)
}

type testingServerOptions struct {
	RunArchiver bool
	// HybridArchiveSignatures runs the archiver with the setting that
	// starts the cutover to hybrid signing keys.
	HybridArchiveSignatures bool
	// BeforeArchiver runs before the archiver is started, with the
	// database the archiver will find.
	BeforeArchiver     func(t *testing.T, db *pgxpool.Pool)
	RunEventlogBuilder bool
	SharedSecret       string
	NoCharcount        bool
	ConfigDirectory    string
	Schemas            []eleconf.LoadedSchema
	NoCoreSchemas      bool
	EmitWorkflowEvent  bool
	EmitACLEvent       bool
	// EventlogStream overrides the eventlog stream config for the socket
	// handler. A zero BufferSize defaults to 500.
	EventlogStream repository.EventlogStreamConfig
	// ListDocumentsMaxBytes overrides the ListDocuments page byte cap.
	ListDocumentsMaxBytes int
	// Stack overrides the protocol stack the test clients are built for.
	// Empty means the one TEST_RPC_STACK selects.
	Stack rpcStack
}

// workerStopTimeout is how long a test waits for the background workers its
// server runs to stop once the test context has been cancelled.
const workerStopTimeout = 10 * time.Second

// workerGroup tracks the background goroutines a test server runs so that the
// test cannot complete while one of them is still going.
//
// A worker that touches *testing.T after its test has completed panics, and the
// panic takes down the whole test binary rather than the one test: CI has
// failed with "Log in goroutine after TestPurge has completed" from a worker
// logging that it had stopped. The test logger drops records once the test's
// cleanup has run, but that check cannot be atomic with the log call it guards,
// so the only reliable fix is for no worker to be running by then.
type workerGroup struct {
	t  *testing.T
	wg sync.WaitGroup
}

// newWorkerGroup registers the wait as a cleanup, so the ordering of the
// registration is what puts the wait in the right place: cleanups run in
// reverse order, so the wait has to be registered after the connection pool's
// cleanup — a worker still running when the pool closes under it fails with an
// error that says nothing about anything — and before the workers' own stop
// functions, which have to have run before there is any point waiting.
func newWorkerGroup(t *testing.T) *workerGroup {
	t.Helper()

	g := workerGroup{
		t: t,
	}

	t.Cleanup(g.wait)

	return &g
}

// run starts fn as a tracked worker. A cancellation is the expected way for one
// to end and is ignored; any other error fails the test through t.Errorf, which
// is safe to call from another goroutine, unlike the t.Fatalf behind
// test.Mustf, which only stops the goroutine that calls it.
func (g *workerGroup) run(
	ctx context.Context, name string, fn func(context.Context) error,
) {
	g.wg.Add(1)

	go func() {
		defer g.wg.Done()

		err := fn(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			g.t.Errorf("run %s: %v", name, err)
		}
	}()
}

func (g *workerGroup) wait() {
	stopped := make(chan struct{})

	go func() {
		g.wg.Wait()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(workerStopTimeout):
		g.t.Errorf(
			"background workers did not stop within %s of the test context being cancelled",
			workerStopTimeout)
	}
}

func testingAPIServer(
	t *testing.T, logger *slog.Logger, opts testingServerOptions,
) TestContext {
	t.Helper()

	reg := prometheus.NewRegistry()

	instrumentation, err := elephantine.NewHTTPClientInstrumentation(reg)
	test.Mustf(t, err, "set up HTTP client instrumentation")

	env := itest.SetUpBackingServices(t, instrumentation, false)
	ctx := t.Context()

	dbpool, err := pgxpool.New(ctx, env.PostgresURI)
	test.Mustf(t, err, "create connection pool")

	t.Cleanup(func() {
		// We don't want to block cleanup waiting for pool.
		go dbpool.Close()
	})

	workers := newWorkerGroup(t)

	assetBucket := repository.NewAssetBucket(
		logger,
		env.S3,
		env.AssetBucket,
	)

	var inMet []repository.MetricCalculator

	if !opts.NoCharcount {
		inMet = append(inMet, repository.NewCharCounter())
	}

	typeConf := repository.NewTypeConfigurations(logger, time.UTC)

	store, err := repository.NewPGDocStore(
		t.Context(),
		logger, dbpool,
		assetBucket,
		repository.PGDocStoreOptions{
			DeleteTimeout:      1 * time.Second,
			MetricsCalculators: inMet,
			TypeConfigurations: typeConf,
			EmitWorkflowEvent:  opts.EmitWorkflowEvent,
			EmitACLEvent:       opts.EmitACLEvent,
		})
	test.Mustf(t, err, "create doc store")

	workers.run(ctx, "document store listener",
		func(ctx context.Context) error {
			return store.RunListener(ctx, dbpool)
		})

	workers.run(ctx, "type configurations",
		func(ctx context.Context) error {
			return typeConf.Run(ctx, store)
		})

	sse, err := repository.NewSSE(ctx, logger.With(
		elephantine.LogKeyComponent, "sse",
	), store)
	test.Mustf(t, err, "set up SSE server")

	workers.run(ctx, "sse server", func(ctx context.Context) error {
		sse.Run(ctx)

		return nil
	})

	t.Cleanup(sse.Stop)

	archiverOptions := repository.ArchiverOptions{
		Logger:             logger,
		S3:                 env.S3,
		Bucket:             env.Bucket,
		AssetBucket:        env.AssetBucket,
		DB:                 dbpool,
		MetricsRegisterer:  reg,
		Store:              store,
		TypeConfigurations: typeConf,
		HybridSignatures:   opts.HybridArchiveSignatures,
	}

	if opts.RunArchiver {
		if opts.BeforeArchiver != nil {
			opts.BeforeArchiver(t, dbpool)
		}

		archiver, err := repository.NewArchiver(archiverOptions)
		test.Mustf(t, err, "create archiver")

		workers.run(ctx, "archiver", archiver.Run)

		t.Cleanup(func() {
			err := archiver.Stop(context.Background())
			test.Mustf(t, err, "stop archiver")
		})
	}

	if opts.RunEventlogBuilder {
		log := logger.With(elephantine.LogKeyComponent, "eventlog-builder")

		log.Debug("setting up eventlog builder")

		updates := make(chan int64, 1)

		store.OnEventOutbox(t.Context(), updates)

		builder, err := repository.NewEventlogBuilder(
			log, dbpool, reg, updates)
		test.Mustf(t, err, "set up eventlog builder")

		workers.run(ctx, "eventlog builder",
			func(ctx context.Context) error {
				return joblock.Run(ctx,
					dbpool, log,
					"eventlog-builder", "eventlog-builder",
					joblock.Options{},
					builder.Run)
			})
	}

	validator, err := repository.NewValidator(
		ctx, logger, store, reg)
	test.Mustf(t, err, "create validator")

	t.Cleanup(validator.Stop)

	workflows, err := repository.NewWorkflows(ctx, logger, store)
	test.Mustf(t, err, "create workflows")

	socketKey, err := store.EnsureSocketKey(ctx)
	test.Mustf(t, err, "ensure socket key")

	docCache := repository.NewDocCache(store, 1000)

	var docOpts []repository.DocumentsServiceOption

	if opts.ListDocumentsMaxBytes > 0 {
		docOpts = append(docOpts, repository.WithListDocumentsMaxBytes(
			opts.ListDocumentsMaxBytes))
	}

	docService, err := repository.NewDocumentsService(
		store,
		repository.NewSchedulePGStore(dbpool),
		validator,
		workflows,
		assetBucket,
		"sv-se",
		typeConf,
		docCache,
		socketKey,
		reg,
		docOpts...,
	)
	test.Mustf(t, err, "create documents service")

	schemaService := repository.NewSchemasService(logger, store)
	workflowService := repository.NewWorkflowsService(logger, store)
	metricsService := repository.NewMetricsService(store)

	jwtKey, err := itest.NewSigningKey()
	test.Mustf(t, err, "create signing key")

	delegatePub, delegateKey, err := ed25519.GenerateKey(rand.Reader)
	test.Mustf(t, err, "create delegate signing key")

	// The server trusts a stand-in for elephant-delegate as a second issuer,
	// the way DELEGATE_ISSUER, DELEGATE_JWKS_URL and DELEGATE_AUDIENCE
	// configure it in a deployment.
	authParser := elephantine.NewStaticAuthInfoParser(
		t.Context(),
		jwtKey.PublicKey,
		elephantine.JWTAuthInfoParserOptions{
			Issuer: "test",
			TrustedIssuers: []elephantine.TrustedIssuer{{
				Issuer:   itest.DelegateIssuer,
				Audience: itest.DelegateAudience,
				Keyfunc: func(_ *jwt.Token) (any, error) {
					return delegatePub, nil
				},
			}},
		})

	// The test server is built by the same registration code main.go uses,
	// so the suite measures the server shape the service actually serves:
	// one set of service options in front of both mounts, the same
	// fail-closed authentication middleware, the same request body cap and
	// the same plaintext protocols — the last of which is what makes gRPC
	// reachable at all, and what TestIntegrationGRPC would otherwise be
	// measuring the test server for rather than the service.
	srv, client := elephantine.NewTestAPIServer(t, logger,
		elephantine.APIServerCORSHosts("localhost", "example.ecms.se"))

	srv.CORS.AllowedHeaders = append(srv.CORS.AllowedHeaders, "Last-Event-ID")

	// Both stacks are wired up with their metrics against reg, which is also
	// what asserts that they share the collectors: registering the same RPC
	// metric twice would fail here.
	svcOpt, err := elephantine.NewDefaultServiceOptions(
		logger, authParser, reg, elephantine.ServiceAuthRequired)
	test.Mustf(t, err, "set up service options")

	socket, err := repository.NewSocketHandler(
		ctx, logger, reg,
		store, docCache, authParser, &socketKey.PublicKey,
		[]string{"localhost", "example.ecms.se"},
		opts.EventlogStream)
	test.Mustf(t, err, "set up socket handler")

	repository.RegisterAPIs(srv, svcOpt,
		docService, schemaService, workflowService, metricsService)
	repository.RegisterSSE(srv, svcOpt, sse.HTTPHandler())
	repository.RegisterWebsocket(srv, socket)
	repository.RegisterSigningKeys(srv, dbpool)

	err = srv.ListenAndServe(t.Context())
	test.Mustf(t, err, "start the API server")

	server := testServer{
		URL:    "http://" + srv.Addr(),
		client: client,
	}

	client.Timeout = 5 * time.Second

	stack := opts.Stack
	if stack == "" {
		stack = defaultStack(t)
	}

	tc := TestContext{
		client:           client,
		Stack:            stack,
		SigningKey:       jwtKey,
		DelegateKey:      delegateKey,
		Server:           server,
		Validator:        validator,
		Documents:        docService,
		Workflows:        workflowService,
		Schemas:          schemaService,
		WorkflowProvider: workflows,
		Env:              env,
		DB:               dbpool,
		archiverOptions:  archiverOptions,
		workers:          workers,
	}

	wf := tc.WorkflowsClient(t,
		itest.StandardClaims(t, repository.ScopeWorkflowAdmin))

	if opts.ConfigDirectory == "" {
		opts.ConfigDirectory = filepath.Join("..", "testdata", "config", "base")
	}

	schemas := opts.Schemas

	if !opts.NoCoreSchemas {
		core, err := repository.LoadEmbeddedSchemaSet("se.ecms", "se.ecms.metadoc", "se.ecms.planning")
		test.Mustf(t, err, "load core schemas")

		schemas = append(schemas, core...)
	}

	config, err := eleconf.ReadConfigFromDirectory(opts.ConfigDirectory)
	test.Mustf(t, err, "read repository configuration")

	clients := eleconf.StaticClients{
		Workflows: wf,
		Schemas: tc.SchemasClient(t,
			itest.StandardClaims(t, repository.ScopeSchemaAdmin)),
		Metrics: tc.MetricsClient(t,
			itest.StandardClaims(t, repository.ScopeMetricsAdmin)),
	}

	err = repository.BootstrapGeneration(ctx, store)
	test.Mustf(t, err, "bootstrap generation")

	changes, err := eleconf.GetChanges(ctx, &clients, config, schemas,
		nil, rpc.SchemaActivation_ACTIVATION_ACTIVE)
	test.Mustf(t, err, "get changes")

	for _, change := range changes {
		err := change.Execute(ctx, &clients)
		test.Mustf(t, err, "apply configuration")
	}

	err = validator.RefreshSchemas(ctx)
	test.Mustf(t, err, "refresh validator")

	return tc
}

func TestMain(m *testing.M) {
	exitVal := m.Run()

	err := itest.PurgeBackingServices()
	if err != nil {
		fmt.Fprintf(os.Stderr,
			"failed to clean up backend services: %v\n", err)
	}

	os.Exit(exitVal)
}
