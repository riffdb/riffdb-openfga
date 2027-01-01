package openfgarun

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	openfgav1 "github.com/openfga/api/proto/openfga/v1"
	"github.com/openfga/openfga/pkg/logger"
	serverconfig "github.com/openfga/openfga/pkg/server/config"
	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/memory"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	riffdbopenfga "github.com/riffdb/riffdb-openfga"
	riffdb "riffdb.dev/application"
)

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestReadConfigAndRiffDBConfigFromFlagsEnvAndYAML(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	tempHome := t.TempDir()
	t.Setenv("HOME", tempHome)
	cfgDir := filepath.Join(tempHome, ".openfga")
	require.NoError(t, os.MkdirAll(cfgDir, 0o750))

	yamlContent := `
grpc:
  addr: 127.0.0.1:18081
http:
  enabled: true
  addr: 127.0.0.1:18080
authn:
  method: preshared
  preshared:
    keys:
      - yaml-key-1
datastore:
  engine: riffdb
  uri: unix:///tmp/yaml-riffdb.sock
metrics:
  enabled: true
  enableRPCHistograms: true
`
	require.NoError(t, os.WriteFile(filepath.Join(cfgDir, "config.yaml"), []byte(yamlContent), 0o600))

	t.Setenv("OPENFGA_MAX_TUPLES_PER_WRITE", "250")
	t.Setenv("OPENFGA_RIFFDB_DATABASE", "openfga-prod")

	cmd := NewRunCommand()
	require.NoError(t, cmd.ParseFlags([]string{
		"--riffdb-command-attempts=5",
		"--playground-enabled=false",
	}))
	cmd.PreRun(cmd, nil)

	cfg, err := ReadConfig()
	require.NoError(t, err)
	require.Equal(t, "riffdb", cfg.Datastore.Engine)
	require.Equal(t, "127.0.0.1:18081", cfg.GRPC.Addr)
	require.Equal(t, "127.0.0.1:18080", cfg.HTTP.Addr)
	require.Equal(t, "preshared", cfg.Authn.Method)
	require.Equal(t, []string{"yaml-key-1"}, cfg.Authn.Keys)
	require.Equal(t, 250, cfg.MaxTuplesPerWrite)
	require.True(t, cfg.Metrics.Enabled)
	require.True(t, cfg.Metrics.EnableRPCHistograms)

	riffCfg, err := ReadRiffDBConfig(cfg)
	require.NoError(t, err)
	require.Equal(t, "/tmp/yaml-riffdb.sock", riffCfg.SocketPath)
	require.Equal(t, "openfga-prod", riffCfg.Database)
	require.Equal(t, uint32(5), riffCfg.CommandAttempts)
	require.Equal(t, riffdbopenfga.ApplicationManifestHash, riffCfg.ApplicationManifestHash)
	require.Equal(t, riffdbopenfga.OperationCatalogHash, riffCfg.OperationCatalogHash)
	require.Equal(t, riffdbopenfga.ContractBundleHash, riffCfg.ContractBundleHash)
	require.Equal(t, riffdbopenfga.DefaultRole, riffCfg.Role)
	require.Equal(t, riffdbopenfga.DefaultRoleDefinitionHash, riffCfg.RoleDefinitionHash)
}

func TestApplyLoopbackArgs(t *testing.T) {
	loopbackArgs := []string{
		"/tmp/riffdb.sock",
		riffdbopenfga.ApplicationManifestHash,
		riffdbopenfga.OperationCatalogHash,
		"openfga-dev",
		riffdbopenfga.DefaultRole,
		riffdbopenfga.DefaultRoleDefinitionHash,
		"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		riffdbopenfga.ContractLineage,
		"1",
		riffdbopenfga.ContractBundleHash,
	}

	for _, key := range riffdbopenfga.LoopbackEnvironmentVariables {
		t.Setenv(key, "")
	}

	rewritten, ok := ApplyLoopbackArgs(loopbackArgs)
	require.True(t, ok)
	require.Equal(t, []string{"run"}, rewritten)
	require.Equal(t, "/tmp/riffdb.sock", os.Getenv("RIFFDB_LOOPBACK_SOCKET"))
	require.Equal(t, "openfga-dev", os.Getenv("RIFFDB_LOOPBACK_DATABASE"))

	_, ok = ApplyLoopbackArgs([]string{"run", "--http-addr=127.0.0.1:8080"})
	require.False(t, ok)
}

func TestRemoteOidcAuthenticator(t *testing.T) {
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	kid := "test-key-1"

	var serverURL string
	oidcServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":   serverURL,
				"jwks_uri": serverURL + "/jwks.json",
			})
		case "/jwks.json":
			nBytes := privKey.PublicKey.N.Bytes()
			eBytes := big.NewInt(int64(privKey.PublicKey.E)).Bytes()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []map[string]any{
					{
						"kty": "RSA",
						"alg": "RS256",
						"use": "sig",
						"kid": kid,
						"n":   base64.RawURLEncoding.EncodeToString(nBytes),
						"e":   base64.RawURLEncoding.EncodeToString(eBytes),
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer oidcServer.Close()
	serverURL = oidcServer.URL

	auth, err := NewRemoteOidcAuthenticator(
		serverURL,
		[]string{"https://alias.issuer.example"},
		"openfga-audience",
		[]string{"service-account-1"},
		[]string{"custom_client_id", "azp"},
	)
	require.NoError(t, err)
	defer auth.Close()

	now := time.Now()
	validToken := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":              "https://alias.issuer.example",
		"aud":              "openfga-audience",
		"sub":              "service-account-1",
		"custom_client_id": "my-client-app",
		"scope":            "read write",
		"iat":              now.Add(-time.Minute).Unix(),
		"exp":              now.Add(10 * time.Minute).Unix(),
	})
	validToken.Header["kid"] = kid
	signedValid, err := validToken.SignedString(privKey)
	require.NoError(t, err)

	ctx := withBearerToken(context.Background(), signedValid)
	claims, err := auth.Authenticate(ctx)
	require.NoError(t, err)
	require.Equal(t, "service-account-1", claims.Subject)
	require.Equal(t, "my-client-app", claims.ClientID)
	require.True(t, claims.Scopes["read"])
	require.True(t, claims.Scopes["write"])

	wrongSubject := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": serverURL,
		"aud": "openfga-audience",
		"sub": "unauthorized-subject",
		"exp": now.Add(10 * time.Minute).Unix(),
	})
	wrongSubject.Header["kid"] = kid
	signedWrongSub, err := wrongSubject.SignedString(privKey)
	require.NoError(t, err)

	_, err = auth.Authenticate(withBearerToken(context.Background(), signedWrongSub))
	require.Error(t, err)
}

func withBearerToken(ctx context.Context, token string) context.Context {
	return WithAuthorizationHeader(ctx, "Bearer "+token)
}

func TestServerContextRejectsNonRiffDBEngine(t *testing.T) {
	cfg := serverconfig.DefaultConfig()
	cfg.Datastore.Engine = "postgres"

	srv := &ServerContext{
		Logger:    logger.NewNoopLogger(),
		Datastore: memory.New(),
	}
	err := srv.Run(context.Background(), cfg, DefaultRiffDBConfig())
	require.ErrorContains(t, err, `unsupported datastore engine "postgres"`)
}

func TestServerContextHTTPGatewayMetricsAuthAndPlayground(t *testing.T) {
	ds := memory.New()
	defer ds.Close()

	grpcAddr := freeTCPAddr(t)
	httpAddr := freeTCPAddr(t)
	metricsAddr := freeTCPAddr(t)
	playgroundAddr := freeTCPAddr(t)

	cfg := serverconfig.DefaultConfig()
	cfg.Datastore.Engine = "riffdb"
	cfg.GRPC.Addr = grpcAddr
	cfg.HTTP.Enabled = true
	cfg.HTTP.Addr = httpAddr
	cfg.HTTP.CORSAllowedOrigins = []string{"https://console.example.com"}
	cfg.HTTP.CORSAllowedHeaders = []string{"Authorization", "Content-Type"}
	cfg.Metrics.Enabled = true
	cfg.Metrics.Addr = metricsAddr
	cfg.Metrics.EnableRPCHistograms = true
	cfg.Playground.Enabled = true
	cfg.Playground.Addr = playgroundAddr
	cfg.Authn.Method = "none"
	cfg.ShutdownTimeout = 5 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := &ServerContext{
		Logger:    logger.NewNoopLogger(),
		Datastore: ds,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Run(ctx, cfg, DefaultRiffDBConfig())
	}()

	waitForHTTPReady(t, fmt.Sprintf("http://%s/healthz", httpAddr))

	// Verify CORS preflight on HTTP gateway.
	preflightReq, err := http.NewRequest(http.MethodOptions, fmt.Sprintf("http://%s/stores", httpAddr), nil)
	require.NoError(t, err)
	preflightReq.Header.Set("Origin", "https://console.example.com")
	preflightReq.Header.Set("Access-Control-Request-Method", "POST")
	preflightResp, err := http.DefaultClient.Do(preflightReq)
	require.NoError(t, err)
	require.NoError(t, preflightResp.Body.Close())
	require.Equal(t, http.StatusNoContent, preflightResp.StatusCode)
	require.Equal(t, "https://console.example.com", preflightResp.Header.Get("Access-Control-Allow-Origin"))

	// Create a store via HTTP REST gateway.
	createResp, err := http.Post(
		fmt.Sprintf("http://%s/stores", httpAddr),
		"application/json",
		bytes.NewBufferString(`{"name":"test-store"}`),
	)
	require.NoError(t, err)
	bodyBytes, err := io.ReadAll(createResp.Body)
	require.NoError(t, createResp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, createResp.StatusCode, string(bodyBytes))

	var created openfgav1.CreateStoreResponse
	require.NoError(t, protojson.Unmarshal(bodyBytes, &created))
	require.NotEmpty(t, created.GetId())

	// Verify Prometheus /metrics endpoint.
	metricsResp, err := http.Get(fmt.Sprintf("http://%s/metrics", metricsAddr))
	require.NoError(t, err)
	metricsBody, err := io.ReadAll(metricsResp.Body)
	require.NoError(t, metricsResp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, metricsResp.StatusCode)
	metricsText := string(metricsBody)
	require.Contains(t, metricsText, "openfga_build_info")
	require.Contains(t, metricsText, "grpc_server_handled_total")
	require.Contains(t, metricsText, "grpc_server_handling_seconds_bucket")

	// Verify OpenFGA Playground endpoint.
	playgroundResp, err := http.Get(fmt.Sprintf("http://%s/playground", playgroundAddr))
	require.NoError(t, err)
	playgroundBody, err := io.ReadAll(playgroundResp.Body)
	require.NoError(t, playgroundResp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, playgroundResp.StatusCode)
	require.Contains(t, string(playgroundBody), "https://play.fga.dev/sandbox/")

	cancel()
	require.NoError(t, <-errCh)
}

func TestValidateModels(t *testing.T) {
	ctx := context.Background()
	ds := memory.New()
	defer ds.Close()

	store, err := ds.CreateStore(ctx, &openfgav1.Store{Id: "01HTESTSTORE00000000000001", Name: "validate-test"})
	require.NoError(t, err)

	validModel := &openfgav1.AuthorizationModel{
		Id:            "01HTESTMODEL00000000000001",
		SchemaVersion: "1.1",
		TypeDefinitions: []*openfgav1.TypeDefinition{
			{Type: "user"},
		},
	}
	require.NoError(t, ds.WriteAuthorizationModel(ctx, store.GetId(), validModel))

	results, err := ValidateModels(ctx, logger.NewNoopLogger(), ds)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, store.GetId(), results[0].StoreID)
	require.Equal(t, validModel.GetId(), results[0].ModelID)
	require.False(t, results[0].Invalid)
}

func waitForHTTPReady(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to become ready", url)
}

type recordedLogEntry struct {
	Level   string
	Message string
	Fields  map[string]any
}

type recordingLogger struct {
	mu      sync.Mutex
	entries []recordedLogEntry
}

func (l *recordingLogger) record(level, msg string, fields ...zap.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fieldMap := make(map[string]any, len(fields))
	for _, f := range fields {
		if f.String != "" {
			fieldMap[f.Key] = f.String
		} else if f.Integer != 0 {
			fieldMap[f.Key] = f.Integer
		} else if f.Interface != nil {
			fieldMap[f.Key] = fmt.Sprintf("%v", f.Interface)
		} else {
			fieldMap[f.Key] = ""
		}
	}
	l.entries = append(l.entries, recordedLogEntry{
		Level:   level,
		Message: msg,
		Fields:  fieldMap,
	})
}

func (l *recordingLogger) snapshot() []recordedLogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]recordedLogEntry, len(l.entries))
	copy(out, l.entries)
	return out
}

func (l *recordingLogger) Debug(msg string, fields ...zap.Field) { l.record("DEBUG", msg, fields...) }
func (l *recordingLogger) Info(msg string, fields ...zap.Field)  { l.record("INFO", msg, fields...) }
func (l *recordingLogger) Warn(msg string, fields ...zap.Field)  { l.record("WARN", msg, fields...) }
func (l *recordingLogger) Error(msg string, fields ...zap.Field) { l.record("ERROR", msg, fields...) }
func (l *recordingLogger) Panic(msg string, fields ...zap.Field) { l.record("PANIC", msg, fields...) }
func (l *recordingLogger) Fatal(msg string, fields ...zap.Field) { l.record("FATAL", msg, fields...) }
func (l *recordingLogger) DebugWithContext(_ context.Context, msg string, fields ...zap.Field) {
	l.record("DEBUG", msg, fields...)
}
func (l *recordingLogger) InfoWithContext(_ context.Context, msg string, fields ...zap.Field) {
	l.record("INFO", msg, fields...)
}
func (l *recordingLogger) WarnWithContext(_ context.Context, msg string, fields ...zap.Field) {
	l.record("WARN", msg, fields...)
}
func (l *recordingLogger) ErrorWithContext(_ context.Context, msg string, fields ...zap.Field) {
	l.record("ERROR", msg, fields...)
}
func (l *recordingLogger) PanicWithContext(_ context.Context, msg string, fields ...zap.Field) {
	l.record("PANIC", msg, fields...)
}
func (l *recordingLogger) FatalWithContext(_ context.Context, msg string, fields ...zap.Field) {
	l.record("FATAL", msg, fields...)
}
func (l *recordingLogger) Level() zapcore.Level {
	return zapcore.DebugLevel
}
func (l *recordingLogger) With(fields ...zap.Field) logger.Logger {
	return l
}

type failingReadDatastore struct {
	storage.OpenFGADatastore
	mu      sync.Mutex
	readErr error
}

func (d *failingReadDatastore) setReadErr(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.readErr = err
}

func (d *failingReadDatastore) ReadUserTuple(ctx context.Context, store string, filter storage.ReadUserTupleFilter, options storage.ReadUserTupleOptions) (*openfgav1.Tuple, error) {
	d.mu.Lock()
	err := d.readErr
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return d.OpenFGADatastore.ReadUserTuple(ctx, store, filter, options)
}

func (d *failingReadDatastore) Read(ctx context.Context, store string, filter storage.ReadFilter, options storage.ReadOptions) (storage.TupleIterator, error) {
	d.mu.Lock()
	err := d.readErr
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return d.OpenFGADatastore.Read(ctx, store, filter, options)
}

func (d *failingReadDatastore) ReadStartingWithUser(ctx context.Context, store string, filter storage.ReadStartingWithUserFilter, options storage.ReadStartingWithUserOptions) (storage.TupleIterator, error) {
	d.mu.Lock()
	err := d.readErr
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return d.OpenFGADatastore.ReadStartingWithUser(ctx, store, filter, options)
}

func TestRunnerInternalErrorDiagnosticsAreBoundedAndRedacted(t *testing.T) {
	baseDS := memory.New()
	defer baseDS.Close()
	ds := &failingReadDatastore{OpenFGADatastore: baseDS}

	grpcAddr := freeTCPAddr(t)
	httpAddr := freeTCPAddr(t)

	const (
		secretBearerToken = "CANARY_SECRET_BEARER_TOKEN_9911"
		secretUser        = "user:CANARY_SENSITIVE_USER_2233"
		secretObject      = "document:CANARY_SENSITIVE_OBJECT_4455"
		secretRawErr      = "CANARY_RAW_ERROR_DETAIL_6677"
	)

	cfg := serverconfig.DefaultConfig()
	cfg.Datastore.Engine = "riffdb"
	cfg.GRPC.Addr = grpcAddr
	cfg.HTTP.Enabled = true
	cfg.HTTP.Addr = httpAddr
	cfg.Metrics.Enabled = false
	cfg.Playground.Enabled = false
	cfg.Authn.Method = "preshared"
	cfg.Authn.AuthnPresharedKeyConfig = &serverconfig.AuthnPresharedKeyConfig{
		Keys: []string{secretBearerToken},
	}
	cfg.ShutdownTimeout = 5 * time.Second

	recLog := &recordingLogger{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := &ServerContext{
		Logger:    recLog,
		Datastore: ds,
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Run(ctx, cfg, DefaultRiffDBConfig())
	}()

	waitForHTTPReady(t, fmt.Sprintf("http://%s/healthz", httpAddr))

	doPost := func(path, body string) (int, []byte) {
		req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://%s%s", httpAddr, path), bytes.NewBufferString(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+secretBearerToken)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		respBody, err := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, err)
		return resp.StatusCode, respBody
	}

	status, storeBody := doPost("/stores", `{"name":"diag-store"}`)
	require.Equal(t, http.StatusCreated, status, string(storeBody))
	var storeResp openfgav1.CreateStoreResponse
	require.NoError(t, protojson.Unmarshal(storeBody, &storeResp))
	storeID := storeResp.GetId()

	modelReq := `{"schema_version":"1.1","type_definitions":[{"type":"user"},{"type":"document","relations":{"viewer":{"this":{}}},"metadata":{"relations":{"viewer":{"directly_related_user_types":[{"type":"user"}]}}}}]}`
	status, modelBody := doPost(fmt.Sprintf("/stores/%s/authorization-models", storeID), modelReq)
	require.Equal(t, http.StatusCreated, status, string(modelBody))
	var modelResp openfgav1.WriteAuthorizationModelResponse
	require.NoError(t, protojson.Unmarshal(modelBody, &modelResp))
	modelID := modelResp.GetAuthorizationModelId()

	// Inject a RiffDB ApplicationError containing sensitive canary text in Message.
	ds.setReadErr(&riffdb.ApplicationError{
		Details: riffdb.ErrorDetails{
			Code:           "RDB-PROTOCOL-0101",
			Category:       "protocol",
			Message:        "the RiffDB peer returned an invalid application response: " + secretRawErr,
			Operation:      "openfga_read_tuple_exact",
			Retryability:   "not_retryable",
			RecoveryAction: "inspect_peer_and_bindings",
			TraceID:        "trace-0123456789abcdef",
			IncidentID:     "incident-fedcba9876543210",
		},
	})

	// 1. Unary Check failure must return standard OpenFGA 500 internal_error envelope
	// and log bounded, redacted operator diagnostics.
	checkBody := fmt.Sprintf(
		`{"authorization_model_id":%q,"tuple_key":{"user":%q,"relation":"viewer","object":%q}}`,
		modelID, secretUser, secretObject,
	)
	checkStatus, checkRespBytes := doPost(fmt.Sprintf("/stores/%s/check", storeID), checkBody)
	require.Equal(t, http.StatusInternalServerError, checkStatus, string(checkRespBytes))
	require.Contains(t, string(checkRespBytes), `"code":"internal_error"`)

	// 2. Streaming StreamedListObjects failure over HTTP must also log bounded, redacted diagnostics.
	streamBody := fmt.Sprintf(
		`{"authorization_model_id":%q,"type":"document","relation":"viewer","user":%q}`,
		modelID, secretUser,
	)
	streamStatus, streamRespBytes := doPost(fmt.Sprintf("/stores/%s/streamed-list-objects", storeID), streamBody)
	require.Equal(t, http.StatusInternalServerError, streamStatus, string(streamRespBytes))
	require.Contains(t, string(streamRespBytes), `"code":"internal_error"`)

	// 3. Streaming StreamedListObjects failure over native gRPC wire protocol with a generic datastore error.
	ds.setReadErr(errors.New("raw backend failure: " + secretRawErr))
	grpcStreamReq := &openfgav1.StreamedListObjectsRequest{
		StoreId:              storeID,
		AuthorizationModelId: modelID,
		Type:                 "document",
		Relation:             "viewer",
		User:                 secretUser,
	}
	grpcStreamPayload, err := proto.Marshal(grpcStreamReq)
	require.NoError(t, err)
	var frame bytes.Buffer
	frame.WriteByte(0)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(grpcStreamPayload)))
	frame.Write(lenBuf[:])
	frame.Write(grpcStreamPayload)

	grpcReq, err := http.NewRequest(
		http.MethodPost,
		fmt.Sprintf("http://%s%s", grpcAddr, openfgav1.OpenFGAService_StreamedListObjects_FullMethodName),
		&frame,
	)
	require.NoError(t, err)
	grpcReq.Header.Set("Content-Type", "application/grpc")
	grpcReq.Header.Set("Authorization", "Bearer "+secretBearerToken)
	grpcResp, err := http.DefaultClient.Do(grpcReq)
	require.NoError(t, err)
	_, _ = io.ReadAll(grpcResp.Body)
	require.NoError(t, grpcResp.Body.Close())
	grpcStatus := grpcResp.Trailer.Get("Grpc-Status")
	if grpcStatus == "" {
		grpcStatus = grpcResp.Header.Get("Grpc-Status")
	}
	require.Equal(t, fmt.Sprintf("%d", openfgav1.InternalErrorCode_internal_error), grpcStatus)

	entries := recLog.snapshot()
	var checkDiag, httpStreamDiag, grpcStreamDiag *recordedLogEntry
	for i := range entries {
		entry := &entries[i]
		for _, val := range entry.Fields {
			str := fmt.Sprintf("%v", val)
			require.NotContains(t, str, secretBearerToken, "logged bearer credential")
			require.NotContains(t, str, secretUser, "logged tuple user")
			require.NotContains(t, str, secretObject, "logged tuple object")
			require.NotContains(t, str, secretRawErr, "logged raw error detail")
		}
		if entry.Level == "ERROR" && entry.Fields["grpc_method"] == "Check" {
			checkDiag = entry
		}
		if entry.Level == "ERROR" && entry.Fields["grpc_method"] == "StreamedListObjects" {
			if entry.Fields["error_code"] == "RDB-PROTOCOL-0101" {
				httpStreamDiag = entry
			} else if entry.Fields["error_code"] == "internal_error" {
				grpcStreamDiag = entry
			}
		}
	}
	require.NotNil(t, checkDiag, "expected ERROR diagnostic log for unary Check internal failure; got entries=%+v", entries)
	require.Equal(t, openfgaServiceName, checkDiag.Fields["grpc_service"])
	require.Equal(t, "unary", checkDiag.Fields["grpc_type"])
	require.Equal(t, storeID, checkDiag.Fields["store_id"])
	require.NotEmpty(t, checkDiag.Fields["request_id"])
	require.Equal(t, "RDB-PROTOCOL-0101", checkDiag.Fields["error_code"])
	require.Equal(t, "protocol", checkDiag.Fields["error_category"])
	require.Equal(t, "openfga_read_tuple_exact", checkDiag.Fields["riffdb_operation"])
	require.Equal(t, "not_retryable", checkDiag.Fields["retryability"])
	require.Equal(t, "inspect_peer_and_bindings", checkDiag.Fields["recovery_action"])
	require.Equal(t, "trace-0123456789abcdef", checkDiag.Fields["trace_id"])
	require.Equal(t, "incident-fedcba9876543210", checkDiag.Fields["incident_id"])

	require.NotNil(t, httpStreamDiag, "expected ERROR diagnostic log for HTTP StreamedListObjects internal failure; got entries=%+v", entries)
	require.Equal(t, openfgaServiceName, httpStreamDiag.Fields["grpc_service"])
	require.Equal(t, "server_stream", httpStreamDiag.Fields["grpc_type"])
	require.Equal(t, storeID, httpStreamDiag.Fields["store_id"])
	require.NotEmpty(t, httpStreamDiag.Fields["request_id"])
	require.Equal(t, "RDB-PROTOCOL-0101", httpStreamDiag.Fields["error_code"])

	require.NotNil(t, grpcStreamDiag, "expected ERROR diagnostic log for gRPC StreamedListObjects generic failure; got entries=%+v", entries)
	require.Equal(t, openfgaServiceName, grpcStreamDiag.Fields["grpc_service"])
	require.Equal(t, "server_stream", grpcStreamDiag.Fields["grpc_type"])
	require.Equal(t, storeID, grpcStreamDiag.Fields["store_id"])
	require.NotEmpty(t, grpcStreamDiag.Fields["request_id"])
	require.Equal(t, "internal_error", grpcStreamDiag.Fields["error_code"])
	require.Equal(t, "internal", grpcStreamDiag.Fields["error_category"])

	cancel()
	require.NoError(t, <-errCh)
}
