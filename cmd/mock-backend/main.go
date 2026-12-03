// Mock Backend for Fred
//
// This is a testing/development backend that simulates resource provisioning.
// It implements the full backend HTTP API but does NOT actually provision any
// real resources.
//
// IMPORTANT: The mock backend ignores the SKU field entirely. All provision
// requests create identical fake resources regardless of SKU. Connection
// details are deterministically generated from the lease UUID using SHA-256.
//
// For implementing a real backend, see BACKEND_GUIDE.md in the repository root.
//
// Usage:
//
//	MOCK_BACKEND_STORAGE_ID="your-stable-uuidv4" \
//	MOCK_BACKEND_CALLBACK_SECRET="replace-with-at-least-32-random-bytes" \
//	MOCK_BACKEND_ADDR="127.0.0.1:9000" ./mock-backend
//
// Environment Variables:
//
//	MOCK_BACKEND_ADDR             - Listen address (default: "127.0.0.1:9000")
//	MOCK_BACKEND_NAME             - Backend name for logging (default: "mock-backend")
//	MOCK_BACKEND_STORAGE_ID       - Stable canonical UUIDv4 for this mock storage (required)
//	MOCK_BACKEND_DELAY            - Simulated provisioning delay (default: "0s")
//	MOCK_BACKEND_CALLBACK_SECRET  - HMAC secret for inbound requests and callbacks (required, min 32 bytes)
//	MOCK_BACKEND_TLS_SKIP_VERIFY  - Skip TLS verification for callbacks (default: "false")
//	MOCK_BACKEND_TLS_CERT_FILE    - Optional inbound HTTPS certificate (requires key)
//	MOCK_BACKEND_TLS_KEY_FILE     - Optional inbound HTTPS key (requires certificate)
//	MOCK_BACKEND_CLIENT_TIMEOUT   - HTTP client timeout for callbacks (default: "10s")
//	MOCK_BACKEND_READ_TIMEOUT     - HTTP server read timeout (default: "15s")
//	MOCK_BACKEND_WRITE_TIMEOUT    - HTTP server write timeout (default: "15s")
//	MOCK_BACKEND_IDLE_TIMEOUT     - HTTP server idle timeout (default: "60s")
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/callbackurl"
	"github.com/manifest-network/fred/internal/config"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/mockbackend"
	"github.com/manifest-network/fred/internal/tlsconfig"
)

const (
	defaultMockBackendAddr        = "127.0.0.1:9000"
	mockBackendMaxRequestBodySize = 2 << 20 // 2 MiB; leaves headroom above providerd's 1 MiB tenant-body cap.
	mockBackendSignatureMaxAge    = 5 * time.Minute
)

func main() {
	// Configure logging
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	slog.SetDefault(logger)

	// Get configuration from environment
	addr := mockBackendAddr()

	name := os.Getenv("MOCK_BACKEND_NAME")
	if name == "" {
		name = "mock-backend"
	}

	storageID, err := backendidentity.Parse(os.Getenv("MOCK_BACKEND_STORAGE_ID"))
	if err != nil {
		slog.Error("MOCK_BACKEND_STORAGE_ID must be a stable canonical UUIDv4",
			"error", err,
		)
		os.Exit(1)
	}

	delayStr := os.Getenv("MOCK_BACKEND_DELAY")
	var delay time.Duration
	if delayStr != "" {
		var err error
		delay, err = time.ParseDuration(delayStr)
		if err != nil {
			slog.Error("invalid MOCK_BACKEND_DELAY", "error", err)
			os.Exit(1)
		}
		if delay < 0 {
			slog.Error("MOCK_BACKEND_DELAY cannot be negative", "value", delayStr)
			os.Exit(1)
		}
	}

	// Parse timeout configurations with defaults
	clientTimeout := parseDurationEnv("MOCK_BACKEND_CLIENT_TIMEOUT", 10*time.Second)
	readTimeout := parseDurationEnv("MOCK_BACKEND_READ_TIMEOUT", 15*time.Second)
	writeTimeout := parseDurationEnv("MOCK_BACKEND_WRITE_TIMEOUT", 15*time.Second)
	idleTimeout := parseDurationEnv("MOCK_BACKEND_IDLE_TIMEOUT", 60*time.Second)
	serverTLS, err := mockServerTLS(os.Getenv("MOCK_BACKEND_TLS_CERT_FILE"), os.Getenv("MOCK_BACKEND_TLS_KEY_FILE"))
	if err != nil {
		slog.Error("invalid mock backend HTTPS configuration", "error", err)
		os.Exit(1)
	}

	// Create mock backend
	mockBackend := mockbackend.New(mockbackend.Config{
		Name:           name,
		ProvisionDelay: delay,
	})

	// Create HTTP client for callbacks
	// By default, TLS verification is enabled. Set MOCK_BACKEND_TLS_SKIP_VERIFY=true
	// to skip verification (e.g., for self-signed certs in local testing).
	httpClient := &http.Client{
		Timeout: clientTimeout,
	}

	tlsSkipVerify := os.Getenv("MOCK_BACKEND_TLS_SKIP_VERIFY")
	if tlsSkipVerify == "true" || tlsSkipVerify == "1" {
		slog.Warn("TLS certificate verification is DISABLED for callbacks - do not use in production",
			"env_var", "MOCK_BACKEND_TLS_SKIP_VERIFY",
		)
		httpClient.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
		}
	}

	// The per-backend HMAC secret authenticates requests from providerd and
	// callbacks sent back to providerd.
	callbackSecret := os.Getenv("MOCK_BACKEND_CALLBACK_SECRET")
	if callbackSecret == "" {
		slog.Error("MOCK_BACKEND_CALLBACK_SECRET is required for backend request and callback authentication")
		os.Exit(1)
	}
	if len(callbackSecret) < hmacauth.MinSecretLength {
		slog.Error("MOCK_BACKEND_CALLBACK_SECRET must be at least 32 bytes")
		os.Exit(1)
	}

	// Create HTTP server
	server := &MockBackendServer{
		backend:        mockBackend,
		httpClient:     httpClient,
		callbackSecret: callbackSecret,
		name:           name,
		storageID:      storageID,
		writeTimeout:   writeTimeout,
		callbackURLs:   make(map[string]string),
	}

	// Set up a single callback function that routes by lease UUID
	mockBackend.SetCallbackFunc(server.handleCallback)

	httpServer := &http.Server{
		Addr:         addr,
		Handler:      server.Handler(),
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
		TLSConfig:    serverTLS,
	}

	// Start server
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("starting mock backend server",
			"addr", addr,
			"name", name,
			"delay", delay,
		)
		var serveErr error
		if serverTLS != nil {
			serveErr = httpServer.ListenAndServeTLS("", "")
		} else {
			serveErr = httpServer.ListenAndServe()
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			serverErr <- serveErr
		}
	}()

	// Wait for shutdown signal or server error
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-sigChan:
		slog.Info("shutting down...")
	case err := <-serverErr:
		slog.Error("server error, shutting down", "error", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		slog.Error("shutdown error", "error", err)
	}

	slog.Info("mock backend stopped")
}

func mockServerTLS(certFile, keyFile string) (*tls.Config, error) {
	if (certFile == "") != (keyFile == "") {
		return nil, errors.New("MOCK_BACKEND_TLS_CERT_FILE and MOCK_BACKEND_TLS_KEY_FILE must both be set or both empty")
	}
	if certFile == "" {
		return nil, nil
	}
	return tlsconfig.ServerConfig(certFile, keyFile, "", nil)
}

// MockBackendServer wraps the mock backend with HTTP handlers.
type MockBackendServer struct {
	backend        *mockbackend.Backend
	httpClient     *http.Client
	callbackSecret string // HMAC secret for verifying requests and signing callbacks
	name           string // backend name, set on callback payloads for per-backend metrics
	storageID      backendidentity.ID
	writeTimeout   time.Duration

	// Per-lease callback URLs to avoid race conditions with concurrent provisions
	callbackURLs   map[string]string
	callbackURLsMu sync.Mutex
}

// Handler exposes both the legacy read/side-effect paths used by an older
// provider and the upgraded-only identity-bound side-effect paths used by a
// current provider. The response header and optional expected-ID query let the
// provider prove every observation came from this configured mock lineage.
//
// The mock keeps its resources in memory and is development-only. Operators
// must persist MOCK_BACKEND_STORAGE_ID alongside its deployment configuration;
// changing it deliberately models replacing the mock's storage substrate.
func (s *MockBackendServer) Handler() http.Handler {
	mux := http.NewServeMux()
	protected := func(handler http.Handler) http.Handler {
		return s.authenticate(handler)
	}
	mux.Handle("POST /provision", protected(http.HandlerFunc(s.handleProvision)))
	mux.Handle("GET /info/{lease_uuid}", protected(http.HandlerFunc(s.handleGetInfo)))
	mux.Handle("POST /deprovision", protected(http.HandlerFunc(s.handleDeprovision)))
	mux.Handle("GET /provisions", protected(http.HandlerFunc(s.handleListProvisions)))
	mux.Handle("GET /provisions/{lease_uuid}", protected(http.HandlerFunc(s.handleGetProvision)))
	mux.Handle("GET /retentions", protected(http.HandlerFunc(s.handleListRetentions)))
	mux.Handle("GET /logs/{lease_uuid}", protected(backend.NewLogsHandler(http.HandlerFunc(s.handleGetLogs), 30*time.Second, s.writeTimeout)))

	// Operational endpoints remain public so local health and load probes do
	// not need the backend's authority-bearing HMAC key.
	mux.HandleFunc("GET /stats", s.handleStats)
	mux.HandleFunc("GET /health", s.handleHealth)

	bind := func(handler http.Handler) http.Handler {
		bound, err := backendidentity.RequireBoundPath(s.storageID, handler)
		if err != nil {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "mock backend storage identity unavailable", http.StatusServiceUnavailable)
			})
		}
		return bound
	}
	prefix := backendidentity.BoundPathPrefix + "{storage_id}"
	mux.Handle("POST "+prefix+"/provision", bind(protected(http.HandlerFunc(s.handleProvision))))
	mux.Handle("POST "+prefix+"/deprovision", bind(protected(http.HandlerFunc(s.handleDeprovision))))

	identityHandler, err := backendidentity.ResponseMiddleware(s.storageID, mux)
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "mock backend storage identity unavailable", http.StatusServiceUnavailable)
		})
	}
	return identityHandler
}

// authenticate verifies the same method/URI/body-bound HMAC envelope used by
// the production backends. It also caps bodies before buffering them, so an
// authenticated endpoint cannot be used for unbounded memory consumption.
func (s *MockBackendServer) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(s.callbackSecret) < hmacauth.MinSecretLength {
			slog.Error("mock backend request authentication unavailable")
			errorResponse(w, http.StatusServiceUnavailable, "request authentication unavailable")
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, mockBackendMaxRequestBodySize)

		signature := r.Header.Get(hmacauth.SignatureHeader)
		if signature == "" {
			slog.Warn("missing backend request signature", "remote", r.RemoteAddr, "path", r.URL.Path)
			errorResponse(w, http.StatusUnauthorized, "missing signature")
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			slog.Warn("failed to read backend request body", "error", err, "path", r.URL.Path)
			errorResponse(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}

		if err := hmacauth.VerifyRequest(
			s.callbackSecret,
			r,
			body,
			signature,
			mockBackendSignatureMaxAge,
		); err != nil {
			slog.Warn("backend request signature verification failed",
				"error", err,
				"remote", r.RemoteAddr,
				"path", r.URL.Path,
			)
			errorResponse(w, http.StatusUnauthorized, "invalid signature")
			return
		}

		r.Body = io.NopCloser(bytes.NewReader(body))
		next.ServeHTTP(w, r)
	})
}

// errorBody is the declared error envelope every backend must emit for a
// non-2xx response (BACKEND_GUIDE.md). Mirrors docker-backend's ErrorResponse,
// minus the discriminators mock-backend has no cause to set.
type errorBody struct {
	Error string `json:"error"`
}

// errorResponse writes the declared JSON error envelope
// ({"error": "..."}) that BACKEND_GUIDE.md specifies for every non-2xx
// response.
//
// mock-backend used http.Error here, which emits text/plain. fred's client
// could not parse that, so every mock-backend rejection took the raw-body
// fallback — the exact path ENG-620 removed. Keeping mock-backend on-contract
// means dev and E2E exercise the shipped envelope rather than a fallback that
// no longer exists.
func errorResponse(w http.ResponseWriter, status int, message string) {
	encoded, err := json.Marshal(errorBody{Error: message})
	if err != nil {
		http.Error(w, `{"error":"internal encoding error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(encoded)
}

func (s *MockBackendServer) handleProvision(w http.ResponseWriter, r *http.Request) {
	var req backend.ProvisionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		errorResponse(w, http.StatusBadRequest, fmt.Sprintf("invalid request: %v", err))
		return
	}

	// Validate required fields
	if req.LeaseUUID == "" {
		errorResponse(w, http.StatusBadRequest, "lease_uuid is required")
		return
	}
	if req.CallbackURL == "" {
		errorResponse(w, http.StatusBadRequest, "callback_url is required")
		return
	}
	if len(req.Items) == 0 {
		errorResponse(w, http.StatusBadRequest, "items is required")
		return
	}

	// Log provision request with payload details
	logAttrs := []any{
		"lease_uuid", req.LeaseUUID,
		"tenant", req.Tenant,
		"sku", req.RoutingSKU(),
		"quantity", req.TotalQuantity(),
		"has_payload", len(req.Payload) > 0,
	}
	if len(req.Payload) > 0 {
		logAttrs = append(logAttrs,
			"payload_size", len(req.Payload),
			"payload_base64", base64.StdEncoding.EncodeToString(req.Payload),
		)
		if req.PayloadHash != "" {
			logAttrs = append(logAttrs, "payload_hash", req.PayloadHash)
		}
	}
	slog.Info("provision request", logAttrs...)

	// Validate callback URL format and store for this lease (thread-safe)
	if _, err := callbackurl.ParseEndpoint(req.CallbackURL); err != nil {
		errorResponse(w, http.StatusBadRequest, "invalid callback_url: must be a valid http/https URL")
		return
	}
	s.callbackURLsMu.Lock()
	s.callbackURLs[req.LeaseUUID] = req.CallbackURL
	s.callbackURLsMu.Unlock()

	if err := s.backend.Provision(r.Context(), req); err != nil {
		// Clean up callback URL on error
		s.callbackURLsMu.Lock()
		delete(s.callbackURLs, req.LeaseUUID)
		s.callbackURLsMu.Unlock()

		if errors.Is(err, backend.ErrAlreadyProvisioned) {
			errorResponse(w, http.StatusConflict, err.Error())
			return
		}
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(backend.ProvisionResponse{
		ProvisionID: req.LeaseUUID,
	}); err != nil {
		slog.Error("failed to encode provision response", "error", err)
	}
}

func (s *MockBackendServer) handleGetInfo(w http.ResponseWriter, r *http.Request) {
	leaseUUID := r.PathValue("lease_uuid")
	if leaseUUID == "" {
		errorResponse(w, http.StatusBadRequest, "lease_uuid is required")
		return
	}

	info, err := s.backend.GetInfo(r.Context(), leaseUUID)
	if err != nil {
		if errors.Is(err, backend.ErrNotProvisioned) {
			errorResponse(w, http.StatusNotFound, "not provisioned")
			return
		}
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(info); err != nil {
		slog.Error("failed to encode info response", "error", err)
	}
}

func (s *MockBackendServer) handleDeprovision(w http.ResponseWriter, r *http.Request) {
	var req struct {
		LeaseUUID string `json:"lease_uuid"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		errorResponse(w, http.StatusBadRequest, fmt.Sprintf("invalid request: %v", err))
		return
	}

	slog.Info("deprovision request", "lease_uuid", req.LeaseUUID)

	if err := s.backend.Deprovision(r.Context(), req.LeaseUUID); err != nil {
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	// Clean up callback URL
	s.callbackURLsMu.Lock()
	delete(s.callbackURLs, req.LeaseUUID)
	s.callbackURLsMu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *MockBackendServer) handleListProvisions(w http.ResponseWriter, r *http.Request) {
	// If lease_uuid query params are present, switch to the filtered subset path.
	// Same wire shape as the unfiltered path; always returns 200 (possibly empty).
	if uuids, ok := r.URL.Query()["lease_uuid"]; ok {
		if len(uuids) == 0 || len(uuids) > backend.MaxLookupUUIDs {
			errorResponse(w, http.StatusBadRequest, fmt.Sprintf("lease_uuid count must be between 1 and %d", backend.MaxLookupUUIDs))
			return
		}
		for _, u := range uuids {
			if !config.IsValidUUID(u) {
				errorResponse(w, http.StatusBadRequest, "invalid lease_uuid")
				return
			}
		}

		provisions, err := s.backend.LookupProvisions(r.Context(), uuids)
		if err != nil {
			errorResponse(w, http.StatusInternalServerError, err.Error())
			return
		}
		if provisions == nil {
			provisions = []backend.ProvisionInfo{}
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(backend.ListProvisionsResponse{
			Provisions: provisions,
		}); err != nil {
			slog.Error("failed to encode provisions response", "error", err)
		}
		return
	}

	limit, cont, perr := backend.ParsePageParams(r.URL.Query())
	if perr != nil {
		errorResponse(w, http.StatusBadRequest, perr.Error())
		return
	}

	provisions, err := s.backend.ListProvisions(r.Context())
	if err != nil {
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	page, next := backend.PaginateProvisions(provisions, cont, limit)
	// Serialize as [] not null even if empty. PaginateProvisions returns non-nil
	// today; this mirrors the lease_uuid branch above and stays defensive.
	if page == nil {
		page = []backend.ProvisionInfo{}
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(backend.ListProvisionsResponse{
		Provisions: page,
		Continue:   next,
	}); err != nil {
		slog.Error("failed to encode provisions response", "error", err)
	}
}

func (s *MockBackendServer) handleGetProvision(w http.ResponseWriter, r *http.Request) {
	leaseUUID := r.PathValue("lease_uuid")
	if leaseUUID == "" {
		errorResponse(w, http.StatusBadRequest, "lease_uuid is required")
		return
	}

	info, err := s.backend.GetProvision(r.Context(), leaseUUID)
	if err != nil {
		if errors.Is(err, backend.ErrNotProvisioned) {
			errorResponse(w, http.StatusNotFound, "not provisioned")
			return
		}
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(info); err != nil {
		slog.Error("failed to encode provision response", "error", err)
	}
}

// handleListRetentions serves GET /retentions, the keyset-paginated set of
// leases whose data this backend retains (ENG-333 restore affinity).
//
// Its absence was not cosmetic: fred's client errors on any non-200
// (client.go fetchRetentionsPage), so a mock-backend fleet left every backend
// permanently unanswered in fetchAllRetentions, which silently short-circuited
// the reconciler's placement pruner. Any test asserting "placement records
// survived" against this binary passed for the wrong reason.
func (s *MockBackendServer) handleListRetentions(w http.ResponseWriter, r *http.Request) {
	limit, cont, perr := backend.ParsePageParams(r.URL.Query())
	if perr != nil {
		errorResponse(w, http.StatusBadRequest, perr.Error())
		return
	}

	retentions, err := s.backend.ListRetentions(r.Context())
	if err != nil {
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	page, next := backend.PaginateRetentions(retentions, cont, limit)
	// Serialize as [] not null even if empty, mirroring handleListProvisions.
	if page == nil {
		page = []backend.RetainedLease{}
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(backend.ListRetentionsResponse{
		Retentions: page,
		Continue:   next,
	}); err != nil {
		slog.Error("failed to encode retentions response", "error", err)
	}
}

// handleStats serves GET /stats, the load snapshot the router uses to pick the
// least-loaded backend. A snapshot set programmatically is returned as-is; with
// none set the mock backend reports nil and this synthesizes a zero-valued snapshot,
// which fred reads as "no usable signal" (LoadStats.CPUAllocatedRatio ok=false)
// and which leaves the backend out of the load comparison. That is the honest
// answer for a backend with no real capacity; what it is not is a 404, which
// fred would count as a failure.
func (s *MockBackendServer) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.backend.GetLoadStats(r.Context())
	if err != nil {
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}
	if stats == nil {
		stats = &backend.LoadStats{}
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(stats); err != nil {
		slog.Error("failed to encode stats response", "error", err)
	}
}

func (s *MockBackendServer) handleGetLogs(w http.ResponseWriter, r *http.Request) {
	leaseUUID := r.PathValue("lease_uuid")
	if leaseUUID == "" {
		errorResponse(w, http.StatusBadRequest, "lease_uuid is required")
		return
	}

	tail := 100
	if tailStr := r.URL.Query().Get("tail"); tailStr != "" {
		if n, err := strconv.Atoi(tailStr); err == nil && n > 0 {
			tail = n
		}
	}

	logs, err := s.backend.GetLogs(r.Context(), leaseUUID, tail)
	if err != nil {
		if errors.Is(err, backend.ErrNotProvisioned) {
			errorResponse(w, http.StatusNotFound, "not provisioned")
			return
		}
		errorResponse(w, http.StatusInternalServerError, err.Error())
		return
	}

	response, err := backend.NewLogResponse(logs)
	if err != nil {
		errorResponse(w, http.StatusInternalServerError, "invalid log response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := response.WriteJSON(w); err != nil {
		slog.Error("failed to encode logs response", "error", err)
	}
}

func (s *MockBackendServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
}

// handleCallback is called by the mock backend when provisioning completes.
// It looks up the callback URL for the lease and sends the callback.
func (s *MockBackendServer) handleCallback(payload backend.CallbackPayload) {
	s.callbackURLsMu.Lock()
	callbackURL, exists := s.callbackURLs[payload.LeaseUUID]
	if exists {
		// Remove from map after retrieving (callback is one-time)
		delete(s.callbackURLs, payload.LeaseUUID)
	}
	s.callbackURLsMu.Unlock()

	if !exists || callbackURL == "" {
		slog.Debug("no callback URL for lease", "lease_uuid", payload.LeaseUUID)
		return
	}

	payload.Backend = s.name
	payload.BackendStorageID = s.storageID.String()
	s.sendCallback(callbackURL, payload)
}

func (s *MockBackendServer) sendCallback(callbackURL string, payload backend.CallbackPayload) {
	body, err := json.Marshal(payload)
	if err != nil {
		slog.Error("failed to marshal callback payload", "error", err)
		return
	}

	slog.Info("sending callback",
		"lease_uuid", payload.LeaseUUID,
		"status", payload.Status,
	)

	req, err := http.NewRequest(http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		slog.Error("failed to create callback request", "error_type", fmt.Sprintf("%T", err), "lease_uuid", payload.LeaseUUID)
		return
	}

	// Compute HMAC signature after the request is built so the signed
	// canonical string includes the same method + URI the verifier will see.
	signature := s.computeSignature(req.Method, req.URL.RequestURI(), body)

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fred-Signature", signature)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		slog.Error("failed to send callback", "error_type", fmt.Sprintf("%T", err), "lease_uuid", payload.LeaseUUID)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		slog.Error("callback returned error", "status", resp.StatusCode, "lease_uuid", payload.LeaseUUID)
		return
	}

	slog.Info("callback sent successfully", "lease_uuid", payload.LeaseUUID)
}

// computeSignature computes the HMAC-SHA256 signature for the given request
// shape. method and uri must match what the verifier will see on the wire
// (typically req.Method and req.URL.RequestURI() after the *http.Request
// is built). Format: "t=<unix-timestamp>,sha256=<hex-encoded-hmac>".
//
// The HMAC is computed over the canonical string
// "<timestamp>\n<method>\n<uri>\n<hex(sha256(body))>", which binds the
// timestamp, HTTP method, URI, and body hash together — preventing
// cross-endpoint replay of captured signatures.
//
// NOTE: This implementation is intentionally standalone (not imported from
// internal/hmacauth) because this file serves as a reference for external
// backend implementers who cannot import Fred's internal packages. See
// BACKEND_GUIDE.md for the portable implementation.
func (s *MockBackendServer) computeSignature(method, uri string, payload []byte) string {
	timestamp := time.Now().Unix()
	bodyHash := sha256.Sum256(payload) // sha256.Sum256(nil) is well-defined
	signed := fmt.Sprintf("%d\n%s\n%s\n%x", timestamp, method, uri, bodyHash[:])

	mac := hmac.New(sha256.New, []byte(s.callbackSecret))
	mac.Write([]byte(signed))
	sig := hex.EncodeToString(mac.Sum(nil))

	return fmt.Sprintf("t=%d,sha256=%s", timestamp, sig)
}

func mockBackendAddr() string {
	if addr := os.Getenv("MOCK_BACKEND_ADDR"); addr != "" {
		return addr
	}
	return defaultMockBackendAddr
}

// parseDurationEnv parses a duration from an environment variable with a default fallback.
// Non-positive values are rejected to prevent accidentally disabling timeouts.
func parseDurationEnv(key string, defaultVal time.Duration) time.Duration {
	val := os.Getenv(key)
	if val == "" {
		return defaultVal
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		slog.Error("invalid duration", "env", key, "value", val, "error", err)
		os.Exit(1)
	}
	if d <= 0 {
		slog.Error("duration must be positive", "env", key, "value", val)
		os.Exit(1)
	}
	return d
}
