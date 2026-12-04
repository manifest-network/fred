// Package mockbackend is the in-memory backend behind the mock-backend
// development binary, and the fake backend that tests of other packages
// drive. No released binary links it: the mock-backend binary is built for
// local stacks and E2E only.
package mockbackend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/manifest-network/fred/internal/backend"

	"github.com/manifest-network/fred/internal/backendidentity"
)

// Backend is an in-memory backend for testing.
// It simulates provisioning with configurable delays.
type Backend struct {
	name string

	// Configuration
	provisionDelay time.Duration

	// State
	provisions map[string]*mockProvision
	mu         sync.Mutex

	// Callbacks to simulate async provisioning
	callbackFunc func(backend.CallbackPayload)

	// loadStats is returned by GetLoadStats. nil = simulate a backend that
	// exposes no usable load signal (exercises the router's round-robin fallback).
	loadStats *backend.LoadStats

	// retentions is returned by ListRetentions. nil/empty = no retained leases.
	retentions []backend.RetainedLease

	// Failure injection: returned verbatim by GetLoadStats when non-nil, so a
	// test can simulate a backend that answers some calls and fails others.
	// Without it the mock cannot fail at all, which makes any "one backend did
	// not answer" scenario unconstructible.
	loadStatsErr error
	storageID    backendidentity.ID
}

type mockProvision struct {
	LeaseUUID    string
	ProviderUUID string
	Tenant       string
	SKU          string
	Quantity     int                     // Number of units provisioned
	Status       backend.ProvisionStatus // see ProvisionStatus* constants
	CreatedAt    time.Time
	Payload      []byte
	PayloadHash  string
}

// Config configures a mock backend.
type Config struct {
	Name           string
	ProvisionDelay time.Duration // Simulated provisioning time
}

// New creates a new mock backend for testing.
func New(cfg Config) *Backend {
	name := cfg.Name
	if name == "" {
		name = "mock"
	}

	digest := sha256.Sum256([]byte("fred-mock-backend-storage:" + name))
	digest[6] = (digest[6] & 0x0f) | 0x40
	digest[8] = (digest[8] & 0x3f) | 0x80
	storageID, err := backendidentity.Parse(fmt.Sprintf("%x-%x-%x-%x-%x",
		digest[0:4], digest[4:6], digest[6:8], digest[8:10], digest[10:16]))
	if err != nil {
		panic("derive mock backend storage identity: " + err.Error())
	}
	return &Backend{
		name:           name,
		provisionDelay: cfg.ProvisionDelay,
		provisions:     make(map[string]*mockProvision),
		storageID:      storageID,
	}
}

// SetCallbackFunc sets the function to call when provisioning completes.
// This simulates the backend calling fred's callback endpoint.
func (m *Backend) SetCallbackFunc(fn func(backend.CallbackPayload)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callbackFunc = fn
}

// SetLoadStats configures the snapshot returned by GetLoadStats. Pass nil to
// simulate a backend with no usable load signal.
func (m *Backend) SetLoadStats(stats *backend.LoadStats) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loadStats = stats
}

// SetGetLoadStatsErr makes GetLoadStats fail with err (nil clears it).
//
// Distinct from SetLoadStats(nil) at the API boundary — "could not be asked"
// versus "answered, with nothing usable" — but note that RouteForProvision
// currently collapses the two: either one leaves the candidate out of the load
// comparison, and round-robin is reached only when NO candidate has usable
// stats (router.go RouteForProvision). Use this to exercise the error path
// itself, not to produce a different routing outcome.
func (m *Backend) SetGetLoadStatsErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loadStatsErr = err
}

// GetLoadStats returns the configured load snapshot (a copy, so callers cannot
// mutate mock state), or (nil, nil) when unset.
func (m *Backend) GetLoadStats(_ context.Context) (*backend.LoadStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadStatsErr != nil {
		return nil, m.loadStatsErr
	}
	if m.loadStats == nil {
		return nil, nil
	}
	cp := *m.loadStats
	return &cp, nil
}

// SetRetentions configures the slice returned by ListRetentions.
func (m *Backend) SetRetentions(r []backend.RetainedLease) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retentions = r
}

// ListRetentions returns the configured retained leases (a copy), or an empty
// non-nil slice when unset.
func (m *Backend) ListRetentions(_ context.Context) ([]backend.RetainedLease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]backend.RetainedLease, len(m.retentions))
	copy(out, m.retentions)
	return out, nil
}

func (m *Backend) ListRetentionsWithIdentity(
	ctx context.Context,
) ([]backend.RetainedLease, backendidentity.ID, error) {
	retentions, err := m.ListRetentions(ctx)
	return retentions, m.storageID, err
}

// Name returns the backend's name.
func (m *Backend) Name() string {
	return m.name
}

// Provision simulates starting a provision operation.
func (m *Backend) Provision(ctx context.Context, req backend.ProvisionRequest) error {
	m.mu.Lock()

	// Check if already provisioned
	if _, exists := m.provisions[req.LeaseUUID]; exists {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", backend.ErrAlreadyProvisioned, req.LeaseUUID)
	}

	// Create provision record
	provision := &mockProvision{
		LeaseUUID:    req.LeaseUUID,
		ProviderUUID: req.ProviderUUID,
		Tenant:       req.Tenant,
		SKU:          req.RoutingSKU(),
		Quantity:     req.TotalQuantity(),
		Status:       backend.ProvisionStatusProvisioning,
		CreatedAt:    time.Now(),
		Payload:      req.Payload,
		PayloadHash:  req.PayloadHash,
	}
	m.provisions[req.LeaseUUID] = provision

	callbackFn := m.callbackFunc
	delay := m.provisionDelay
	m.mu.Unlock()

	// Only auto-transition to "ready" if delay or callback is configured.
	// This allows tests to verify the "provisioning" state when neither is set.
	if delay > 0 || callbackFn != nil {
		go func() {
			if delay > 0 {
				time.Sleep(delay)
			}

			m.mu.Lock()
			p, exists := m.provisions[req.LeaseUUID]
			if !exists {
				m.mu.Unlock()
				return // Deprovisioned while provisioning
			}
			p.Status = backend.ProvisionStatusReady
			m.mu.Unlock()

			// Send callback
			if callbackFn != nil {
				callbackFn(backend.CallbackPayload{
					LeaseUUID: req.LeaseUUID,
					Status:    backend.CallbackStatusSuccess,
					Backend:   m.name,
				})
			}
		}()
	}

	return nil
}

// GetInfo returns mock lease information including connection details.
func (m *Backend) GetInfo(ctx context.Context, leaseUUID string) (*backend.LeaseInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	provision, exists := m.provisions[leaseUUID]
	if !exists {
		return nil, backend.ErrNotProvisioned
	}

	if provision.Status != backend.ProvisionStatusReady {
		return nil, backend.ErrNotProvisioned
	}

	// Generate deterministic connection details from UUID
	hash := sha256.Sum256([]byte(leaseUUID))
	hostSuffix := hex.EncodeToString(hash[:4])

	info := backend.LeaseInfo{
		Host:     fmt.Sprintf("mock-%s.example.com", hostSuffix),
		Protocol: "https",
		Metadata: map[string]string{
			"backend":    m.name,
			"lease_uuid": leaseUUID,
			"tenant":     provision.Tenant,
			"sku":        provision.SKU,
			"token":      hex.EncodeToString(hash[4:20]),
		},
	}
	return &info, nil
}

// Deprovision removes a provision.
func (m *Backend) Deprovision(ctx context.Context, leaseUUID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.provisions, leaseUUID)
	return nil
}

// provisionInfoFrom builds a ProvisionInfo from a stored mockProvision,
// populating every field Backend tracks. Centralized so ListProvisions
// and LookupProvisions stay in sync.
func provisionInfoFrom(p *mockProvision) backend.ProvisionInfo {
	return backend.ProvisionInfo{
		LeaseUUID:    p.LeaseUUID,
		ProviderUUID: p.ProviderUUID,
		Tenant:       p.Tenant,
		Status:       p.Status,
		CreatedAt:    p.CreatedAt,
		SKU:          p.SKU,
		Quantity:     p.Quantity,
	}
}

// ListProvisions returns all provisions.
func (m *Backend) ListProvisions(ctx context.Context) ([]backend.ProvisionInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]backend.ProvisionInfo, 0, len(m.provisions))
	for _, p := range m.provisions {
		result = append(result, provisionInfoFrom(p))
	}

	return result, nil
}

func (m *Backend) ListProvisionsWithIdentity(
	ctx context.Context,
) ([]backend.ProvisionInfo, backendidentity.ID, error) {
	provisions, err := m.ListProvisions(ctx)
	return provisions, m.storageID, err
}

// LookupProvisions returns provision info for the requested lease UUIDs.
// Missing leases are absent from the returned slice.
func (m *Backend) LookupProvisions(ctx context.Context, uuids []string) ([]backend.ProvisionInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]backend.ProvisionInfo, 0, len(uuids))
	for _, uuid := range uuids {
		if p, ok := m.provisions[uuid]; ok {
			result = append(result, provisionInfoFrom(p))
		}
	}

	return result, nil
}

// Health always reports healthy: the mock holds its state in memory and has
// no dependency that can be unreachable.
func (m *Backend) Health(ctx context.Context) error {
	return nil
}

// RefreshState is a no-op for mock backend.
func (m *Backend) RefreshState(ctx context.Context) error {
	return nil
}

// GetProvision returns status information for a single provision (Backend interface).
func (m *Backend) GetProvision(ctx context.Context, leaseUUID string) (*backend.ProvisionInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, exists := m.provisions[leaseUUID]
	if !exists {
		return nil, backend.ErrNotProvisioned
	}

	return &backend.ProvisionInfo{
		LeaseUUID:    p.LeaseUUID,
		ProviderUUID: p.ProviderUUID,
		Tenant:       p.Tenant,
		Status:       p.Status,
		CreatedAt:    p.CreatedAt,
	}, nil
}

// GetLogs returns empty logs for mock backend (Backend interface).
func (m *Backend) GetLogs(ctx context.Context, leaseUUID string, tail int) (map[string]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.provisions[leaseUUID]; !exists {
		return nil, backend.ErrNotProvisioned
	}

	return map[string]string{"0": "mock log output\n"}, nil
}

// Restart is a no-op for mock backend.
func (m *Backend) Restart(ctx context.Context, req backend.RestartRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.provisions[req.LeaseUUID]; !exists {
		return backend.ErrNotProvisioned
	}
	return nil
}

// Update is a no-op for mock backend.
func (m *Backend) Update(ctx context.Context, req backend.UpdateRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.provisions[req.LeaseUUID]; !exists {
		return backend.ErrNotProvisioned
	}
	return nil
}

// Restore is a no-op for mock backend — returns ErrNotRetained unless the
// source lease exists in the provisions map (simulating "has retained data").
func (m *Backend) Restore(ctx context.Context, req backend.RestoreRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.provisions[req.FromLeaseUUID]; !exists {
		return backend.ErrNotRetained
	}
	return nil
}

// ReconcileCustomDomain is a no-op for mock backend.
func (m *Backend) ReconcileCustomDomain(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
	return nil
}

// GetReleases returns empty releases for mock backend.
func (m *Backend) GetReleases(ctx context.Context, leaseUUID string) ([]backend.ReleaseInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.provisions[leaseUUID]; !exists {
		return nil, backend.ErrNotProvisioned
	}
	return nil, nil
}

// SetProvisionStatus manually sets a provision's status (for testing).
func (m *Backend) SetProvisionStatus(leaseUUID string, status backend.ProvisionStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if p, exists := m.provisions[leaseUUID]; exists {
		p.Status = status
	}
}

// Clear removes all provisions (for testing).
func (m *Backend) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.provisions = make(map[string]*mockProvision)
}
