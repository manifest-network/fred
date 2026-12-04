package mockbackend

// GetMockProvision returns a copy of the raw internal provision record
// for leaseUUID, and whether one exists. It reads the map directly so a
// test can assert on stored state as stored -- unlike GetProvision,
// which narrows the record to a ProvisionInfo and turns a miss into an
// ErrNotProvisioned rather than a false.
func (m *Backend) GetMockProvision(leaseUUID string) (*mockProvision, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, exists := m.provisions[leaseUUID]
	if !exists {
		return nil, false
	}

	// Return a copy
	copy := *p
	return &copy, true
}
