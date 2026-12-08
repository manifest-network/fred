// Package watcher detects cross-provider credit depletion and triggers our
// own withdrawal in response.
//
// # Why this exists
//
// Tenants commonly run leases on multiple providers from a shared credit
// balance. When a different provider's withdrawal finds a tenant's credit
// exhausted, the chain closes that provider's leases of the tenant and emits a
// lease_auto_closed event for each. Our leases of the same tenant keep
// running, unpaid, until a settlement of our own finds the credit exhausted
// too. Without intervention, that is the next scheduled withdrawal cycle.
//
// The Watcher subscribes to the chain event stream alongside the main event
// bridge and, when a lease_auto_closed event arrives for a tenant we share,
// invokes the WithdrawTrigger to bring an immediate withdrawal forward.
//
// # Tenant set
//
// The set of tenants we share with is seeded at startup from
// GetActiveLeasesByProvider, lease by lease. A tenant leaves it when the last
// of those leases is closed or auto-closed. An event for any other lease
// leaves it unchanged: a lease acknowledged after startup, or a pending lease
// the chain expires. New leases acknowledged after startup are not
// added to the live set — they are picked up on the next restart. This is
// intentional: the watcher is a best-effort fast-path for cross-provider
// events; the periodic withdrawal scheduler is the authoritative backstop.
//
// # Fan-out
//
// The watcher receives events through its own buffered channel from the
// EventSubscriber's fan-out, independently of the provisioner's event
// bridge. A slow watcher cannot block lease provisioning.
package watcher
