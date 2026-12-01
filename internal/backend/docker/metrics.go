package docker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/metrics/background"
)

const (
	metricsNamespace = "fred"
	metricsSubsystem = "docker_backend"
)

// Phase labels for replacePhaseDurationSeconds. They name the timed sub-steps
// of maintenance physical execution plus restore-only volume adoption.
// Source compensation is outside this histogram. Kept as
// constants so the production instrumentation and the dashboard/tests cannot
// drift on a string typo.
const (
	phaseAdopt         = "adopt"          // restore-only: rename retained → canonical volumes
	phaseImageSetup    = "image_setup"    // inspect image VOLUMEs / user / writable paths
	phaseVolumeSetup   = "volume_setup"   // materialize roots, reserve/drain writers, prepare/chown binds
	phaseComposeUp     = "compose_up"     // protected Compose create/start and launch receipt settlement
	phaseVerifyStartup = "verify_startup" // health-wait / fixed startup verification
)

// Skip reasons for retentionOrphanSkipsTotal (ENG-370), bound in series.go.
const (
	orphanSkipListError  = "list_error"  // complete ListForProof failed, including uncertain root identity (fail-safe skip)
	orphanSkipRaced      = "raced"       // record no longer ACTIVE-and-present at delete time: concurrently restore-claimed (active→restoring) OR already removed (e.g. cap-eviction) — benign, another path owns it
	orphanSkipDisabled   = "disabled"    // retention_orphan_confirmations == 0 (kill-switch)
	orphanSkipStoreError = "store_error" // retentionStore.List() failed (fail-safe skip)
)

// Skip reasons for retentionReapSkipsTotal (ENG-659) — the reaping finalizer's
// destroy-time ownership re-check, bound in series.go.
const (
	reapSkipClaimUnreadable = "claim_unreadable" // retentionStore.List() failed → ownership unprovable → destroy nothing this pass (fail-safe)
	// reapSkipOwnerClaimed means a tombstoned namespace belongs to a live provision
	// (ENG-658). It clears only when the owning lease is next closed cleanly; there is no
	// restore to unblock.
	reapSkipOwnerClaimed = "owner_claimed"
)

// Outcomes for retentionSweepTotal (ENG-680). Exactly one of these is recorded per
// periodic sweep pass, which is what makes the sum across them a liveness heartbeat.
const (
	sweepOutcomeSuccess = "success" // every stage completed
	// sweepOutcomeError: at least one stage failed. Deliberately NOT described as "the
	// retention store is degraded" — that is the common cause, not the only one. The orphan
	// reconcile also returns a failed VOLUME-ROOT enumeration (its G1 gate), so this fires
	// with a perfectly healthy retention.db when the volume root is unreadable. The joined
	// error is the authoritative discriminator: it prefixes each failure with its stage.
	sweepOutcomeError = "error"
)

// Reasons a destroy was refused; see destroySite.
const (
	destroyRefusedClaimed     = "claimed"
	destroyRefusedUnreadable  = "claims_unreadable"
	destroyRefusedNoDestroyer = "no_destroyer"
)

// Outcome labels for teardownFallbackTotal; see teardownOperation. All current
// paths retain exact authority and accounting on failed cleanup. Ordinary
// durable recovery retries in-process. An ambiguous live provision worker can
// still fail-stop; its next process resumes from the retained intent.
const (
	teardownOutcomeRecovered = "recovered" // recovery proved destination containers absent
	teardownOutcomeFailed    = "failed"    // a container may still be running (removal or discovery failed)
)

// Check labels for retentionCapCheckFailedTotal — the retention cap check that
// failed open on a store error (fail-open is data-safe but must be alertable).
// This set deliberately EXTENDS the spec §6.4 enumeration (evict|breach|bound)
// with refuse_get so that EVERY store-read fail-open in a cap decision is counted
// — including the existing-record Get guard in shouldRefuseRetention, which the
// spec's three-way enumeration omitted.
const (
	capCheckEvict     = "evict"      // an eviction pass's snapshot/CAS store error
	capCheckBreach    = "breach"     // the disk-gate List() read error (breachRetentionCaps)
	capCheckBound     = "bound"      // the partition-bound snapshot read error (boundPartition)
	capCheckRefuseGet = "refuse_get" // the existing-record Get read error (shouldRefuseRetention)
)

// Outcome labels for volumeDeleteOutcomesTotal, one per XFS delete-stage
// cleanup attempt (ENG-1117).
const (
	volumeDeleteOutcomeCompleted    = "completed"
	volumeDeleteOutcomeHeldRemoval  = "held_removal"
	volumeDeleteOutcomeHeldUnsized  = "held_unsized"
	volumeDeleteOutcomeHeldResidual = "held_residual"
	volumeDeleteOutcomeLatched      = "latched"
)

var (
	imageGCTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace, Subsystem: metricsSubsystem,
		Name: "image_gc_total", Help: "Image collection decisions and removed images",
	}, []string{"outcome"})
	imageImportPendingBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: metricsSubsystem,
		Name: "image_import_pending_bytes", Help: "Durable outstanding image import allocation, including unknown completion",
	})
	imageUnpinnedGenerations = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace, Subsystem: metricsSubsystem,
		Name: "image_unpinned_generations", Help: "Required manifest generations with missing image pins by durable authority kind",
	}, []string{"kind"})
	// provisionsTotal tracks the total number of provision attempts by outcome.
	provisionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "provisions_total",
		Help:      "Total number of provision attempts",
	}, []string{"outcome"})

	// deprovisionsTotal tracks the total number of deprovision operations.
	deprovisionsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "deprovisions_total",
		Help:      "Total number of deprovision operations",
	})

	// activeProvisions tracks the current number of active provisions.
	activeProvisions = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "active_provisions",
		Help:      "Current number of active provisions",
	})

	// resourceCPUAllocatedRatio tracks the ratio of allocated to total CPU.
	resourceCPUAllocatedRatio = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "resource_cpu_allocated_ratio",
		Help:      "Ratio of allocated CPU to total CPU",
	})

	// resourceMemoryAllocatedRatio tracks the ratio of allocated to total memory.
	resourceMemoryAllocatedRatio = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "resource_memory_allocated_ratio",
		Help:      "Ratio of allocated memory to total memory",
	})

	// resourceDiskAllocatedRatio tracks the ratio of allocated to total disk.
	resourceDiskAllocatedRatio = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "resource_disk_allocated_ratio",
		Help:      "Ratio of allocated disk to total disk",
	})

	// provisionDurationSeconds tracks the end-to-end provision time.
	provisionDurationSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "provision_duration_seconds",
		Help:      "End-to-end provision duration in seconds",
		Buckets:   prometheus.ExponentialBuckets(0.5, 2, 12), // 0.5s to ~17min
	})

	// callbackDeliveryTotal tracks callback delivery outcomes.
	callbackDeliveryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "callback_delivery_total",
		Help:      "Total number of callback delivery attempts by outcome",
	}, []string{"outcome"})

	// callbackStoreErrorsTotal tracks failures reading or writing durable
	// callback evidence, including fail-closed interrupted-operation recovery.
	callbackStoreErrorsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "callback_store_errors_total",
		Help:      "Total failures accessing durable callback evidence, including interrupted-operation recovery.",
	})

	// These are attempts, not distinct leases; labels describe a closed set of
	// recovery branches or reclamation results rather than tenant identities.
	maintenanceReceiptsUnverifiableTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "maintenance_receipts_unverifiable_total",
		Help:      "Failed maintenance receipts, per recovery pass, whose target release could not be verified; each grants no cleanup authority and its late container is kept",
	})
	maintenanceExpiredTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "maintenance_expired_total",
		Help:      "Provider restarts and updates refused because they are older than their lease's retained maintenance history",
	})
	maintenanceRecoveryDeferredTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "maintenance_recovery_deferred_total",
		Help:      "Maintenance recovery attempts deferred by lease-local observation conflicts while retaining exact intent authority",
	})
	operationRecoveryDeferredTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "operation_recovery_deferred_total",
		Help:      "Provision and restore recovery attempts deferred because the lease's evidence could not be classified; the journal row keeps the lease fenced and the next pass retries it",
	})
	maintenanceReadinessPendingTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "maintenance_readiness_pending_total",
		Help:      "Maintenance recovery readiness deferrals by bounded recovery branch; retries are counted again",
	}, []string{"branch"})
	networkReclamationTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "network_reclamation_total",
		Help:      "Network reclamation outcomes: removed, absent, in_use, lease_active, lease_busy, tenant_active, error, list_error, or budget_exhausted",
	}, []string{"outcome"})

	// runtimeStaleLeases is the number of Ready leases, at the last read, with
	// a container created under an older runtime contract. A runtime refresh
	// recreates them. Every reconcile_interval and every runtime refresh
	// request reads it, so after a restart it is current within one interval.
	runtimeStaleLeases = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "runtime_stale_leases",
		Help:      "Ready leases with a container created under an older runtime contract, from the last read",
	})
	// runtimeSharedNetworkLeases is the number of leases, at the last read,
	// with a container on a Docker network that another lease's container is
	// also on: leases still able to reach each other. Every
	// reconcile_interval and every runtime refresh request reads it.
	runtimeSharedNetworkLeases = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "runtime_shared_network_leases",
		Help:      "Leases with a container on a Docker network shared with another lease's container, from the last read",
	})
	// runtimeInventoryTotal counts the periodic runtime inventory passes that
	// refresh the two gauges above, by outcome: ok or error. A failed pass
	// leaves both gauges at their last completed value.
	runtimeInventoryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "runtime_inventory_total",
		Help:      "Periodic runtime inventory passes by outcome (ok or error)",
	}, []string{"outcome"})
	// runtimeRefreshTotal counts each lease's final outcome in a runtime
	// refresh run: refreshed, failed, or skipped.
	runtimeRefreshTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "runtime_refresh_total",
		Help:      "Runtime refresh outcomes per lease and run: refreshed, failed, or skipped",
	}, []string{"outcome"})

	// operationIntentRecoveryTimeoutExhaustionsTotal distinguishes a bounded cold-
	// recovery decision from an ordinary live worker failure. The failed callback
	// and teardown remain the outcome authority; this counter records the timeout
	// even when cleanup fails and a later startup must retry it.
	operationIntentRecoveryTimeoutExhaustionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "operation_intent_recovery_timeout_exhaustions_total",
		Help:      "Bounded cold-recovery timeouts exhausted by interrupted exact provision intents, by timeout; retries are counted again",
	}, []string{"reason"})

	// Started operation intents retain their full recovery and resource authority
	// while idempotent cleanup awaits a later pass.
	operationIntentRecoveryCleanupRetriesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "operation_intent_recovery_cleanup_retries_total",
		Help:      "Interrupted operation cleanup passes deferred with their exact durable intent and resource reservation retained",
	}, []string{"kind"})

	// requestSignatureKeyTotal counts providerd requests verified, by key slot:
	// "current" (callback_secret) or "next" (callback_secret_next during a
	// rotation). Before restarting providerd onto the next key, nothing here
	// changes; after, "next" rises and "current" stops.
	requestSignatureKeyTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "request_signature_key_total",
		Help:      "Requests from providerd verified, by key slot (current or next)",
	}, []string{"slot"})

	// requestAuthFailuresTotal counts providerd requests refused at signature
	// verification, by closed reason.
	requestAuthFailuresTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "request_auth_failures_total",
		Help:      "Requests from providerd refused at signature verification, by reason",
	}, []string{"reason"})

	// requestNextKeyConfigured is 1 while callback_secret_next is configured.
	requestNextKeyConfigured = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "request_next_key_configured",
		Help:      "1 while a verify-only next request key is configured, 0 otherwise",
	})

	// tenantSeccompProfileRefusalsTotal counts launches refused because the
	// tenant seccomp profile could not be applied, by the creation sink that
	// refused. Any increase is a provider fault: no tenant container starts
	// without the profile.
	tenantSeccompProfileRefusalsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "seccomp_profile_refusals_total",
		Help:      "Container launches refused because the tenant seccomp profile could not be applied, by sink",
	}, []string{"sink"})

	// tenantContainersWithoutCurrentSeccomp is the number of live tenant
	// containers, from the last completed census, whose effective seccomp
	// profile is not the current tenant profile. Restarting or updating a
	// lease recreates its containers with the current profile.
	tenantContainersWithoutCurrentSeccomp = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "tenant_containers_without_current_seccomp",
		Help:      "Live tenant containers whose effective seccomp profile is not the current one, from the last completed census",
	})

	// tenantSeccompCensusTotal counts census passes by outcome: ok publishes
	// a count, error keeps the previous one.
	tenantSeccompCensusTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "seccomp_census_total",
		Help:      "Tenant seccomp census passes by outcome (ok or error)",
	}, []string{"outcome"})

	// volumeProjidAuditTotal counts audited volumes by outcome: clean, drift,
	// too_deep, incomplete, changed, error, or skipped for a volume being
	// deleted. The audit only reads; drift means investigate.
	volumeProjidAuditTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_projid_audit_total",
		Help:      "Managed XFS volumes audited for project-ID drift, by outcome",
	}, []string{"outcome"})

	// volumesWithProjidDrift is the number of managed volumes with recorded
	// drift, recomputed after every audit pass. A recorded drift stays until a
	// later audit of the volume finishes undisturbed and clean, or the volume
	// leaves the inventory.
	volumesWithProjidDrift = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volumes_with_projid_drift",
		Help:      "Managed XFS volumes with project-ID drift recorded by the audit and not since found clean",
	})

	// tenantSeccompProfileReady is 1 when the last request for the tenant
	// seccomp profile, by any sink, found it and its sealed file usable, and
	// the Docker daemon did not last report itself without seccomp support.
	tenantSeccompProfileReady = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "tenant_seccomp_profile_ready",
		Help:      "1 when the tenant seccomp profile was usable at its last request and the Docker daemon last reported seccomp support, 0 otherwise",
	})

	// imageHelpersUnsettled counts the image-inspection helper receipts that
	// survived the latest recovery pass and no live inspection owns, by reason.
	// "unknown_create" means the helper's Create response was never durably
	// recorded, so the receipt is kept indefinitely in case the container
	// appears late; "cleanup_pending" means removal failed or was not reached
	// and is retried every pass. Either blocks containerd image ingestion and
	// image GC on this backend. When the journal cannot be read the previous
	// value is kept; reconciliation_total already counts that error.
	imageHelpersUnsettled = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "image_helpers_unsettled",
		Help:      "Image-inspection helper receipts left after the latest recovery pass and owned by no live inspection, by reason; on the containerd image store, nonzero blocks image ingestion and image GC",
	}, []string{"reason"})

	// Terminal receipts retain cleanup authority after their resource snapshots
	// are retired. These metrics expose the associated capacity exclusions.
	terminalSubstratePendingContainers = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "terminal_substrate_pending_containers",
		Help:      "Last observed late containers excluded by permanent terminal receipts; nonzero withholds unaccounted resource capacity until a strict absence observation",
	}, []string{"receipt"})

	terminalSubstrateCleanupRetriesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "terminal_substrate_cleanup_retries_total",
		Help:      "Terminal-receipt cleanup passes deferred for periodic retry, by receipt authority",
	}, []string{"receipt"})

	// pendingCloseIntents is the aggregate number of non-expiring destructive
	// close finalizers in callbacks.db. It intentionally carries no lease label:
	// operators use the matching oldest-age gauge to alert, then the recovery log
	// or an offline store inspection to identify the affected lease.
	pendingCloseIntents = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "pending_close_intents",
		Help:      "Current number of non-expiring durable close intents awaiting finalization",
	})

	// oldestCloseIntentAgeSeconds distinguishes ordinary short-lived close
	// finalizers from one whose retry dependency has remained unavailable. It is
	// sampled from durable CreatedAt timestamps and resets to zero when none are
	// pending.
	oldestCloseIntentAgeSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "oldest_close_intent_age_seconds",
		Help:      "Age in seconds of the oldest pending durable close intent; 0 when none are pending",
	})

	// oldestUnheldCloseIntentAgeSeconds is oldestCloseIntentAgeSeconds over
	// the close intents that do NOT wait only on held volume deletions. A held
	// close is expected to age while the hold executor finishes its deletion;
	// close-age paging uses this gauge so that an old held close cannot page
	// beside a young unheld one, nor be masked by it (ENG-1117).
	oldestUnheldCloseIntentAgeSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "oldest_unheld_close_intent_age_seconds",
		Help:      "Age in seconds of the oldest pending durable close intent that is not waiting only on held volume deletions; 0 when none are pending",
	})

	// closeIntentsDeleteHeld counts pending close intents waiting on nothing
	// but held volume deletions (every remaining managed volume of the close is
	// held with its caller pending, and no container remains). The hold executor finishes
	// those on its own, so close-age alerting can exclude them (ENG-1117).
	closeIntentsDeleteHeld = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "close_intents_delete_held",
		Help:      "Pending close intents waiting only on held volume deletions",
	})

	// volumeDeleteHolds is the number of held volume deletions by phase,
	// sampled by the Backend from its volume manager (ENG-1117). removal: tenant
	// bytes may remain and the caller stays pending; unsized: the volume is gone
	// but its project's footprint is not known yet, so disk admission is
	// withheld; residual: the volume is gone and only its quota project awaits
	// the zero-usage proof.
	volumeDeleteHolds = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_delete_holds",
		Help:      "Volume deletions held per volume and retried in the background, by phase (removal|unsized|residual); unsized withholds disk admission",
	}, []string{"phase"})

	// leaseMutationUUIDSlots is the monotonically increasing number of lease
	// identities whose callback aggregate has reserved permanent replay/close
	// authority. It never falls when a lease closes; operators compare it with
	// the static limit gauge and expand the reviewed bound before admission is
	// definitively refused.
	leaseMutationUUIDSlots = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_mutation_uuid_slots",
		Help:      "Permanent callback-journal lease UUID slots reserved by this backend storage lineage",
	})

	leaseMutationUUIDSlotLimit = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_mutation_uuid_slot_limit",
		Help:      "Hard admission limit for permanent callback-journal lease UUID slots",
	})

	callbackReceiptReservations = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "callback_receipt_reservations",
		Help:      "Durable operation and maintenance callback receipt reservations in this backend storage lineage",
	})

	callbackReceiptReservationLimit = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "callback_receipt_reservation_limit",
		Help:      "Hard admission limit for operation and maintenance callback receipt reservations",
	})

	// imagePullDurationSeconds tracks image pull duration.
	imagePullDurationSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "image_pull_duration_seconds",
		Help:      "Duration of image pull operations in seconds",
		Buckets:   prometheus.ExponentialBuckets(0.5, 2, 12), // 0.5s to ~17min
	})

	// restoreDurationSeconds tracks the restore worker span, recorded only on
	// success. executeRestorePhysicalOutcome times volume adoption (also tracked
	// alone as replace_phase_duration_seconds{phase=adopt}), compose up, startup
	// verification, the release commit and source finalization; it EXCLUDES the
	// synchronous Restore() prelude and stops when the worker returns, before the
	// actor flips the lease to ACTIVE. Buckets mirror
	// provisionDurationSeconds (itself the doProvision worker span) so the two can
	// be overlaid on the dashboard for the restore-vs-fresh-provision question
	// ENG-357 targets. Caveat: the overlay is approximate, not like-for-like —
	// provisionDurationSeconds is observed on BOTH success and failure (provision.go,
	// before its error branch) and carries no outcome label, whereas this histogram
	// is success-only. The comparison is robust at the median but biased at the tail
	// by failed-provision latencies (image-pull timeouts, failure-path cleanup).
	// Read it as indicative.
	restoreDurationSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "restore_duration_seconds",
		Help:      "Restore worker duration in seconds, including volume adoption (success only; excludes the synchronous Restore() prelude)",
		Buckets:   prometheus.ExponentialBuckets(0.5, 2, 12), // 0.5s to ~17min
	})

	// replacePhaseDurationSeconds breaks the shared replace machinery
	// (restart/update/restore) into per-phase timings so the dominant cost of a
	// restore re-deploy is visible. Labeled by operation (restart|update|restore)
	// and phase (adopt|image_setup|volume_setup|compose_up|verify_startup). Finer,
	// lower-floor buckets than the end-to-end histograms because individual phases
	// (adopt, image_setup) are routinely sub-second while others (compose_up,
	// verify_startup) run for seconds.
	replacePhaseDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "replace_phase_duration_seconds",
		Help:      "Per-phase duration of the shared replace machinery (restart/update/restore) in seconds",
		Buckets:   prometheus.ExponentialBuckets(0.05, 2, 16), // 50ms to ~27min
	}, []string{"operation", "phase"})

	volumeLaunchesPending = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_launches_pending",
		Help:      "Outstanding Docker launch receipts at the last successful backend health inspection",
	})

	// restoresTotal counts exact terminal restore outcomes. Unlike
	// restoreDurationSeconds (success-only), it increments on both the success and
	// definitive-failure branches after physical classification and durable
	// release settlement. Post-effect errors and panics remain ambiguous until
	// recovery, so they increment neither outcome rather than being mislabeled as
	// failures. This mirrors provisionsTotal's terminal-outcome semantics.
	//
	// Worker-scoped like restore_duration_seconds: a restore refused in the
	// SYNCHRONOUS Restore() prelude (validation, intent, reservation, source claim)
	// returns a synchronous error to the caller and is counted by NEITHER outcome
	// here — exactly as provisionsTotal omits synchronous provision failures. Such
	// failures surface to the tenant as the Restore() error / HTTP status. Note
	// providerd's fred_provisioner_provisioning_total{operation=restore} does NOT
	// backfill this gap: it counts the async callback/timeout outcomes, not the
	// backend's synchronous errors (see internal/api/handlers.go restore handler).
	// outcome ∈ restoreOutcomes ("success"/"failure", matching provisionsTotal).
	restoresTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "restore_total",
		Help:      "Total number of restore re-deploy worker attempts by outcome",
	}, []string{"outcome"})

	unaccountedManagedVolumes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "unaccounted_managed_volumes",
		Help:      "Last observed managed volumes absent from provision, admitted-operation, and retention footprints; diagnostic only",
	})

	unaccountedManagedVolumeObservationFailuresTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "unaccounted_managed_volume_observation_failures_total",
		Help:      "Failed read-only volume accounting observations; the last volume count is preserved",
	})

	// volumeQuotaBackfillTotal counts per-volume quota re-application attempts by
	// the startup reconcile (reconcileVolumeQuotas), which re-tags + re-limits
	// existing volumes so leases provisioned before the daemon held CAP_SYS_ADMIN
	// get their disk_mb enforced without a re-provision. outcome ∈
	// {applied,failed,delete_pending}; delete_pending is a wanted volume whose
	// deletion is held and whose limits its delete authority keeps (ENG-454,
	// ENG-1117).
	volumeQuotaBackfillTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_quota_backfill_total",
		Help:      "Startup quota-backfill per-volume re-application attempts by outcome (applied|failed|delete_pending)",
	}, []string{"outcome"})

	// volumeQuotaClearFailedTotal counts failed XFS quota-clear commands during
	// interrupted-create compensation and typed deletion (ENG-459/ENG-632). It
	// does not count the preceding block/inode usage proofs. Both keep their
	// typed authority: a failed clear during deletion holds that one volume's
	// deletion (reason quota_clear_failed) and the hold executor retries it
	// (ENG-1117); a failed create compensation keeps its stage for the next
	// Start. Only an already-absent historical volume without typed authority
	// can require the classified manual cleanup described in OPERATIONS.md.
	volumeQuotaClearFailedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_quota_clear_failed_total",
		Help:      "Failed XFS quota-clear commands during create compensation or deletion; the delete stage or create stage is kept and retried — see ENG-459/ENG-1117",
	})

	// volumeDeleteHeldResidualMB is the admission term for held deletions in
	// their residual phase: the sum of their projects' footprints (each
	// project's block hard limit, or its used blocks when larger), in MiB,
	// already counted in the retained-disk projection (ENG-1117).
	volumeDeleteHeldResidualMB = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_delete_held_residual_mb",
		Help:      "Disk (MiB) counted in admission for held volume deletions whose volume is gone but whose quota project may still charge usage",
	})

	// volumeTombstones is the number of held tombstones: deleted volumes whose
	// renamed directory could not be cleaned up yet. Each keeps its project ID
	// and limits, and costs the disk in volumeTombstoneBytes; none keeps a
	// close or an operation pending.
	volumeTombstones = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_tombstones",
		Help:      "Deleted XFS volumes whose tombstone is held and retried in the background",
	})

	// volumeTombstoneBytes is what admission counts for the held tombstones:
	// the sum of the bounds in their names (each the project's block hard
	// limit when the volume was deleted, or its block usage if larger).
	volumeTombstoneBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_tombstone_bytes",
		Help:      "Disk in bytes that admission counts for held XFS volume tombstones",
	})

	// volumeTombstoneOldestTimestamp is when this process first held the
	// oldest of its tombstones, in Unix seconds, and 0 when it holds none. A
	// restart starts it again: the time a tombstone was made is not recorded.
	volumeTombstoneOldestTimestamp = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_tombstone_oldest_timestamp_seconds",
		Help:      "Unix time at which this process first held its oldest XFS volume tombstone; 0 when it holds none",
	})

	// volumeDeleteOutcomesTotal counts XFS delete-stage cleanup attempts by
	// outcome, whether inline, by the hold executor, or at startup (ENG-1117).
	volumeDeleteOutcomesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_delete_outcomes_total",
		Help:      "XFS volume deletion attempts by outcome (completed|held_removal|held_unsized|held_residual|latched)",
	}, []string{"outcome"})

	// treeRemovalsTotal counts fstree removals of tenant-shaped trees by site
	// (delete_stage: XFS deletion of a condemned volume; writable_path: the
	// writable-path wipe before reseeding) and outcome (ENG-1117).
	treeRemovalsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "tree_removals_total",
		Help:      "Removals of tenant directory trees by site (delete_stage|writable_path) and outcome",
	}, []string{"site", "outcome"})

	// treeRemovalCutsTotal counts subtrees fstree moved into the removal's
	// anchor because they lay deeper than its ancestry bound. Any increase means
	// a tree deeper than 65,536 levels was removed.
	treeRemovalCutsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "tree_removal_cuts_total",
		Help:      "Subtrees moved into the removal anchor because the tree was deeper than the removal's ancestry bound, by site",
	}, []string{"site"})

	// volumeProjectIDSkipsTotal counts XFS project IDs that volume creation
	// passed over because the kernel still held a quota record for them while
	// no volume or pending deletion owned them. Any increase means usage or a
	// limit was left on a project outside docker-backend's own bookkeeping.
	volumeProjectIDSkipsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_project_id_skips_total",
		Help:      "XFS project IDs passed over at volume creation because the kernel still held usage or a limit for them and no volume owned them",
	})

	// volumeBindSymlinkRejectedTotal counts stateful-volume bind sources refused
	// because the declared VOLUME's leaf was a symlink (ENG-795). Only a tenant that
	// planted the link inside its own read-write volume can produce one, so an
	// increment is an attempt, not a fred fault.
	//
	// It counts ATTEMPTS, not wedged volumes, and the distinction is load-bearing for
	// anyone alerting on it: the guard inspects only the leaves the CURRENT image
	// declares, so the same volume provisions normally under an image that does not
	// declare the poisoned path — and that container can then remove the link, since
	// its parent is mounted read-write. A failed update also rolls back to the previous
	// image, which is such a container. So a repeated count is a tenant retrying, not a
	// lease stuck waiting on operator cleanup.
	volumeBindSymlinkRejectedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_bind_symlink_rejected_total",
		Help:      "Stateful-volume bind-source rejection ATTEMPTS because the declared VOLUME leaf is a symlink (tenant-planted; the volume is not wedged and needs no operator cleanup) — see ENG-795",
	})

	// restoreDemoteRefusedTotal counts restores refused by the demote
	// fit-gate (checkDemoteFit) because the retained data does not fit the
	// requested smaller tier, by backend and reason. Fixed-cardinality
	// labels: backend ∈ {xfs,noop,mock}; reason ∈
	// {measured_exceeds, unmeasurable_read_error, unmeasurable_backend,
	// ephemeral_tier}. These are synchronous-prelude refusals NOT counted by
	// restoresTotal (which is worker-scoped). (ENG-438)
	restoreDemoteRefusedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "restore_demote_refused_total",
		Help:      "Restores refused because retained data exceeds the requested smaller tier, by backend and reason",
	}, []string{"backend", "reason"})

	// reconciliationTotal tracks reconciliation runs by outcome.
	reconciliationTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "reconciliation_total",
		Help:      "Total number of reconciliation runs by outcome",
	}, []string{"outcome"})

	// reconcilerLastSuccessTimestamp records the unix timestamp of the last
	// successful reconciliation run for this docker backend.
	reconcilerLastSuccessTimestamp = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "reconciliation_last_success_timestamp_seconds",
		Help:      "Unix timestamp of the last successful reconciliation run",
	})

	// idempotentOpsTotal tracks Docker operations skipped because the daemon
	// reported the work was already done. We increment this when Docker tells
	// us the operation was already complete; the caller sees success. Spikes
	// on remove/in_progress suggest reconciler/event-handler races; spikes on
	// create/already_exists suggest repeated crash-replay.
	idempotentOpsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "idempotent_ops_total",
		Help:      "Docker operations skipped because the daemon reported the work was already done",
	}, []string{"op", "reason"})

	// retentionOrphansPrunedTotal counts retention records pruned because all
	// their retained volumes were confirmed absent for >= N consecutive sweeps
	// (ENG-370).
	retentionOrphansPrunedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_orphans_pruned_total",
		Help:      "Total retention records pruned due to confirmed-absent backing volumes",
	})

	// retentionOrphanSkipsTotal counts orphan-reconcile skips by reason, at TWO
	// granularities: whole-sweep bailouts (list_error, which includes an unverifiable
	// volume root, store_error and disabled — one per skipped sweep) AND per-record
	// prune attempts skipped (raced
	// — one per record). Filter by reason rather than summing across (the units
	// differ); the name says "skips", not "sweeps", deliberately. Without it, a sweep
	// that skips forever (e.g. a mis-mounted volume root) is indistinguishable from a
	// healthy "0 pruned" on the success counter alone. Its reasons are orphanSkips in series.go.
	retentionOrphanSkipsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_orphan_skips_total",
		Help:      "Orphan-reconcile skips by reason (sweep-level bailouts + per-record raced prune attempts)",
	}, []string{"reason"})

	// retentionWritablePathReclaimedTotal counts managed volumes that, on close,
	// were destroyed (reclaimed) rather than soft-deleted because they held only
	// ephemeral writable-path scaffolding (a _wp/ subtree, no declared-VOLUME
	// data). Such volumes are non-durable by the ENG-367 wipe-contract, so
	// retaining them would only pollute the retention record/slot/dir/budget
	// (ENG-406). A rising rate quantifies how much retention pollution the
	// per-class reclaim policy is avoiding; pairs with retention_refused_total
	// and the retained-volume gauges on the ENG-405 dashboards.
	retentionWritablePathReclaimedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_writable_path_reclaimed_total",
		Help:      "Total writable-path-only volumes destroyed (reclaimed) at close instead of retained",
	})

	// containerRemovalWaitFailuresTotal counts RemoveContainer calls where
	// the "removal in progress" wait did not confirm NotFound before the
	// bound elapsed (timeout, context cancellation, or persistent inspect
	// errors). These surface as errors to the caller; the counter gives
	// operators a direct signal when the race becomes a sustained problem.
	containerRemovalWaitFailuresTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "container_removal_wait_failures_total",
		Help:      "Count of RemoveContainer calls where the 'in progress' wait failed before confirming removal",
	})

	// leaseSMTransitionsTotal counts SM transitions by (from, to, event).
	// Spikes on specific paths surface unexpected flows — e.g., a rise in
	// (Failing, Deprovisioning, DeprovisionRequested) indicates frequent
	// Deprovision-preempts-Failing preemption, which is interesting for
	// load analysis.
	leaseSMTransitionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_sm_transitions_total",
		Help:      "Count of lease state-machine transitions by (from_state, to_state, event)",
	}, []string{"from", "to", "event"})

	// leaseActorsCreatedTotal counts how many per-lease actors have been
	// created for the lifetime of this backend. Under normal operation,
	// this tracks distinct leases processed. A runaway counter (with
	// static lease count) would signal actor-leak or churn.
	leaseActorsCreatedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_actors_created_total",
		Help:      "Cumulative number of per-lease actors created since backend start",
	})

	// leaseActorStuckSeconds is the age, in seconds, of the oldest
	// in-flight actor handle() call across all leases. 0 when every
	// actor is idle (waiting on inbox).
	//
	// Legitimate long-running operations like Deprovision run synchronously
	// inside the actor's handle() and can hold it for minutes (container
	// removal, volume cleanup). Set the alerting threshold above the
	// longest expected legitimate duration — e.g., 15 minutes — to catch
	// real stuck actors without false positives during normal slow work.
	leaseActorStuckSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_actor_stuck_seconds",
		Help:      "Age of the oldest in-flight actor message across all leases; 0 if all actors are idle",
	})

	// leaseActorInboxDepth is a histogram of actor inbox depths sampled
	// periodically across all live actors. A healthy system has p99 near 0
	// (actors keep up with their inbox). A rising p99 signals event
	// arrival faster than processing — either workload shift or an
	// upstream I/O slowdown pinning an actor.
	leaseActorInboxDepth = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_actor_inbox_depth",
		Help:      "Distribution of per-actor inbox depths sampled across all live actors",
		Buckets:   []float64{0, 1, 2, 4, 8, 12, 16}, // inbox cap is leaseActorInboxSize (16)
	})

	// leaseActorPanicsTotal counts panics recovered in lease actor
	// handlers. Any non-zero value is a bug — the actor survives the
	// panic (blast radius contained to a single message), but the
	// message that triggered it did not complete its transition.
	leaseActorPanicsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_actor_panics_total",
		Help:      "Count of panics recovered in lease actor handlers (any non-zero is a bug)",
	})

	// leaseTerminalEventDroppedTotal counts terminal SM events that sendTerminal
	// refused to deliver. Delivery is refused on three distinct conditions:
	// the actor has exited (hasExited), retirement has closed terminal
	// admission for the actor's final drain (terminalAdmissionClosed), or the
	// inbox is wedged (the buffered send times out after terminalSendTimeout).
	// The work has already happened on
	// the host (container swap complete, provision succeeded, etc.) but the SM
	// never recorded it, so the release store / provision struct may be out of
	// sync with Docker. Recovery on next startup should re-reconcile; sustained
	// non-zero values under clean shutdown indicate a real data-loss pattern.
	leaseTerminalEventDroppedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_terminal_event_dropped_total",
		Help:      "Terminal SM events sendTerminal refused to deliver (actor exited, mid-exit, or inbox wedged via send timeout)",
	}, []string{"event"})

	// dieEventDroppedTotal counts container-death observations that
	// routeActorObservation refused. Refusal means the backend is stopping,
	// the actor inbox is full, recovery owns the actor key, or the exact
	// provision generation that produced the event is no longer current. For
	// source event_loop it also counts deaths the event loop could not
	// dispatch: its queue was full, or storage identity could not be
	// re-verified. The reconciler re-detects a missed current-generation death
	// on its next cycle (default 5m), without live provenance, so it is
	// attributed unknown and never counts toward the terminal budget (ENG-799);
	// stale-generation observations are intentionally discarded. Deaths
	// positively owned by an active actor-close scope are excluded: they no
	// longer require ordinary runtime-failure delivery.
	dieEventDroppedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "die_event_dropped_total",
		Help:      "Container-death observations refused because the backend stopped, the actor was busy or recovery-owned, or the provision generation was stale, or (event_loop) not dispatched because its queue was full or storage identity was unverified; excludes deaths owned by an active actor close",
	}, []string{"source"})

	// containerEventStreamTotal counts the container event loop's subscription
	// lifecycle (ENG-799). The live stream is the only source of the provenance
	// that lets a death count toward a lease's terminal budget, so a loop that
	// keeps reconnecting, or stops, leaves crash loops unclosable: deaths in a
	// gap, and the first death of a run that predates the stream, are
	// attributed unknown. A counter, not a last-success gauge, per the deploy
	// rules. Its series are bound in series.go.
	containerEventStreamTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "container_event_stream_total",
		Help:      "Container event subscription lifecycle: connected (opened after storage re-verification), reconnect (ended or could not open; retried with backoff), exited (stopped at shutdown or after storage authority was withdrawn)",
	}, []string{"outcome"})

	// containerDeathQueueDepth is the number of live container deaths waiting
	// for the event loop's dispatcher (ENG-799), sampled at each enqueue and
	// dequeue and reset to 0 when the loop exits. A death only counts toward
	// the terminal budget if it is dispatched before the reconcile sweep finds
	// it; a dispatcher held up (by a slow storage verification, or by another
	// verifier holding the storage-verification lock) turns live deaths into
	// sweep-found unknown ones without moving die_event_dropped_total until
	// the queue is full. A sustained non-zero depth is that signal. A gauge of
	// current depth, not a last-success timestamp.
	containerDeathQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "container_death_queue_depth",
		Help:      "Live container deaths waiting for the event loop's dispatcher (capacity 4096), sampled at each enqueue and dequeue; sustained non-zero means deaths reach the reconcile sweep, unattributed, before dispatch",
	})

	// leaseFailuresTotal counts every failure the lease state machine records
	// in a lease's consecutive-failure terminal budget (ENG-799), by who caused
	// it. Only tenant_workload consumes the budget that can close a lease
	// on-chain; disruption (an observed API signal, or a vanished, removing or
	// dead container), platform, maintenance (restart, update or restore
	// outcomes) and unknown never do. The label set is failurecause.Labels, a
	// closed enum, bound in series.go.
	leaseFailuresTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_failures_total",
		Help:      "Lease failures recorded by the consecutive-failure budget, by attribution; only tenant_workload counts toward closing a lease",
	}, []string{"attribution"})

	// leasePendingOperationUnstampedTotal counts provisions and restores that
	// entered their in-flight state with a projection that could not be
	// stamped with the operation it awaits (ENG-1125). Live recovery matches a
	// failed operation to its projection only by that stamp, so such a lease
	// can stay in flight until the backend restarts. The lease actor refuses
	// an invalid or foreign claim before either transition; any non-zero value
	// is a bug.
	leasePendingOperationUnstampedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_pending_operation_unstamped_total",
		Help:      "Provisions and restores whose projection could not await their operation, so live recovery cannot match a failure to them; any non-zero value is a bug",
	})

	// leaseWorkerPanicsTotal counts panics recovered in lease worker
	// goroutines (provision, replace, diag), labeled by worker type.
	// Workers are Docker-interaction code that is NOT expected to panic;
	// any non-zero value indicates a latent bug. The recover keeps the
	// process alive and drives the SM to a terminal Failed state so the
	// lease doesn't wedge — but the real fix is always to eliminate the
	// panic at its source.
	leaseWorkerPanicsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "lease_worker_panics_total",
		Help:      "Panics recovered in lease worker goroutines, by worker type",
	}, []string{"worker_type"})

	// retainedVolumeBytes is the reserved disk capacity (sum of active retained
	// leases' SKU disk_mb, converted to bytes) currently pinned by soft-deleted
	// volumes. Reserved quota, not measured on-disk usage (see ENG-360 spec).
	retainedVolumeBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retained_volume_bytes",
		Help:      "Reserved disk capacity (SKU quota) pinned by retained/soft-deleted volumes, in bytes",
	})

	// retainedLeases is the number of active retained (soft-deleted) leases.
	retainedLeases = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retained_leases",
		Help:      "Number of active retained (soft-deleted) leases",
	})

	// retentionRefusedTotal counts close-time refuse-to-retain events caused by
	// the max_retained_disk_mb cap (volumes destroyed instead of retained).
	retentionRefusedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_refused_total",
		Help:      "Close-time refuse-to-retain events due to the max_retained_disk_mb cap",
	})

	// retentionEvictedTotal counts close-time per-tenant cap evictions: each time
	// evictRetentionsToCap evicts one of a CLOSING tenant's OWN oldest active
	// retained leases to honor max_retained_leases_per_tenant. Counted ONCE per
	// record at the active→reaping transition — BEFORE and independent of the volume
	// destroy, which may fail and leave the record reaping. So an increment means
	// "evicted from the active cap set (marked reaping)", NOT "successfully
	// destroyed" (a failed destroy is separately visible via retention_leaked_total
	// / retention_reaping_*). DISTINCT from retentionRefusedTotal, the GLOBAL
	// max_retained_disk_mb refuse-to-retain path — do not conflate the two. ENG-407.
	retentionEvictedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_evicted_total",
		Help:      "Close-time per-tenant cap evictions (max_retained_leases_per_tenant); a tenant's oldest retained lease evicted from the active set (marked reaping) to make room",
	})

	// retentionPartitionCollapsedTotal counts aggregator partition declarations
	// collapsed to the default ("") bucket at close, by reason. Counted per close
	// ATTEMPT (retries re-count): on a hydration-degraded retry of a labeled
	// record, no_input fires while the PutActiveMerged guard preserves the stored
	// label — expected, not a fault. NO tenant or partition label is EVER attached
	// (the values are tenant-supplied and unbounded — the zero-identity-label
	// posture is deliberate).
	retentionPartitionCollapsedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_partition_collapsed_total",
		Help:      "Aggregator partition declarations collapsed to the default bucket at close, by reason (per close attempt)",
	}, []string{"reason"})

	// retentionPartitionStampedTotal counts close attempts that resolved a
	// non-empty retention partition. It is the adoption/typo detector: a source
	// configured and a tenant allowlisted but this flat at 0 ⇒ the key never
	// matches (a manifest typo or an unpopulated label/env).
	retentionPartitionStampedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_partition_stamped_total",
		Help:      "Close attempts that resolved a non-empty retention partition",
	})

	// retentionPartitions is the number of distinct non-empty (tenant, partition)
	// buckets across active+restoring retained records. Set from
	// refreshRetentionAccounting's existing full List() pass (zero extra store
	// I/O). Alert headroom must allow the bounded concurrent-close overshoot.
	retentionPartitions = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_partitions",
		Help:      "Distinct non-empty (tenant, partition) buckets across active+restoring retained records",
	})

	// retentionPartitionEvictedTotal counts close-time per-partition sub-cap
	// evictions — L2 ONLY. This is an aggregator's own noisy-customer containment
	// tool, NOT a provider capacity signal. retentionEvictedTotal keeps its
	// deployed L1-per-tenant meaning; the two are never conflated.
	retentionPartitionEvictedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_partition_evicted_total",
		Help:      "Close-time per-partition sub-cap evictions (an aggregator's own noisy-customer containment; NOT a provider capacity signal)",
	})

	// retentionRefusedByScopeTotal counts close-time refuse-to-retain events by
	// the tripped cap scope (global|tenant|partition). The bare
	// retentionRefusedTotal keeps its deployed L0-global-only meaning (the
	// BackendRetentionRefused alert keys on it), so this is the scoped superset.
	retentionRefusedByScopeTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_refused_by_scope_total",
		Help:      "Close-time refuse-to-retain events by tripped cap scope (global|tenant|partition)",
	}, []string{"scope"})

	// retentionCapCheckFailedTotal counts retention cap checks that failed open on
	// a store error, by check (evict|breach|bound|refuse_get). Fail-open is correct
	// (never destroy on uncertainty) but must be alertable: a sustained rate means
	// the quota gates are silently off.
	retentionCapCheckFailedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_cap_check_failed_total",
		Help:      "Retention cap checks that failed open on a store error, by check (evict|breach|bound|refuse_get)",
	}, []string{"check"})

	// diskPoolBytes is the admission ceiling (total_disk_mb in bytes). A
	// denominator so dashboards don't hardcode the pool size.
	diskPoolBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "disk_pool_bytes",
		Help:      "Total disk admission pool (total_disk_mb) in bytes",
	})

	// retainedDiskCapBytes is the per-provider retained cap (max_retained_disk_mb
	// in bytes), set unconditionally by setStaticPoolMetrics (0 when the cap is
	// unset, since a registered gauge always exports). Alert denominator.
	retainedDiskCapBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retained_disk_cap_bytes",
		Help:      "Per-provider retained-volume cap (max_retained_disk_mb) in bytes; 0 when unset",
	})

	// retentionLeakedTotal counts a reaping destroy which left bytes on disk or a
	// restore rollback whose durable handback did not commit. Close no longer has
	// an attempt-count give-up: its non-expiring intent remains the recovery owner.
	retentionLeakedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_leaked_total",
		Help:      "Retained-volume leak events (failed destroy or uncommitted restore revert) — see ENG-376",
	})

	// retentionSweepTotal counts periodic retention-sweep passes by outcome, exactly ONCE
	// per pass that returns. (A pass that PANICS records no outcome — StartCleanupLoop
	// recovers it and the tick is simply missing, which the liveness query reads as a stall
	// and cleanup_panics_total{component="retention"} names precisely.)
	// That once-per-pass property is the whole point and must survive future
	// edits: the sum across outcomes advances every tick regardless of result, so
	// `sum without (outcome) (increase(...[N])) == 0` is a true liveness heartbeat for the
	// sweep goroutine, and {outcome="error"} is the sweep-stage failure signal — usually a
	// degraded retention store, but a failed volume-root enumeration in the orphan stage
	// lands here too, so triage reads the joined stage error rather than assuming the
	// store. Adding a per-stage label would break the heartbeat (a pass would contribute
	// 0..N increments);
	// per-stage attribution lives in the joined error's log line and in the stage-local
	// counters (retention_orphan_skips_total, retention_reap_skips_total). (ENG-680)
	//
	// Deliberately NOT paired with a *_last_success_timestamp_seconds gauge. The docker
	// reconciler has one and the deployed rules refuse to alert on it, in writing: a
	// last-success gauge only advances on a fully clean pass, so benign sustained errors
	// freeze it and it pages while the loop iterates fine (manifest-deploy
	// roles/monitoring/files/rules/service_down.yml). A metric no rule may key on is
	// vestigial, so this counter is the whole signal.
	//
	// Before ENG-680 there was no signal at all: runRetentionSweep bare-returned on the
	// first store read error, StartCleanupLoop only slog.Error'd it, and a persistently
	// unreadable retention.db therefore produced one log line per tick (hourly at the
	// default cadence) and moved no counter anywhere — while the reaper reclaimed nothing,
	// the orphan pruner never ran, and every lease close skipped volume teardown.
	retentionSweepTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_sweep_total",
		Help:      "Periodic retention-sweep passes by outcome (exactly one increment per pass; sum across outcomes is a liveness heartbeat)",
	}, []string{"outcome"})

	// retentionAccountingRefreshFailedTotal counts refreshRetentionAccounting calls that
	// could not recompute the projection from the store and therefore KEPT THE LAST VALUE.
	// That fallback is correct — a stale-but-valid projection beats a zeroed one, which
	// would over-admit instantly — but it is silent, so all five retention gauges hold
	// plausible numbers indefinitely while the store is broken and nothing looks wrong.
	// This counter is the "the gauges you are reading are stale" signal.
	//
	// Kept separate from retentionSweepTotal rather than folded in as a stage: the refresh
	// runs from ~10 sites (every retaining close, restore, recoverState, boot), not only
	// the hourly sweep, so its rate and its meaning are both different. (ENG-680)
	retentionAccountingRefreshFailedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_accounting_refresh_failed_total",
		Help:      "Retention accounting refreshes that failed on a store read and kept the last gauge values (the gauges are stale)",
	})

	// retentionReapSkipsTotal counts reaping-finalizer destroy attempts that did NOT
	// fully reap because the destroy-time ownership re-check refused (ENG-659). Counted
	// PER REAP ATTEMPT (one increment per destroyReapingVolumes call), never per volume,
	// so both reasons share a unit and are safely summable — the skipped names are in the
	// WARN log, not in the label set.
	//
	// Deliberately NOT retentionLeakedTotal: nothing is abandoned. The record stays
	// reaping, so retention_reaping_bytes/_leases keep the footprint in the admission
	// pool. owner_claimed is a live-lease hold; claim_unreadable is the ticketing signal,
	// exactly as retention_orphan_skips_total{reason="store_error"} is for the orphan
	// pruner.
	// Its reasons are reapSkips in series.go.
	retentionReapSkipsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_reap_skips_total",
		Help:      "Reaping-finalizer destroy attempts skipped by reason (per reap attempt, not per volume) — see ENG-659",
	}, []string{"reason"})

	// volumeDestroyRefusedTotal counts volumes the ownership choke point declined to
	// destroy, PER VOLUME (unlike retentionReapSkipsTotal, which is per reap attempt —
	// the two are deliberately not summable). Every managed-volume destroy in this
	// backend routes through volumeOp.destroy, so this counter is the single place a
	// "we nearly destroyed someone else's data" event becomes visible, whichever path
	// reached it (ENG-658).
	//
	// A refusal is a SUCCESS of the guard, not a fault: reason="claimed" means an
	// in-flight restore owns those bytes and the close correctly left them alone, which
	// resolves when that restore commits or rolls back. It is expected at a low rate on
	// a provider whose tenants restore and close concurrently. Sustained, it means a
	// restore is not converging — read it with restore_finalizer_pending_total and
	// retention_reaping_leases.
	//
	// reason="claims_unreadable" is the ticketing signal, the same fail-safe posture as
	// retention_reap_skips_total{claim_unreadable} and
	// retention_orphan_skips_total{store_error}: the retention store could not be read,
	// so ownership was unprovable and nothing was destroyed. Bytes stay on disk and
	// stay counted; the caller keeps the lease Failed and retries.
	//
	// Its sites and reasons are the destroySite values in series.go.
	volumeDestroyRefusedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "volume_destroy_refused_total",
		Help:      "Managed-volume destroys refused by the ownership check, by call site and reason (per volume) — see ENG-658",
	}, []string{"site", "reason"})

	// teardownFallbackTotal counts per-container teardown recovery by path and
	// result (ENG-647). It includes fallback after a failed Compose Down and
	// receipt-owned failed-restore cleanup, which directly removes the exact
	// captured cohort. Both paths remove associated anonymous volumes.
	//
	// outcome="recovered" means destination container absence was proved.
	// outcome="failed" means absence could not be proved. Every current path
	// preserves exact authority and accounting. Durable recovery retries ordinary
	// failures; a live worker with ambiguous effects may still fail-stop before
	// its next process resumes that same intent.
	teardownFallbackTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "teardown_fallback_total",
		Help:      "Per-container teardown recovery, including exact failed-restore cleanup, by operation and outcome (ENG-647)",
	}, []string{"operation", "outcome"})

	// restoreFinalizerPendingTotal counts restore finalizations kept pending: a restore
	// succeeded (new lease Ready) but its active-release write failed, so the retention
	// record is LEFT restoring to keep protecting the adopted volume as its finalizer
	// (ENG-523). The initial failed finalization increments once; reconcile sweeps retry
	// without incrementing. Alert on increases and use the retained row plus WARN log
	// to follow convergence rather than treating the counter value as a pending gauge.
	restoreFinalizerPendingTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "restore_finalizer_pending_total",
		Help:      "Restore-finalizer kept-pending events: increments when a successful restore cannot durably commit or verify its active Release, so the retention record stays restoring to protect adopted data; reconciliation retries without incrementing (ENG-523).",
	})

	// retentionReapingBytes is the reserved disk footprint (SKU quota) of records in
	// the reaping (pending-destroy) state — bytes still on disk awaiting reclaim.
	retentionReapingBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_reaping_bytes",
		Help:      "Reserved disk footprint of reaping (pending-destroy) retained records, in bytes",
	})

	// retentionReapingLeases is the count of reaping records (DLQ-style depth). A
	// sustained non-zero value means the sweep cannot reclaim a volume → operator action.
	retentionReapingLeases = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "retention_reaping_leases",
		Help:      "Number of retained records stuck in the reaping (pending-destroy) state",
	})

	// retentionIndexReindexTotal counts retention in-memory index (re)builds by
	// trigger: "open" (one per store open / process start) and "manual" (an explicit
	// ReIndex self-heal). A rising "manual" rate signals operator-driven rebuilds; a
	// jump in "open" beyond restart cadence signals store churn (ENG-385).
	retentionIndexReindexTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem, // => fred_docker_backend_retention_index_reindex_total
		Name:      "retention_index_reindex_total",
		Help:      "Count of retention in-memory index (re)builds, by trigger (open|manual).",
	}, []string{"trigger"})
)

// quotaBackfillDeletePending counts a wanted volume skipped because its
// deletion is pending: its delete authority owns its limits (ENG-1117).
const quotaBackfillDeletePending = "delete_pending"

func init() {
	// Gauges by a closed label set start at 0 so a comparison against them
	// reads 0, not no-data. Every labeled counter is bound in series.go.
	for _, kind := range []string{"active", "retained"} {
		imageUnpinnedGenerations.WithLabelValues(kind).Set(0)
	}
	for _, reason := range []string{imageHelperUnsettledUnknownCreate, imageHelperUnsettledCleanupPending} {
		imageHelpersUnsettled.WithLabelValues(reason).Set(0)
	}
	for _, receipt := range terminalReceiptKinds {
		terminalSubstratePendingContainers.WithLabelValues(string(receipt)).Set(0)
	}
	for _, phase := range volumeDeleteHoldPhases {
		volumeDeleteHolds.WithLabelValues(phase).Set(0)
	}
}

const bytesPerMiB = 1 << 20

// updateRetentionMetrics sets the retained-volume gauges. retainedMB is the
// ADMISSION total (active + reaping); count is the ACTIVE-only lease count;
// reapingMB/reapingCount are the reaping subset; partitionCount is the number of
// distinct non-empty (tenant, partition) buckets across active+restoring records.
func updateRetentionMetrics(retainedMB int64, count int, reapingMB int64, reapingCount int, partitionCount int) {
	retainedVolumeBytes.Set(float64(retainedMB) * bytesPerMiB)
	retainedLeases.Set(float64(count))
	retentionReapingBytes.Set(float64(reapingMB) * bytesPerMiB)
	retentionReapingLeases.Set(float64(reapingCount))
	retentionPartitions.Set(float64(partitionCount))
}

// setStaticPoolMetrics sets the constant denominator gauges once at startup.
func setStaticPoolMetrics(cfg Config) {
	diskPoolBytes.Set(float64(cfg.TotalDiskMB) * bytesPerMiB)
	// Set unconditionally so a re-construction with no cap resets the gauge to 0
	// (a registered gauge always exports; 0 == "no cap configured").
	retainedDiskCapBytes.Set(float64(cfg.MaxRetainedDiskMB) * bytesPerMiB)
}

// updateResourceMetrics updates the resource allocation ratio gauges.
func updateResourceMetrics(stats shared.ResourceStats) {
	if stats.TotalCPU > 0 {
		resourceCPUAllocatedRatio.Set(stats.AllocatedCPU / stats.TotalCPU)
	}
	if stats.TotalMemoryMB > 0 {
		resourceMemoryAllocatedRatio.Set(float64(stats.AllocatedMemoryMB) / float64(stats.TotalMemoryMB))
	}
	if stats.TotalDiskMB > 0 {
		resourceDiskAllocatedRatio.Set(float64(stats.AllocatedDiskMB) / float64(stats.TotalDiskMB))
	}
}

// The docker backend's background components. Each is declared here, at
// package level, so docker-backend exports its panic series at 0 from start
// and the first panic after a restart is an increase().
var (
	callbackCleanupPanics           = background.CleanupPanics("callback")
	diagnosticsCleanupPanics        = background.CleanupPanics("diagnostics")
	releasesCleanupPanics           = background.CleanupPanics("releases")
	retentionCleanupPanics          = background.CleanupPanics("retention")
	reconciliationCleanupPanics     = background.CleanupPanics("docker_reconciliation")
	networkReclamationCleanupPanics = background.CleanupPanics("docker_network_reclamation")
	projidAuditCleanupPanics        = background.CleanupPanics("docker_projid_audit")
	seccompCensusCleanupPanics      = background.CleanupPanics("docker_seccomp_census")
	runtimeInventoryCleanupPanics   = background.CleanupPanics("docker_runtime_inventory")
	runtimeRefreshCleanupPanics     = background.CleanupPanics("docker_runtime_refresh")
	volumeDeleteHoldCleanupPanics   = background.CleanupPanics(volumeDeleteHoldComponent)
	callbackReplayPanics            = background.GoroutinePanics("callback_replay")
	containerDeathOverflowPanics    = background.GoroutinePanics(containerDeathOverflowReporter)
)
