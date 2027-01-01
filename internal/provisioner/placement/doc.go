// Package placement implements Fred's durable multi-backend placement
// authority. It persists confirmed owners, operation-scoped write-ahead
// attempts, and quarantined ownership conflicts in bbolt, with an in-memory
// read projection.
//
// # Why this exists
//
// When multiple backends share the same `skus` list, the provisioner uses
// RouteForProvision to distribute new provisions across them. But subsequent
// read operations (GET /connection, /logs, /provision diagnostics) need to
// reach the specific backend that holds the lease's state. Round-robin'ing
// reads would produce 404s on N-1 of N backends.
//
// A confirmed `lease_uuid → backend_name` record routes reads and retained-data
// restore to the machine that owns the workload. Before provision or restore
// can contact a backend, an attempt carrying the same typed operation identity
// as its callback URL and an immutable snapshot of tenant, provider, and exact
// ordered backend items is written durably. An ambiguous synchronous result
// keeps that evidence so no retry can silently choose a second backend or
// rebuild a different request from later mutable chain state.
//
// # Concurrency
//
// Reads are served from the in-memory cache under an RWMutex, without a bbolt
// transaction. Each read first re-attests the database file's identity (two
// stat calls) and returns an unusable placement once authority has been
// withdrawn. Writes go to bbolt first, then update the cache; a writer holds
// the mutex across its bbolt commit, so a read can wait behind an in-flight
// commit or inventory projection. This keeps the read path cheap (it's on every
// authenticated tenant call) while preserving durability.
//
// # Recovery
//
// Backend names are immutable storage identities. The Store durably records both
// the current topology and every historically adopted name, so removing a
// referenced identity is rejected. A temporarily absent name may return only as
// the same storage identity; replacement storage must receive a new name.
//
// The first complete `/provisions` and `/retentions` projection establishes an
// AdmissionBaseline bound to the current topology. It survives Store reopen and
// transient incomplete sweeps. A topology change invalidates it until another
// complete projection commits. A later sweep can attenuate the baseline to an
// AdmissionScope containing exactly the backends that answered both inventories;
// only a genuinely recordless PENDING reconciliation may use that scope. A
// complete sweep has heard every backend, so it may also admit a recordless
// ACTIVE lease that every backend reports absent. After a backend retirement
// that left recordless admission unproven, such a lease is closed as lost
// instead.
//
// # Deciding ownership
//
// ReconciliationSweep.Project consumes a sealed inventory at the sweep's
// causal fence. The caller cannot choose owners. For each observed lease and
// each pending dispute the Store captures one inventoryInput. The strongest
// protection wins. A newer mutation outranks a Store claim, a pending
// maintenance command and a Registry operation, in that order.
//
// Compare provider, tenant, backend and generation in inventoryOwner. Add
// policy to inventoryInput.decide. Its results separate preserved records,
// represented fences, unresolved observations and row changes. inventoryBatch
// owns revision allocation, encoding and persistence. A single transaction
// commits the ordered rows with their sweep metadata before cache publication.
// Add cases for a free and a busy owner, partial reports, refusal and reopen
// when extending these rules. Keep the decision independent of Store I/O.
//
// Only the exact typed generation can confirm an outstanding attempt. An
// older generation can still identify the incumbent. Neither silence nor
// retention can prove that a request will never commit. An overlap between
// the sequential provision and retention reads can preserve a corroborated
// owner but cannot issue a generation, prove absence or establish a baseline.
// A later sole reporter can resolve an observation-only hold. Multiple
// owners or a contradictory identity require a stronger disposition. A
// known owner can retain its teardown route after losing lifecycle authority.
// A competing reporter may later be retired. Keep any independent denial
// or tenant limit on the surviving owner through that transition.
//
// A complete sweep can identify a pending attempt without settling it.
// Its exact provision and principal let other leases proceed. The target
// stays fenced and the durable journal survives. A restart loses this
// per-lease distinction until another sweep accounts for the reporters.
// An intact quarantined marker can identify an exact callback, but cannot
// promote the attempt from inventory.
//
// A claim may prevent a row change. Record the denial against the exact
// placement revision and withhold authority immediately. Include this key
// even in the next silent sweep. A pending maintenance command pins its
// original rows. Only its exact update receipt can advance completion, and
// the denial stays local to the disputed lease. A later empty report cannot
// drain a backend still named in that denial.
//
// # Local restore
//
// A temporary source reservation and a RestoreClaim are distinct. The
// claim joins the source identity to the exact journaled target. A clean
// storage pin can preserve local routing without conferring a callback,
// maintenance or export capability. Reusing a quarantined generation after
// it moved to retention also requires fresh, complete retention evidence.
//
// sendRestore accepts a first dispatch or an exact recovery attempt. The
// final admission checks the current Store and Registry claims after
// external reads, then consumes one send right. Copies cannot send again.
// Synchronous refusal checks for exact confirmation in the same critical
// section that releases the source claim.
// A pre-call refusal releases only the matching ownership. A lost response
// leaves the journaled attempt recoverable even after the source was
// consumed. Recovery must still respect any evidence against that source.
//
// A known-candidate quarantine can be pruned only with paired absence from
// every candidate, an exact terminal chain observation, and current lease
// exclusion. The paired topology can discharge an inherited sweep fence
// after every positive is represented. This grants no new baseline, pin or
// drain evidence.
//
// # Required authority
//
// Every supported deployment uses multiple backends, so production startup
// requires a writable placement database. Production consumers receive narrow
// typed capability ports for provision, callback, restore, or reconciliation
// work.
package placement
