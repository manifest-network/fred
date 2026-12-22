// Concrete schedules for the paired XFS source pin regressions. The
// exhaustive run also explores ignored errors, stuttering and copy races.
module migrationExportInspectionTests {
  import migrationExportInspection.* from "./migration_export_inspection"

  run validAfterRejectionTest = init
    .then(rejectPin(false))
    .expect(s.slot == Available and s.failure == NoneSeen)
    .then(enter(Enforce))
    .then(leave(NoneSeen, Enforce))
    .then(endAs(Returning))
    .then(takeFinal)
    .then(checkFinal(true))
    .expect(safe and not(neverResumed))

  run suppressedPanicTest = init
    .then(enter(Enforce))
    .then(leave(Panic, Enforce))
    .expect(s.slot == Retired)
    .then(endAs(Returning))
    .then(failClosed)
    .expect(safe and s.owner == Refused and s.failure == Panic)

  run drainDuringCheckTest = init
    .then(enter(Enforce))
    .then(endAs(Returning))
    .expect(s.slot == Checking and not(ended))
    .then(leave(NoneSeen, Enforce))
    .then(failClosed)
    .expect(safe and s.owner == Refused and s.failure == Closing)

  run unwindDuringCheckTest = init
    .then(enter(Enforce))
    .then(endAs(Unwinding))
    .then(leave(Storage, Enforce))
    .then(failClosed)
    .expect(safe and s.owner == Refused and s.failure == Storage)

  run privateRecheckFailedTest = init
    .then(endAs(Returning))
    .then(takeFinal)
    .expect(s.slot == FinalRead)
    .then(checkFinal(false))
    .expect(safe and s.owner == Refused and s.finalChecked)
}
