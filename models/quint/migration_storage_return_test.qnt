// Fix each loss relative to worker completion, step cleanup and release.
// The hot path need not be rediscovered by a random sampler.
module migrationStorageReturnTests {
  import migrationStorageReturn.* from "./migration_storage_return"

  run reserved = opening(Receive).then(reserve("normal"))
  run busy = reserved.then(enter("normal"))
  run checked = busy.then(finish("normal"))
  run returnedProof = checked.then(returned(Same))
  run done = returnedProof.then(release(true))

  run beforeReservationTest = opening(Receive).then(stop).then(reserve("normal"))
    .expect(safe and not(noSpentStop)).then(enter("stop")).expect(not(freshEffects))
  run duringWorkerTest = busy.then(stop).then(finish("stop")).expect(not(stoppedInTime))
  run staleEntryTest = reserved.then(lose(CallerEnded)).then(enter("stale")).expect(not(freshEffects))
  run staleFinishTest = busy.then(lose(OwnerChanged)).then(finish("stale")).expect(not(freshEffects))
  run detachTest = checked.then(endStep(false)).then(returned(Same)).then(release(true)).then(accept)
    .expect(safe and not(noReleasedStep))
  run noDetachTest = checked.then(endStep(true)).expect(not(stoppedInTime))
  run cleanupInPostcheckTest = returnedProof.then(endStep(false)).then(release(true)).then(accept)
    .expect(safe and not(noReleasedStep))
  run lateCleanupTest = done.then(endStep(false)).then(accept).expect(safe and not(noReleasedStep))
  run checkedRevocationTest = checked.then(lose(OwnerChanged)).then(returned(Same)).then(release(true))
    .expect(safe and not(noRevokedReturn))
  run postcheckRevocationTest = returnedProof.then(lose(BorrowEnded)).then(release(true))
    .expect(safe and not(noRevokedReturn)).then(confirm(Same, BorrowEnded, "normal")).expect(not(current))
  run lateRevocationTest = done.then(lose(SessionEnded)).expect(safe and not(noRevokedReturn))
  run beforePostcheckTest = checked.then(confirm(Same, Live, "early")).expect(not(storage))
  run beforeReleaseTest = returnedProof.then(confirm(Same, Live, "early")).expect(not(storage))
  run runningCopyTest = busy.then(reserve("copy")).expect(not(unique))
  run canceledCopyTest = busy.then(stop).then(reserve("copy")).expect(not(unique))
  run postcheckCopyTest = returnedProof.then(reserve("copy")).expect(not(unique))
  run failedCopyTest = returnedProof.then(release(false)).then(reserve("copy")).expect(not(unique))
  run releasedCopyTest = done.then(reserve("copy")).expect(not(unique))
  run acceptedCopyTest = done.then(accept).then(reserve("copy")).expect(not(unique))
}
