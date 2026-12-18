// ENG-2310. Each schedule fixes the state at receiver exit. These
// schedules cover short paths that sampling can easily miss.
module migrationVerificationTests {
  import migrationVerification.* from "./migration_verification"

  run rebooked = joined(Populated, Original, false)
    .then(lose(Rebooked))
    .then(reserve("normal"))
    .expect(safe and s.phase == Reserved and not(s.creationAttempted))
    .then(prepare("normal"))
    .expect(safe and not(noDeferredOwner))

  run rebookedBeforeReservationTest = rebooked.then(deny)
    .expect(safe and not(noDeferredRefusal) and quiet)

  run creationWithoutOwnerTest = rebooked.then(start("owner"))
    .expect(not(bounded) and s.pending)

  run storageDeviceBeforeReservationTest = joined(Unchanged, Original, false)
    .then(lose(WrongDevice)).then(reserve("normal")).then(prepare("normal"))
    .expect(safe and not(noDeferredDevice))
    .then(deny).expect(safe and not(noDeferredRefusal))

  run wrongDeviceCreationTest = joined(Unchanged, Original, false)
    .then(lose(WrongDevice)).then(reserve("normal")).then(prepare("normal"))
    .then(start("device")).expect(not(bounded) and s.pending)

  run changedAccessBeforeReservationTest = joined(AccessChanged, Original, false)
    .then(reserve("normal")).expect(safe and s.phase == Reserved)
    .then(deny).expect(safe and not(noChangedAccess) and quiet and not(s.creationAttempted))

  run ignoreAccessTest = joined(AccessChanged, Original, false)
    .then(reserve("normal")).then(prepare("access"))
    .expect(not(admitted) and s.phase == Prepared)

  run deniedCreationTest = joined(Populated, Invalid, false)
    .then(reserve("normal")).then(deny).expect(safe and not(noSpentInvalid))
    .then(start("denied")).expect(not(bounded) and s.pending)

  run invalidDescriptionSpendsSlotTest = joined(Populated, Invalid, false)
    .then(reserve("normal")).expect(safe and s.phase == Reserved)
    .then(deny).expect(safe and not(noSpentInvalid))

  run changedMarkerSpendsSlotTest = joined(OtherMarker, Original, false)
    .then(reserve("normal"))
    .then(deny).expect(safe and s.phase == Denied and quiet)

  run changedOwnerAfterReservationTest = joined(Unchanged, Original, false)
    .then(reserve("normal")).then(lose(Rebooked)).then(prepare("normal"))
    .then(deny).expect(safe and not(s.deferred) and not(s.creationAttempted))

  run groupLossIsLocalTest = joined(Unchanged, Original, false)
    .then(lose(NewGroup)).expect(not(reservationLive))
    .then(reserve("group")).expect(not(admitted))

  run prepared = joined(Populated, Original, true)
    .then(expireGrant).then(writerExit)
    .then(reserve("normal")).then(prepare("normal"))
    .expect(safe and s.phase == Prepared and not(s.creationAttempted))

  run sessionExpiresBeforeCreateTest = prepared.then(lose(Expired))
    .then(deny).expect(safe and s.phase == Denied and not(s.creationAttempted))

  run staleStartTest = prepared.then(lose(Expired)).then(start("expired"))
    .expect(not(bounded) and s.pending)

  run startGrantCanExpireTest = prepared.then(start("normal"))
    .then(appear).then(lend("normal"))
    .expect(safe and s.phase == Reading and s.startGrantExpired)

  run raceCreationTest = prepared.then(start("normal")).then(crash)
    .expect(safe and s.pending and s.phase == Lost)
    .then(reconcile("creating")).expect(not(excluded))

  run interruptedCreationTest = prepared.then(start("normal")).then(crash)
    .then(appear).expect(safe and not(noLateReader))
    .then(exitOrphan).then(reconcile("normal"))
    .expect(safe and s.phase == Reconciled and quiet)
}
