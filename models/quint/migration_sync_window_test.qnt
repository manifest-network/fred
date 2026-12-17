module migrationSyncWindowTests {
  import migrationSyncWindow.* from "./migration_sync_window"

  run exactReturnTest = init.then(begin(Enforce)).then(complete(true, Enforce))
    .then(offer(Original)).then(join(Enforce)).expect(safe and s.accepted)
  run skipTest = init.then(offer(Missing)).then(join(Enforce))
    .expect(safe and not(s.accepted))
  run foreignTest = init.then(begin(Enforce)).then(complete(true, Enforce))
    .then(offer(AnotherOpening)).then(join(Enforce)).expect(safe and not(s.accepted))
  run copiedFieldsTest = init.then(begin(Enforce)).then(complete(true, Enforce))
    .then(offer(Rebuilt)).then(join(Enforce)).expect(safe and not(s.accepted))
  run failedStorageTest = init.then(begin(Enforce)).then(complete(false, Enforce))
    .then(offer(Missing)).then(join(Enforce)).expect(safe and not(s.accepted))
  run closingTest = init.then(begin(Enforce)).then(offer(Missing))
    .then(complete(true, Enforce)).then(join(Enforce))
    .expect(safe and s.overlapped and s.phase == Failed and not(s.accepted))
  run revokedTest = init.then(begin(Enforce)).then(complete(true, Enforce))
    .then(offer(Original)).then(revoke).then(join(Enforce)).expect(safe and not(s.accepted))
}
