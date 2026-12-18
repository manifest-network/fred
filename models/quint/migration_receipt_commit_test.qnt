module migrationReceiptCommitTests {
  import migrationReceiptCommit.* from "./migration_receipt_commit"

  run collect = init.then(drain(Sound, false))
    .expect(safe and s.phase == Drained and s.prefix == prior)

  run check = collect.then(reserve).then(inspect(Sound))
    .expect(safe and s.locked and s.inspected)

  run commit = check.then(record(Sound, "exact"))
    .expect(safe and s.phase == Written and s.prefix == whole and not(s.locked))

  run receiptTest = commit.then(acknowledge(false))
    .expect(safe and s.phase == Answered and s.dirtyWrites == 1 and s.appends == 1)

  run loseBothRepliesTest = init.then(drain(Sound, true))
    .expect(safe and s.phase == Compared and s.checkpoint == Dirty)
    .then(drain(Sound, false)).then(reserve).then(inspect(Sound))
    .then(record(Sound, "exact")).then(missReply)
    .expect(safe and s.phase == Drained and s.checkpoint == Received and not(s.inspected))
    .then(reserve).then(inspect(Sound)).then(record(Sound, "exact")).then(acknowledge(false))
    .expect(safe and not(neverReplayed) and s.dirtyWrites == 1 and s.appends == 1)

  run loseDrainAndReplaceGroupTest = init.then(drain(Sound, true))
    .then(damage(OtherGroup, false)).expect(safe)
    .then(drain(OtherGroup, false)).expect(not(drained))

  run crashBeforeDrainTest = init.then(crash)
    .expect(safe and s.checkpoint == Claimed and s.phase == Gone)

  run crashAfterCheckTest = check.then(crash)
    .expect(safe and not(neverStranded) and not(s.inspected) and not(s.locked))
    .then(recover(true)).expect(not(fresh))

  run readAfterCrashTest = commit.then(crash).then(recover(false))
    .expect(safe and s.phase == Drained and not(s.inspected))
    .then(reserve).then(inspect(Sound)).then(record(Sound, "exact")).then(acknowledge(false))
    .expect(safe and not(neverRecovered) and s.appends == 1)

  run oldReservationTest = check.then(damage(Superseded, false))
    .expect(safe and s.prefix == prior)
    .then(record(Superseded, "exact")).expect(not(authorized))

  run concurrentCleanupTest = check.then(damage(ChangedRoot, true))
    .expect(not(checked))

  run quotaChangedTest = collect.then(damage(ChangedProject, false))
    .then(reserve).then(inspect(ChangedProject)).expect(not(checked))

  run reusedLayoutTest = collect.then(reserve).then(inspect(Sound))
    .then(record(Sound, "exact")).then(missReply)
    .then(damage(ChangedLayout, false)).then(reserve)
    .then(inspect(ChangedLayout)).expect(not(checked))

  run endedCallerTest = commit.then(damage(CallerEnded, false))
    .expect(safe and not(neverRevoked)).then(acknowledge(true)).expect(not(current))

  run duplicateCommitTest = commit.then(missReply).then(reserve).then(inspect(Sound))
    .then(record(Sound, "duplicate")).expect(not(linear) and s.appends == 2)

  run foreignEpochTest = init.then(damage(OtherScope, false))
    .then(drain(OtherScope, false)).expect(not(drained))

  run missingSurveyTest = collect.then(reserve)
    .then(record(Sound, "unchecked")).expect(not(exact))
}
