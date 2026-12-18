module migrationReceiptCommitTests {
  import migrationReceiptCommit.* from "./migration_receipt_commit"

  run collect = init.then(drain(Sound, false))
    .expect(safe and s.phase == Drained and s.prefix == prior)

  run check = collect.then(reserve).then(inspect(Sound))
    .expect(safe and locked and s.inspected)

  run commit = check.then(record(Sound, "exact"))
    .expect(safe and s.phase == Written and s.prefix == whole and not(locked))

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
    .expect(safe and not(neverStranded) and not(s.inspected) and not(locked))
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

  run lostUnauthorizedDrainTest = init.then(damage(OtherGroup, false))
    .then(drain(OtherGroup, true))
    .expect(s.phase == Compared and s.checkpoint == Dirty and not(drained))
    .then(crash).expect(not(drained))

  run canceledDrainTest = init.then(damage(CallerEnded, false))
    .then(drain(CallerEnded, false)).expect(not(drained))

  run staleFundingTest = init.then(damage(LostFunding, false))
    .then(drain(LostFunding, false)).expect(not(drained))

  run staleBookingTest = init.then(damage(Superseded, false))
    .then(drain(Superseded, false)).expect(not(drained))

  run lostReplyGrantTest = init.then(drain(Sound, true)).then(damage(InvalidGrant, false))
    .then(drain(InvalidGrant, false)).expect(not(drained) and s.dirtyWrites == 1)

  run releaseFailedInspectionTest = collect.then(damage(ChangedRoot, false))
    .then(reserve).then(release(false))
    .expect(safe and s.phase == Drained and not(locked) and not(s.inspected))

  run cancelDuringInspectionTest = collect.then(reserve).then(damage(CallerEnded, false))
    .then(release(false)).then(retry)
    .expect(safe and s.phase == Drained and not(locked) and not(s.inspected))
    .then(reserve).then(inspect(Sound)).then(record(Sound, "exact")).then(acknowledge(false))
    .expect(safe and not(neverRetried) and s.appends == 1)

  run cancelAfterInspectionTest = check.then(damage(CallerEnded, false)).then(release(false))
    .expect(safe and s.checkpoint == Dirty and not(s.inspected) and not(locked))
    .then(retry).then(reserve).then(inspect(Sound)).then(record(Sound, "exact"))
    .then(acknowledge(false)).expect(safe and not(neverRetried) and s.appends == 1)

  run retainCheckTest = check.then(damage(CallerEnded, false))
    .then(release(true)).expect(not(exact))

  run cancelAfterCommitTest = commit.then(damage(CallerEnded, false)).then(retry)
    .expect(safe and s.phase == Drained and s.checkpoint == Received and not(s.inspected))
    .then(reserve).then(inspect(Sound)).then(record(Sound, "exact")).then(acknowledge(false))
    .expect(safe and not(neverRetried) and s.appends == 1 and s.dirtyWrites == 1)

  run changedReplayMemberTest = commit.then(missReply).then(damage(WrongMember, false))
    .then(reserve).then(inspect(Sound)).then(record(WrongMember, "exact"))
    .expect(not(authorized) and linear)

  run changedReplaySetTest = commit.then(missReply).then(damage(WrongDurable, false))
    .then(reserve).then(inspect(Sound)).then(record(WrongDurable, "exact"))
    .expect(not(authorized) and linear)

  run duplicateDirtyWriteTest = init.then(drain(Sound, true))
    .then(drainOnce(Sound, false, "duplicate")).expect(not(singleDrain))

  run splitCommitTest = check.then(record(Sound, "split"))
    .expect(s.checkpoint == Received and s.prefix == prior and not(linear))

  run dirtyCountMismatchTest = collect.then(damage(WrongDurable, false))
    .then(reserve).then(inspect(Sound)).then(record(WrongDurable, "exact"))
    .expect(not(authorized) and linear)

  run dirtyStampMismatchTest = collect.then(damage(WrongStamp, false))
    .then(reserve).then(inspect(Sound)).then(record(WrongStamp, "exact"))
    .expect(not(authorized) and linear)

  run falseDrainTest = init.then(drainOnce(Sound, false, "skip"))
    .expect(not(drained) and singleDrain and linear)

  run falseCommitTest = check.then(record(Sound, "pretend"))
    .expect(not(exact) and linear and s.inspected)

  run staleReplyTest = commit.then(damage(CallerEnded, false)).then(retryCaller(true))
    .expect(not(exact) and s.phase == Written and not(s.inspected))

  run retriedBadDrainTest = init.then(damage(CallerEnded, false))
    .then(drain(CallerEnded, true)).expect(not(drained))
    .then(retry).then(drain(Sound, false)).expect(not(drained) and s.phase == Drained)

  run retriedBadAppendTest = check.then(damage(CallerEnded, false))
    .then(record(CallerEnded, "exact")).expect(not(authorized))
    .then(retry).then(reserve).then(inspect(Sound)).then(record(Sound, "exact"))
    .expect(not(authorized) and s.appends == 1 and s.phase == Written)

  run inheritPinTest = collect.then(reserve).then(damage(CallerEnded, false))
    .expect(safe and s.holder == Original)
    .then(inheritPin).expect(not(exclusive) and s.holder == Original and caller == Replacement)

  run inheritInspectionTest = check.then(damage(CallerEnded, false))
    .then(inheritPin).expect(not(exclusive) and s.inspected)

  run wrongDrainStampTest = init.then(damage(WrongStamp, false))
    .then(drain(WrongStamp, false)).expect(not(drained))

  run wrongDrainReplayStampTest = init.then(drain(Sound, true)).then(damage(WrongStamp, false))
    .then(drain(WrongStamp, false)).expect(not(drained) and s.dirtyWrites == 1)

  run wrongReplayStampTest = commit.then(missReply).then(damage(WrongStamp, false))
    .then(reserve).then(inspect(Sound)).then(record(WrongStamp, "exact"))
    .expect(not(authorized) and linear)
}
