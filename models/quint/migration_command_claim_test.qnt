// Concrete schedules for competing worker launch claims and pre-launch
// binding checks. TLC also explores arbitrary interleavings and mutants.
module migrationCommandClaimTests {
  import migrationCommandClaim.* from "./migration_command_claim"

  run competingClaimRefusedBeforeStartTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindB, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .expect(safe and s.stage == Returned and s.lastRefusal == Competing
      and s.boundA == NoCmd and s.boundB == Cmd1 and s.publishedCmd == NoCmd)
    .then(closeBorrow)
    .expect(safe and s.stage == Idle)

  run omittedBindingRefusedBeforeStartTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, OmitBind, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .expect(safe and s.stage == Returned and s.lastRefusal == Omitted
      and s.boundA == NoCmd and s.boundB == NoCmd and s.publishedCmd == NoCmd)
    .then(closeBorrow)
    .expect(safe and s.stage == Idle)

  run preBoundClaimRefusedLeavesCleanBorrowTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindA, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(BindA, Enforce))
    .then(publish)
    .then(finishBirth)
    .then(checkReturn(ClaimA, Enforce))
    .expect(safe and s.accepted and s.boundA == Cmd1)
    .then(closeBorrow)
    .then(openBorrow)
    .then(rejectPreBirth(ClaimA))
    .expect(safe and s.stage == Borrowed and s.borrowClean and s.lastRefusal == PreBirth)
    .then(beginExport(ClaimB, BindB, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(BindB, Enforce))
    .then(publish)
    .then(finishBirth)
    .then(checkReturn(ClaimB, Enforce))
    .expect(safe and s.accepted and s.reusedCleanBorrow and s.boundA == Cmd1 and s.boundB == Cmd2)

  run alreadyBoundOwnerRefusedOnSecondBorrowTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindA, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(Reject, Enforce))
    .expect(safe and s.stage == Returned and s.lastRefusal == LoanDenied and s.boundA == Cmd1)
    .then(closeBorrow)
    .then(openBorrow)
    .then(beginExport(ClaimB, BindA, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .expect(safe and s.stage == Returned and s.lastRefusal == OwnerDenied
      and s.boundA == Cmd1 and s.boundB == NoCmd and s.publishedCmd == NoCmd)

  run matchingClaimCompletesTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindA, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(BindA, Enforce))
    .then(publish)
    .then(finishBirth)
    .then(checkReturn(ClaimA, Enforce))
    .expect(safe and s.accepted and s.boundA == Cmd1 and s.publishedCmd == Cmd1)

  run secondBindingDeniedInsideCallbackTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindAB, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .expect(safe and s.stage == Returned and s.lastRefusal == OwnerDenied
      and s.commandOwner == HeldA and s.boundA == Cmd1 and s.boundB == NoCmd)

  run switchDeniedBeforeLoanTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindA, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(BindB, Enforce))
    .expect(safe and s.stage == Returned and s.lastRefusal == LoanDenied
      and s.commandOwner == HeldA and s.boundA == Cmd1 and s.boundB == NoCmd)
    .then(closeBorrow)
    .then(openBorrow)
    .then(rejectPreBirth(ClaimA))
    .expect(s.preBirthInBorrow)
    .then(closeBorrow)
    .expect(not(s.preBirthInBorrow))
    .then(openBorrow)
    .then(beginExport(ClaimB, BindB, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(BindB, Enforce))
    .then(publish)
    .then(finishBirth)
    .then(checkReturn(ClaimB, Enforce))
    .expect(safe and s.accepted and not(s.reusedCleanBorrow) and s.boundB == Cmd2)

  run oneWayBindingAdmitsWrongReturnTest = init
    .then(openBorrow)
    .then(beginExport(ClaimA, BindA, Enforce))
    .then(attach)
    .then(spend)
    .then(checkBeforeStart(Enforce))
    .then(checkBeforeLoan(BindB, ShareCommand))
    .expect(not(uniqueBinding) and s.stage == Lent)
    .then(publish)
    .then(finishBirth)
    .then(checkReturn(ClaimB, ShareCommand))
    .expect(s.accepted and not(exactReturn))
}
