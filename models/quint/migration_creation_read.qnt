// ENG-2304. Refine the chain observation after registration of one
// signed transaction. A creation event identifies a candidate only.
// A fresh lease read, placement exclusion and the pending budget are
// separate obligations. This reader has no broadcast or mutation step.
module migrationCreationRead {
  type Phase = Lookup | Inspect | Reply | Reported | Unavailable | Inconsistent | Interrupted
  type Event = { events: int, unique: bool, target: int, tenant: int, provider: int,
                 manifest: int, items: int }
  type Transaction = { hash: int, height: int, success: bool, created: Event }
  type Block = { chain: int, height: int, raw: int, copies: int }
  type Evidence = { tx: Transaction, block: Block, resultFound: bool, blockFound: bool }
  type Fault = Sound | TrustHash | TrustHeight | TrustCode | TrustNoEvent | TrustTwoEvents | TrustKeys
    | TrustEmptyTarget | TrustSourceLease | TrustTenant | TrustProvider | TrustWrongManifest | TrustMissingManifest | TrustItems
    | MissingIsMismatch | MismatchIsMissing | IgnoreChain
    | TrustBlock | TrustBytes | TrustNoMatch | TrustTwoMatches | UseHint
    | SkipLifetime | SkipResultLifetime | SkipBlockLifetime | ReturnEarly
  type State = {
    phase: Phase, facts: Evidence, live: bool, boot: int, checkedTx: int,
    checkedBlock: int, candidate: int, result: int, registration: int, retried: bool, reissued: bool,
  }
  var s: State
  // IDs stand for equality classes. Target 1 is the source, 0 is absent
  // and 3 is a different lease supplied as a hint by the caller.
  pure val event = { events: 1, unique: true, target: 2, tenant: 1, provider: 1, manifest: 1, items: 2 }
  pure val tx = { hash: 1, height: 5, success: true, created: event }
  pure val block = { chain: 1, height: 5, raw: 1, copies: 1 }
  pure val exact = { tx: tx, block: block, resultFound: true, blockFound: true }
  // A second genuine target and height. Neither comes from the
  // registration or a requested target ID.
  pure val another = { ...exact, tx: { ...tx, height: 7, created: { ...event, target: 4 } },
                        block: { ...block, height: 7 } }
  action start(facts: Evidence): bool = s' = {
    phase: Lookup, facts: facts, live: true, boot: 1, checkedTx: 0, checkedBlock: 0,
    candidate: 0, result: 0, registration: 1, retried: false, reissued: false,
  }
  val terminal = Set(Reported, Unavailable, Inconsistent, Interrupted).contains(s.phase)
  action cancel = all { s.live, not(terminal), s' = { ...s, live: false } }

  pure def unavailable(f: Fault): Phase = if (f == MissingIsMismatch) Inconsistent else Unavailable
  pure def mismatch(f: Fault): Phase = if (f == MismatchIsMissing) Unavailable else Inconsistent
  action lookup(f: Fault): bool = {
    val t = s.facts.tx
    val a = t.created
    val confirmed = and {
      t.hash == s.registration or f == TrustHash,
      t.height > 0 or f == TrustHeight,
      t.success or f == TrustCode,
      (a.events >= 1 or f == TrustNoEvent) and (a.events <= 1 or f == TrustTwoEvents),
      a.unique or f == TrustKeys,
      (a.target != 0 or f == TrustEmptyTarget) and (a.target != 1 or f == TrustSourceLease),
      a.tenant == event.tenant or f == TrustTenant,
      a.provider == event.provider or f == TrustProvider,
      a.manifest == event.manifest or (a.manifest == 0 and f == TrustMissingManifest)
        or (a.manifest != 0 and f == TrustWrongManifest),
      a.items == event.items or f == TrustItems,
    }
    all {
      s.phase == Lookup,
      s' = if (not(s.live) and f != SkipResultLifetime) { ...s, phase: Interrupted }
           else if (not(s.facts.resultFound)) { ...s, phase: unavailable(f) }
           else if (not(confirmed)) { ...s, phase: mismatch(f) }
           else { ...s, phase: Inspect, checkedTx: s.boot,
                  candidate: if (f == UseHint) 3 else a.target },
    }
  }
  action inspect(f: Fault): bool = {
    val b = s.facts.block
    val matches = and {
      b.chain == 1 or f == IgnoreChain,
      b.height == s.facts.tx.height or f == TrustBlock,
      b.raw == s.registration or f == TrustBytes,
      (b.copies >= 1 or f == TrustNoMatch) and (b.copies <= 1 or f == TrustTwoMatches),
    }
    all {
      s.phase == Inspect,
      s' = if (not(s.live) and f != SkipBlockLifetime) { ...s, phase: Interrupted }
           else if (not(s.facts.blockFound)) { ...s, phase: unavailable(f) }
           else if (not(matches)) { ...s, phase: mismatch(f) }
           else { ...s, phase: Reply, checkedBlock: s.boot },
    }
  }
  action reply(f: Fault): bool = all {
    s.phase == Reply or (f == ReturnEarly and s.phase == Inspect),
    s' = if (not(s.live) and f != SkipLifetime) { ...s, phase: Interrupted }
         else { ...s, phase: Reported, result: s.candidate },
  }

  // The second lookup can retrieve the original result after an
  // unavailable response. A completed observation also belongs to
  // the old client. Restart must read both records again, even when
  // their contents match. The registered bytes cannot change.
  action restart(cached: bool, replace: bool): bool = all {
    s.boot == 1,
    s' = if (cached) { ...s, boot: 2, live: true }
         else { ...s, boot: 2, live: true, phase: Lookup, checkedTx: 0, checkedBlock: 0,
                retried: s.phase == Unavailable, reissued: s.phase == Reported,
                candidate: 0, result: 0, registration: if (replace) 2 else s.registration,
                facts: { ...s.facts, resultFound: true, blockFound: true } },
  }
  action query = lookup(Sound)
  action fetch = inspect(Sound)
  action answer = reply(Sound)
  action reboot = restart(false, false)
  action step = any { query, fetch, answer, cancel, reboot, s' = s }

  // These oracles compare the full observed objects and boot numbers.
  // No property consults a fault selector or the reader's guard result.
  val fixed = s.registration == 1
  val target = s.facts.tx.created.target
  val knownResult = s.facts.tx == tx or s.facts.tx == another.tx
  val knownBlock = s.facts == exact or s.facts == another
  val fromTx = s.checkedTx != 0 implies and {
    s.facts.resultFound, knownResult, s.checkedTx == s.boot,
    s.candidate == s.facts.tx.created.target,
  }
  val inBlock = s.checkedBlock != 0 implies and {
    s.facts.blockFound, knownBlock, s.checkedBlock == s.boot, s.checkedTx == s.boot,
  }
  val honest = if (s.phase == Reported)
    and { s.live, s.result == target, s.checkedBlock == s.boot, knownBlock }
    else s.result == 0
  // A missing observation is not proof of a failed transaction.
  val outage = not(s.facts.resultFound) or (knownResult and not(s.facts.blockFound))
  val classified = and {
    (s.phase == Interrupted) implies not(s.live),
    (s.phase == Unavailable) implies (s.live and outage),
    (s.phase == Inconsistent) implies (s.live and not(outage) and not(knownBlock)),
  }
  val safe = and { fixed, fromTx, inBlock, honest, classified }

  action init = any {
    start(exact),
    start(another),
    start({ ...exact, resultFound: false }),
    start({ ...exact, blockFound: false }),
    start({ ...exact, tx: { ...tx, hash: 2 } }),
    start({ ...exact, tx: { ...tx, height: 0 } }),
    start({ ...exact, tx: { ...tx, success: false } }),
    start({ ...exact, tx: { ...tx, created: { ...event, events: 0 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, events: 2 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, unique: false } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, target: 0 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, target: 1 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, tenant: 2 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, provider: 2 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, manifest: 2 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, manifest: 0 } } }),
    start({ ...exact, tx: { ...tx, created: { ...event, items: 1 } } }),
    start({ ...exact, block: { ...block, chain: 2 } }),
    start({ ...exact, block: { ...block, height: 4 } }),
    start({ ...exact, block: { ...block, raw: 2 } }),
    start({ ...exact, block: { ...block, copies: 0 } }),
    start({ ...exact, block: { ...block, copies: 2 } }),
  }

  // Inject each regression separately alongside the ordinary actions.
  action wrongHash = any { step, lookup(TrustHash) }
  action badHeight = any { step, lookup(TrustHeight) }
  action failedTx = any { step, lookup(TrustCode) }
  action noEvent = any { step, lookup(TrustNoEvent) }
  action twoEvents = any { step, lookup(TrustTwoEvents) }
  action duplicateAttribute = any { step, lookup(TrustKeys) }
  action emptyUUID = any { step, lookup(TrustEmptyTarget) }
  action sameLease = any { step, lookup(TrustSourceLease) }
  action wrongTenant = any { step, lookup(TrustTenant) }
  action wrongProvider = any { step, lookup(TrustProvider) }
  action wrongManifest = any { step, lookup(TrustWrongManifest) }
  action missingManifest = any { step, lookup(TrustMissingManifest) }
  action wrongCount = any { step, lookup(TrustItems) }
  action otherChain = any { step, inspect(IgnoreChain) }
  action otherBlock = any { step, inspect(TrustBlock) }
  action differentBytes = any { step, inspect(TrustBytes) }
  action noMatch = any { step, inspect(TrustNoMatch) }
  action twoMatches = any { step, inspect(TrustTwoMatches) }
  action lateResult = any { step, lookup(SkipResultLifetime) }
  action lateBlock = any { step, inspect(SkipBlockLifetime) }
  action reuseCompleted = any { step, all { s.phase == Reported, restart(true, false) } }
  action resultOutageAsConflict = any { step, lookup(MissingIsMismatch) }
  action blockOutageAsConflict = any { step, inspect(MissingIsMismatch) }
  action eventConflictAsOutage = any { step, lookup(MismatchIsMissing) }
  action blockConflictAsOutage = any { step, inspect(MismatchIsMissing) }
  action acceptHint = any { step, lookup(UseHint) }
  action withoutBlock = any { step, reply(ReturnEarly) }
  action late = any { step, reply(SkipLifetime) }
  action reuseTx = any { step, all { s.phase == Inspect, restart(true, false) } }
  action reuseBlock = any { step, all { s.phase == Reply, restart(true, false) } }
  action replaceRegistration = any { step, restart(false, true) }

  // Reachable histories of the unmodified reader.
  val noBlockMismatch = not(s.phase == Inconsistent and s.checkedTx == s.boot and s.facts.block.raw != 1)
  val noRenewal = not(s.phase == Reported and s.boot == 2 and s.reissued and s.result == 4)
  val noResultOutage = not(s.phase == Unavailable and not(s.facts.resultFound))
  val noBlockOutage = not(s.phase == Unavailable and s.checkedTx == 1)
  val noCanceledRead = not(s.phase == Interrupted and s.checkedTx == s.boot and s.checkedBlock == 0)
  val noLateCancellation = not(s.phase == Interrupted and s.checkedBlock == s.boot)
  val noMismatch = not(s.phase == Inconsistent and s.facts.tx.created.manifest != 1)
  val noSecondTarget = not(s.phase == Reported and s.result == 4)
  val noSuccess = not(s.phase == Reported and s.boot == 1)
  val noRetry = not(s.phase == Reported and s.boot == 2 and s.retried)

  // A bounded RPC eventually resolves, including an unavailable result.
  // After restart a successful retry additionally needs a live caller
  // and an exact result and block on the same trusted chain.
  action recover = any {
    all { s.boot == 1, step },
    all { s.boot == 2, any { query, fetch, answer, s' = s } },
  }
  temporal completes = not(terminal) leadsTo terminal
  temporal resumes = (s.boot == 2 and knownBlock and s.phase == Lookup) leadsTo (s.phase == Reported)
  temporal progress = (weakFair(query, s) and weakFair(fetch, s) and weakFair(answer, s)) implies completes
  temporal progressWithoutQuery = (weakFair(fetch, s) and weakFair(answer, s)) implies completes
  temporal progressWithoutFetch = (weakFair(query, s) and weakFair(answer, s)) implies completes
  temporal progressWithoutAnswer = (weakFair(query, s) and weakFair(fetch, s)) implies completes
  temporal recovery = (weakFair(query, s) and weakFair(fetch, s) and weakFair(answer, s)) implies resumes
  temporal recoveryWithoutQuery = (weakFair(fetch, s) and weakFair(answer, s)) implies resumes
  temporal recoveryWithoutFetch = (weakFair(query, s) and weakFair(answer, s)) implies resumes
  temporal recoveryWithoutAnswer = (weakFair(query, s) and weakFair(fetch, s)) implies resumes
}
