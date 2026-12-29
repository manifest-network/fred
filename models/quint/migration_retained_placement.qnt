// ENG-2304. The provider still routes retained data after deprovision.
// Model one confirmed typed operation. The lifecycle capability and the
// placement are separate durable rows. A terminal callback consumes
// authority but leaves the generation on disk until placement deletion.
module migrationRetainedPlacement {
  type Change = Exact | OtherBackend | OtherID | MissingID | OtherTenant | OtherProvider
              | UnexpectedAttempt | ExplicitHold | Damaged | NoPrincipal
  type Row = { backend: int, id: int, tenant: int, provider: int, attempt: int,
               retired: bool, blocked: bool, corrupt: bool }
  type View = Live | Consumed | Offline | Quarantine | Missing
  type Outcome = Untried | First | Duplicate | Refusal
  type Use = Maintain | RecoverCallback | ReadOriginal
  type Fault = Correct | RejectRetired | IgnoreBackend | IgnoreID | IgnoreTenant | IgnoreProvider
             | IgnoreAttempt | IgnoreHold | IgnoreDamage | Revive | ForgetDelete
             | RepeatNotice | Stale | StaleReplay | FailToPersist | UseRetired | RetryRetired | TrustAbsent
             | MaintainAbsent | DropRetained | ReopenQuarantine | DestroyOnMismatch
  type State = { row: Row, removed: bool, damage: Change, view: View, restart: int,
                 consumed: int, reply: Outcome, unsafe: bool }
  var s: State
  pure val original = { backend: 1, id: 1, tenant: 1, provider: 1, attempt: 0,
                        retired: false, blocked: false, corrupt: false }
  action init = s' = { row: original, removed: false, damage: Exact, view: Live,
                       restart: 0, consumed: 0, reply: Untried, unsafe: false }

  // Inject a single inconsistent row while the store is closed. The
  // missing principal is a legacy encoding. It cannot prove a tenant.
  pure def alter(r: Row, c: Change): Row = match c {
    | Exact => r
    | OtherBackend => { ...r, backend: 2 }
    | OtherID => { ...r, id: 2 }
    | MissingID => { ...r, id: 0 }
    | OtherTenant => { ...r, tenant: 2 }
    | OtherProvider => { ...r, provider: 2 }
    | UnexpectedAttempt => { ...r, attempt: 2 }
    | ExplicitHold => { ...r, blocked: true }
    | Damaged => { ...r, corrupt: true }
    | NoPrincipal => { ...r, tenant: 0, provider: 0 }
  }
  val open = s.view != Offline
  val coherent = s.damage == Exact or s.damage == NoPrincipal
  action stop = all {
    open, s.restart < 2,
    s' = { ...s, view: Offline, restart: s.restart + 1, reply: Untried },
  }
  action alterDisk(c: Change): bool = all {
    not(open), not(s.removed), s.damage == Exact, c != Exact,
    s' = { ...s, row: alter(s.row, c), damage: c },
  }
  action discrepancy = {
    nondet c = Set(OtherBackend, OtherID, MissingID, OtherTenant, OtherProvider,
                   UnexpectedAttempt, ExplicitHold, Damaged, NoPrincipal).oneOf()
    alterDisk(c)
  }
  def classify(f: Fault): View = {
    val r = s.row
    val principal = (r.tenant == 0 and r.provider == 0) or
      ((r.tenant == 1 or f == IgnoreTenant) and (r.provider == 1 or f == IgnoreProvider))
    val matches = and {
      not(r.corrupt) or f == IgnoreDamage, not(r.blocked) or f == IgnoreHold,
      r.backend == 1 or f == IgnoreBackend, r.id == 1 or f == IgnoreID, principal,
      r.attempt == 0 or f == IgnoreAttempt, not(r.retired) or f != RejectRetired,
    }
    if (s.removed and f != ForgetDelete) Missing
    else if (not(matches) and not(f == ReopenQuarantine and s.restart == 2)) Quarantine
    else if (r.retired and f != Revive) Consumed
    else Live
  }
  action load(f: Fault): bool = all {
    not(open),
    val view = classify(f)
    s' = { ...s, view: view, removed: s.removed or (view == Quarantine and f == DestroyOnMismatch) },
  }
  action recover = load(Correct)

  // Matching ID and backend are checked before applying the callback.
  // Persisting the bit and counting the publication right are atomic.
  // Delivery to an external observer is not guaranteed.
  action deprovision(id: int, f: Fault): bool = {
    val eligible = (s.view == Live or (f == RepeatNotice and s.view == Consumed)) and
      (s.row.id == id or f == Stale)
    val replay = s.view == Consumed and (s.row.id == id or f == StaleReplay)
    val answer = if (eligible) First else if (replay) Duplicate else Refusal
    val expected = if (not(coherent) or s.removed or id != 1) Refusal
      else if (s.consumed == 0) First else Duplicate
    all {
      open,
      s' = if (eligible) { ...s, row: { ...s.row, retired: f != FailToPersist },
             view: Consumed, reply: answer, consumed: s.consumed + 1,
             unsafe: s.unsafe or (answer != expected) }
           else { ...s, reply: answer, unsafe: s.unsafe or (answer != expected) },
    }
  }
  action retire = deprovision(1, Correct)
  // Deleting this placement after retirement also deletes the consumed
  // row. Keep the old bytes only as history to detect resurrection.
  action discard(f: Fault): bool = all {
    s.view == Consumed or (s.view == Live and f == DropRetained),
    s' = { ...s, view: Missing, removed: true, reply: Untried },
  }

  // Hold all independent checks fixed. Reading original typed metadata
  // does not confer dispatch, billing or maintenance authority.
  action ask(kind: Use, f: Fault): bool = {
    val live = s.view == Live
    val named = s.row.tenant == 1 and s.row.provider == 1
    val permitted = match kind {
      | Maintain => (named or f == MaintainAbsent) and (live or (s.view == Consumed and f == UseRetired))
      | RecoverCallback => live or (s.view == Consumed and f == RetryRetired)
      | ReadOriginal => (live or s.view == Consumed) and (named or f == TrustAbsent)
    }
    val expected = not(s.removed) and coherent and (kind == ReadOriginal or s.consumed == 0)
      and (kind == RecoverCallback or s.damage == Exact)
    all { open, s' = { ...s, unsafe: s.unsafe or (permitted != expected) } }
  }
  action request = any { ask(Maintain, Correct), ask(RecoverCallback, Correct), ask(ReadOriginal, Correct) }
  action normal = any { stop, recover, retire, deprovision(0, Correct), deprovision(2, Correct), request, s' = s }
  action step = any { normal, discrepancy, discard(Correct) }

  val safe = and {
    not(s.unsafe), s.consumed <= 1, s.row.retired == (s.consumed == 1),
    s.removed implies (s.consumed == 1 and coherent),
    open implies (s.view == (if (s.removed) Missing else if (not(coherent)) Quarantine
                               else if (s.consumed == 1) Consumed else Live)),
  }
  temporal settles = (s.consumed == 0) leadsTo (s.consumed == 1 and open)
  temporal progress = (weakFair(recover, s) and weakFair(retire, s)) implies settles
  temporal noRecovery = weakFair(retire, s) implies settles
  temporal noCallback = weakFair(recover, s) implies settles

  // Real schedules that must reach these observations.
  val neverTerminal = not(s.reply == First and s.view == Consumed)
  val neverDuplicate = not(s.restart == 1 and s.reply == Duplicate and s.consumed == 1)
  val neverStale = not(s.view == Consumed and s.reply == Refusal)
  val neverActive = not(s.restart == 1 and s.view == Live)
  val neverSecond = not(s.restart == 2 and s.view == Consumed)
  val neverRemoved = not(s.view == Missing and s.reply == Refusal and s.restart == 1)
  val neverQuarantined = not(s.view == Quarantine and s.restart == 2 and s.row.retired)
  val neverMissingPrincipal = not(s.damage == NoPrincipal and s.view == Consumed)

  // Single deviations from the real transition relation.
  action allowOtherBackend = any { step, load(IgnoreBackend) }
  action allowOtherID = any { step, load(IgnoreID) }
  action allowOtherTenant = any { step, load(IgnoreTenant) }
  action allowOtherProvider = any { step, load(IgnoreProvider) }
  action allowUnexpectedAttempt = any { step, load(IgnoreAttempt) }
  action allowExplicitHold = any { step, load(IgnoreHold) }
  action allowDamaged = any { step, load(IgnoreDamage) }
  action rejectTombstone = any { step, load(RejectRetired) }
  action revive = any { step, load(Revive) }
  action forgetDelete = any { step, load(ForgetDelete) }
  action secondNotice = any { step, deprovision(1, RepeatNotice) }
  action staleNotice = any { step, deprovision(2, Stale) }
  action staleReplay = any { step, deprovision(2, StaleReplay) }
  action volatileStop = any { step, deprovision(1, FailToPersist) }
  action retiredMaintenance = any { step, ask(Maintain, UseRetired) }
  action retiredCallback = any { step, ask(RecoverCallback, RetryRetired) }
  action unboundSource = any { step, ask(ReadOriginal, TrustAbsent) }
  action unboundMaintenance = any { step, ask(Maintain, MaintainAbsent) }
  action dropActive = any { step, discard(DropRetained) }
  action reopenBad = any { step, load(ReopenQuarantine) }
  action removeQuarantine = any { step, load(DestroyOnMismatch) }
}
