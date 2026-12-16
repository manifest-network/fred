// ENG-2312. Destination view of one key with a retained request (1) and
// two different running prefixes (2, 3). Each prefix includes the intent
// digest and, for running sources, A's live fence. B allocates one fence.
// A stopped statement covers both fences and one frozen cohort. This
// refinement stops before any worker, transfer or irreversible handoff.
module migrationBinding {
  type Phase = Absent | Held | Waiting | Bound | Canceled
  type State = {
    phase: Phase, prefix: int, charged: int, canceled: bool,
    // The journal has room for a prefix plus one extension. Other keys
    // can spend a free unit, but cannot consume a promised extension.
    bytes: int, other: int,
    stamp: int, first: int, boundPrefix: int, boundFence: int,
    receipt: int, old: bool, answer: int,
  }
  var s: State
  action init = {
    s' = { phase: Absent, prefix: 0, charged: 0, canceled: false, bytes: 0,
           other: 0, stamp: 0, first: 0, boundPrefix: 0, boundFence: 0,
           receipt: 0, old: false, answer: 0 }
  }

  action reserve(prepay: bool, checkCancel: bool): bool = {
    nondet p = Set(1, 2, 3).oneOf()
    val cost = if (p == 1 or not(prepay)) 1 else 2
    all {
      s.phase == Absent or (not(checkCancel) and s.phase == Canceled and s.prefix == p),
      s.other + cost <= 2,
      s' = { ...s, phase: if (p == 1) Held else Waiting, prefix: p,
             charged: 1, bytes: cost },
    }
  }
  action occupy = all {
    s.other + s.bytes < 2, s' = { ...s, other: s.other + 1 },
  }
  action cancel(check: bool): bool = {
    nondet p = Set(1, 2, 3).oneOf()
    all {
      s.other < 2, s.phase == Absent or not(check) or p == s.prefix,
      s' = { ...s, phase: Canceled, prefix: p, canceled: true, charged: 0,
             stamp: 0, bytes: 1, boundPrefix: if (s.phase == Absent) p else s.prefix },
    }
  }
  action bind(checkPrefix: bool, checkFence: bool, exact: bool): bool = {
    nondet p = Set(2, 3).oneOf()
    nondet fence = Set(1, 2).oneOf()
    nondet cohort = Set(1, 2).oneOf()
    all {
      s.phase == Waiting or s.phase == Bound, s.other == 0,
      not(checkPrefix) or s.prefix == p, not(checkFence) or fence == 1,
      not(exact) or s.stamp == 0 or s.stamp == cohort,
      s' = { ...s, phase: Bound, bytes: 2, boundPrefix: p, boundFence: fence,
             stamp: cohort, first: if (s.first == 0) cohort else s.first,
             receipt: cohort, old: false },
    }
  }
  action restart = all {
    s.receipt > 0, s' = { ...s, old: true },
  }
  action read(checkIssuer: bool, checkPhase: bool): bool = all {
    s.receipt > 0, not(checkIssuer) or not(s.old),
    not(checkPhase) or s.phase == Bound, s' = { ...s, answer: s.receipt },
  }
  action step = any {
    all {
      s.answer == 0,
      any { reserve(true, true), occupy, cancel(true), bind(true, true, true),
            restart, read(true, true) },
    },
    s' = s,
  }

  val conserved = s.charged == (if (s.phase == Canceled or s.phase == Absent) 0 else 1)
  val promised = and { s.bytes + s.other <= 2, s.phase == Waiting implies s.other == 0 }
  val irrevocable = s.canceled implies s.phase == Canceled
  val identified = (s.phase == Bound or s.phase == Canceled) implies s.boundPrefix == s.prefix
  val fenced = s.phase == Bound implies s.boundFence == 1
  val immutable = s.phase == Bound implies s.stamp == s.first
  val live = s.answer > 0 implies and { not(s.old), s.phase == Bound, s.answer == s.first }
  val safe = and { conserved, promised, irrevocable, identified, fenced, immutable, live }
  val neverRead = s.answer == 0
  val neverRetained = s.phase != Held
  val neverCancelBound = not(s.phase == Canceled and s.first > 0)

  action noSpace = any { step, reserve(false, true) }
  action revive = any { step, reserve(true, false) }
  action foreignAbort = any { step, cancel(false) }
  action wrongPrefix = any { step, bind(false, true, true) }
  action wrongFence = any { step, bind(true, false, true) }
  action rebind = any { step, bind(true, true, false) }
  action expiredReceipt = any { step, read(false, true) }
  action afterRefund = any { step, read(true, false) }
}
