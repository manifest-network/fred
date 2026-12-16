// ENG-2310. One local relay, after a successful start. Model a stalled
// input pump with a full receive window. Pending output can remain idle.
// Polling and deadlines are explicit events with no scheduling bound.
module migrationPressure {
  type Job = InputPump | OutputPump | Leader
  pure val jobs = Set(InputPump, OutputPump, Leader)
  type Wire = Open | TlsEnd | Hangup | QueuedFin | Silent
  type Loss = PumpAbort | TerminalAbort | Partition
  type Phase = Pumping | Joined | Terminal | Stopping | Returned | Accepted
  type State = {
    phase: Phase, pending: Set[Job], interrupted: Set[Job],
    wire: Wire, blocked: bool, expired: bool,
    probedLoss: bool, falseAlarm: bool, abortive: bool,
  }
  var s: State
  action init = s' = {
    phase: Pumping, pending: jobs, interrupted: Set(),
    wire: Open, blocked: false, expired: false,
    probedLoss: false, falseAlarm: false, abortive: true,
  }

  val active = s.phase == Pumping or s.phase == Joined or s.phase == Terminal
  // The child can stop reading before or after its output ends.
  // The TCP window can fill whenever the input pump is still pending.
  action stall = all {
    s.phase == Pumping, s.pending.contains(InputPump), s.wire == Open,
    s' = { ...s, blocked: true },
  }
  action resume = all {
    s.blocked, s.phase == Pumping, s.wire == Open,
    s' = { ...s, blocked: false },
  }
  action localSuccess = {
    nondet job = s.pending.oneOf()
    all {
      s.phase == Pumping, not(s.blocked),
      s.wire == Open or s.wire == TlsEnd,
      s' = { ...s, pending: s.pending.exclude(Set(job)) },
    }
  }

  // The receiver can finish earlier and send TLS close_notify while
  // our leader is still running. TCP stays open for the final record.
  // TlsEnd models processing the notification on a readable connection.
  // A notification behind unread data is still Open to this pump.
  action halfClose = all {
    active, s.wire == Open, not(s.blocked),
    not(s.pending.contains(OutputPump)),
    s' = { ...s, wire: TlsEnd },
  }
  // A reachable peer still pumping or joining uses abortive close.
  // After restoring normal close, the peer can cancel in the terminal
  // exchange. Its FIN behind queued data is indistinguishable locally
  // from a silent partition until the session deadline intervenes.
  action loss(cause: Loss, reset: bool): bool = all {
    active, s.wire == Open or s.wire == TlsEnd,
    cause != TerminalAbort or not(s.pending.contains(OutputPump)),
    s' = { ...s, wire: if (cause == Partition or (cause == TerminalAbort and s.blocked)) Silent
      else if (s.blocked and not(reset)) QueuedFin else Hangup },
  }
  action lose(reset: bool): bool = {
    nondet cause = Set(PumpAbort, TerminalAbort, Partition).oneOf()
    loss(cause, reset)
  }

  // Stop requests interrupt outstanding local work. Neither a request
  // nor a wait on the leader is evidence of an empty worker domain.
  pure def interrupt(before: State, allJobs: bool): State = {
    ...before, phase: Stopping,
    interrupted: if (allJobs) before.pending else before.pending.exclude(Set(InputPump)),
  }
  action probe(fault: str): bool = {
    val lost = s.wire == Hangup
    val mistaken = s.wire == TlsEnd and fault == "tls"
    val inspected = { ...s, probedLoss: lost or s.wire == QueuedFin, falseAlarm: mistaken }
    all {
      s.phase == Pumping,
      s' = if (mistaken or (lost and (fault != "read" or (s.pending.contains(InputPump) and not(s.blocked)))))
        interrupt(inspected, fault != "pipe") else inspected,
    }
  }
  action deadline(enforce: bool): bool = {
    val timed = { ...s, expired: true }
    all {
      active, s' = if (enforce) interrupt(timed, true) else timed,
    }
  }
  action cancel = all { active, s' = interrupt(s, true) }
  action settle = {
    nondet job = s.interrupted.oneOf()
    all {
      s.phase == Stopping,
      s' = { ...s, pending: s.pending.exclude(Set(job)),
        interrupted: s.interrupted.exclude(Set(job)) },
    }
  }
  action finish(check: bool): bool = all {
    s.phase == Stopping, s.pending == Set() or not(check),
    s' = { ...s, phase: Returned },
  }

  // A stop may still win after the watcher and all local work join.
  // Keep abortive close until the Wait owner accepts the result.
  action joinPumps(early: bool): bool = all {
    s.phase == Pumping, s.pending == Set(),
    s' = { ...s, phase: Joined, abortive: not(early) },
  }
  // An immediate normal Close after exchange must preserve queued bytes.
  action acceptPumps(restore: bool): bool = all {
    s.phase == Joined,
    s' = { ...s, phase: Terminal, abortive: not(restore) },
  }
  action exchange = all {
    s.phase == Terminal, s.wire == TlsEnd, s' = { ...s, phase: Accepted },
  }
  action step = any {
    stall, resume, localSuccess, halfClose, lose(true), probe("normal"),
    deadline(true), cancel, settle, finish(true), joinPumps(false), acceptPumps(true), exchange, s' = s,
  }

  // A completed observation, never mere passage of time, obligates a
  // stop. The kernel can delay settlement independently of that request.
  val noticed = (s.probedLoss or s.expired) implies (s.phase == Stopping or s.phase == Returned)
  val interrupted = s.phase == Stopping implies s.interrupted == s.pending
  val joined = (s.phase == Returned or s.phase == Joined or s.phase == Terminal or s.phase == Accepted) implies s.pending == Set()
  val validClose = not(s.falseAlarm) and (s.phase == Joined implies s.abortive)
    and ((s.phase == Terminal or s.phase == Accepted) implies not(s.abortive))
  val safe = and { noticed, interrupted, joined, validClose }
  action onlyReadBlocked = any {
    step, all { s.pending.contains(InputPump), s.blocked, probe("read") },
  }
  action onlyReadFinished = any {
    step, all { not(s.pending.contains(InputPump)), not(s.blocked), probe("read") },
  }
  action queueClose = any { step, lose(false) }
  action confuseTls = any { step, probe("tls") }
  action forgetInput = any { step, probe("pipe") }
  action skipDeadline = any { step, deadline(false) }
  action abandon = any { step, finish(false) }
  action keepReset = any { step, acceptPumps(false) }
  action earlyFin = any { step, joinPumps(true) }

  val noSuccess = s.phase != Accepted
  val noBlockedStop = not(s.phase == Returned and s.blocked and s.probedLoss and not(s.expired))
  // These witness paths restrict step so that the only possible return
  // has the selected history. They add no state to the safety model.
  action afterOutput = any {
    localSuccess,
    all { s.pending == Set(InputPump, Leader), stall },
    all { s.blocked, loss(PumpAbort, true) },
    probe("normal"), settle, finish(true),
  }
  val noPostOutputReturn = s.phase != Returned
  action terminalDelay = any {
    localSuccess, stall,
    all { s.blocked, loss(TerminalAbort, true) },
    all { s.wire == Silent, deadline(true) }, settle, finish(true),
  }
  val noTerminalTimeout = not(s.phase == Returned and s.wire == Silent and s.expired)
  val noSilentStop = not(s.phase == Returned and s.blocked and s.wire == Silent and s.expired)
}
