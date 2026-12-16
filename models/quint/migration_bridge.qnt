// ENG-2310. One healthy protocol-31 shutdown with a final client
// message and one outstanding sender chunk. Model the helper process
// between the client and the two local relay pipes. SenderExit and
// ClientExit denote successful exits. See migration_relay.qnt for the
// authenticated terminal exchange. A failed command,
// broken pipe or lost link can still invalidate the entire exchange.
module migrationBridge {
  type Event = Goodbye | Forwarded | SenderEnd | SenderExit | LastRead | LastWrite
             | ForwardEOF | HelperExit | ClientExit | ReverseEOF | Confirmed
  pure val events = Set(Goodbye, Forwarded, SenderEnd, SenderExit, LastRead, LastWrite,
                        ForwardEOF, HelperExit, ClientExit, ReverseEOF, Confirmed)
  type Failure = Healthy | LinkLost | ClientLost
  type State = {
    seen: Set[Event], status: Failure, waitBoth: bool, helperExited: bool,
  }
  var s: State

  action init = s' = { seen: Set(), status: Healthy, waitBoth: false, helperExited: false }

  // A client can retain a reverse descriptor until it exits. Allow
  // both an early EOF after forwarding and a late EOF after client exit.
  // The sender can close stdout before the supervisor observes exit.
  // The client can wait for HelperExit before closing its input to
  // the helper. Also allow a client half-close after the last message.
  // LastWrite means the last full chunk was written into the client pipe.
  // ForwardEOF can accompany LastRead, before that write has completed.
  pure def ready(v: State, e: Event, fault: str): bool = {
    val d = v.seen
    match e {
      | Goodbye => true
      | Forwarded => d.contains(Goodbye)
      | SenderEnd => d.contains(Forwarded)
      | SenderExit => d.contains(SenderEnd)
      | LastRead => true
      | LastWrite => d.contains(LastRead)
      | ForwardEOF => d.contains(LastRead) and (d.contains(SenderEnd) or fault == "early")
      | HelperExit => and {
          d.contains(ForwardEOF), d.contains(LastWrite) or fault == "drop",
          not(v.waitBoth) or d.contains(ClientExit),
        }
      | ClientExit => d.contains(HelperExit)
      | ReverseEOF => d.contains(Forwarded)
      | Confirmed => if (fault == "helper") d.contains(HelperExit)
                     else and {
                       d.contains(ReverseEOF) or fault == "reverse",
                       d.contains(ClientExit) or fault == "client",
                       d.contains(SenderExit) or fault == "sender",
                     }
    }
  }
  pure def choices(v: State, fault: str): Set[Event] =
    events.exclude(v.seen).filter(e => ready(v, e, fault))

  // Every healthy non-stuttering step adds one new event. This checks
  // the absence of a circular wait without assuming scheduler fairness
  // or progress across a partition. See migrationPressure for stalls.
  action advance(fault: str): bool = {
    nondet e = choices(s, fault).oneOf()
    all {
      not(s.seen.contains(Confirmed)), s.status == Healthy or fault == "ignore",
      s' = { ...s, seen: s.seen.union(Set(e)) },
    }
  }
  // A dead client cannot finish the normal handshake. Termination
  // of its helper (pipe error or supervisor cleanup) is a separate
  // observation. This step does not release the worker domain.
  action abort(cause: Failure): bool = all {
    s.status == Healthy, not(s.seen.contains(Confirmed)),
    cause == LinkLost or (cause == ClientLost and not(s.seen.contains(ClientExit))),
    s' = { ...s, status: cause, helperExited: s.seen.contains(HelperExit) },
  }
  action exitAfterAbort = all {
    s.status != Healthy, not(s.helperExited), s' = { ...s, helperExited: true },
  }
  action healthy = any { advance("normal"), s' = s }
  action step = any { healthy, abort(ClientLost), abort(LinkLost), exitAfterAbort }
  // Exercise long healthy prefixes without depending on a simulator
  // avoiding both possible failures for every preceding event.
  action lateLoss = any { healthy, all { s.seen.contains(HelperExit), s.seen.contains(ReverseEOF), abort(LinkLost) } }

  val aborted = s.status != Healthy
  val canFinish = aborted or s.seen.contains(Confirmed) or choices(s, "normal") != Set()
  val endsInOrder = s.seen.contains(ForwardEOF) implies s.seen.contains(SenderEnd)
  val drained = s.seen.contains(HelperExit) implies
    s.seen.contains(ForwardEOF) and s.seen.contains(LastWrite)
  val bothProcesses = s.seen.contains(Confirmed) implies s.seen == events
  val confirmed = s.seen.contains(Confirmed) implies not(aborted)
  val safe = and { canFinish, endsInOrder, drained, bothProcesses, confirmed }

  action waitForClient = any {
    healthy, all { s.seen == Set(), s' = { ...s, waitBoth: true } },
  }
  action earlyEnd = any { healthy, advance("early") }
  action dropTail = any { healthy, advance("drop") }
  action helperOnly = any { healthy, advance("helper") }
  action skipClient = any { healthy, advance("client") }
  action skipSender = any { healthy, advance("sender") }
  action skipReverse = any { healthy, advance("reverse") }
  action ignoreAbort = any { step, advance("ignore") }

  val noSuccess = not(s.seen.contains(Confirmed))
  val noBufferedEnd = not(s.seen.contains(ForwardEOF) and not(s.seen.contains(LastWrite)))
  val noEarlyClose = not(s.seen.contains(ForwardEOF) and not(s.seen.contains(SenderExit)))
  val noEarlyReverse = not(s.seen.contains(ReverseEOF) and not(s.seen.contains(ClientExit)))
  val noLateReverse = not(s.seen.contains(ClientExit) and not(s.seen.contains(ReverseEOF)))
  val noHalfClose = not(s.seen.contains(ReverseEOF) and not(s.seen.contains(HelperExit)))
  val noCrashCleanup = not(s.status == ClientLost and s.helperExited and not(s.seen.contains(HelperExit)))
  val noLateAbort = not(aborted and s.seen.contains(ReverseEOF))
}
