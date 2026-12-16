// ENG-2310. One healthy protocol-31 shutdown with a final client
// message and one outstanding sender chunk. Model the helper process
// between the client and the two local relay pipes. A failed command,
// broken pipe or lost link can still invalidate the entire exchange.
module migrationBridge {
  type Event = Goodbye | Forwarded | SenderExit | LastRead | LastWrite
             | ForwardEOF | HelperExit | ClientExit | ReverseEOF | Confirmed
  pure val events = Set(Goodbye, Forwarded, SenderExit, LastRead, LastWrite,
                        ForwardEOF, HelperExit, ClientExit, ReverseEOF, Confirmed)
  type State = { seen: Set[Event], aborted: bool, waitBoth: bool }
  var s: State

  action init = s' = { seen: Set(), aborted: false, waitBoth: false }

  // ClientExit also releases the client's copy of the reverse descriptor.
  // Its wait for HelperExit precedes closing the helper's input pipe.
  // LastWrite means the last full chunk was written into the client pipe.
  // ForwardEOF can accompany LastRead, before that write has completed.
  pure def ready(v: State, e: Event, fault: str): bool = {
    val d = v.seen
    match e {
      | Goodbye => true
      | Forwarded => d.contains(Goodbye)
      | SenderExit => d.contains(Forwarded)
      | LastRead => true
      | LastWrite => d.contains(LastRead)
      | ForwardEOF => d.contains(LastRead) and (d.contains(SenderExit) or fault == "early")
      | HelperExit => and {
          d.contains(ForwardEOF), d.contains(LastWrite) or fault == "drop",
          not(v.waitBoth) or d.contains(ClientExit),
        }
      | ClientExit => d.contains(HelperExit)
      | ReverseEOF => d.contains(ClientExit)
      | Confirmed => if (fault == "helper") d.contains(HelperExit)
                     else d.contains(ReverseEOF) and d.contains(SenderExit)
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
      not(s.seen.contains(Confirmed)), not(s.aborted) or fault == "ignore",
      s' = { ...s, seen: s.seen.union(Set(e)) },
    }
  }
  action abort = all {
    not(s.seen.contains(Confirmed)), s' = { ...s, aborted: true },
  }
  action step = any { advance("normal"), abort, s' = s }

  val canFinish = s.aborted or s.seen.contains(Confirmed) or choices(s, "normal") != Set()
  val endsInOrder = s.seen.contains(ForwardEOF) implies s.seen.contains(SenderExit)
  val drained = s.seen.contains(HelperExit) implies
    s.seen.contains(ForwardEOF) and s.seen.contains(LastWrite)
  val bothProcesses = s.seen.contains(Confirmed) implies s.seen == events
  val confirmed = s.seen.contains(Confirmed) implies not(s.aborted)
  val safe = and { canFinish, endsInOrder, drained, bothProcesses, confirmed }

  action waitForClient = any {
    step, all { s.seen == Set(), s' = { ...s, waitBoth: true } },
  }
  action earlyEnd = any { step, advance("early") }
  action dropTail = any { step, advance("drop") }
  action helperOnly = any { step, advance("helper") }
  action ignoreAbort = any { step, advance("ignore") }

  val noSuccess = not(s.seen.contains(Confirmed))
  val noBufferedEnd = not(s.seen.contains(ForwardEOF) and not(s.seen.contains(LastWrite)))
  val noLateAbort = not(s.aborted and s.seen.contains(ReverseEOF))
}
