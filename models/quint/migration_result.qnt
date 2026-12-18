// ENG-2310. Refine the private report in migrationVerification. The
// supervisor will not read until the trusted child exits. A single
// nonblocking write of at most PIPE_BUF bytes either fits immediately
// or fails. Use close-on-exec pipe ends. WriterOpen models a leaked
// writer. Challenge the decoder with malformed or substituted data.
module migrationResult {
  type Packet = Exact | Truncated | Extra | OtherFormat | OtherStage | OtherInput | ZeroDigest
  type Channel = Private | Full | WriterOpen
  type Phase = Preparing | Queued | Reaped | Reading | CheckingEnd | Accepted | Refused | Stuck
  type State = {
    phase: Phase, packet: Packet, channel: Channel,
    queued: bool, waited: bool, clean: bool, split: bool, remaining: int,
  }
  var s: State

  // Two units model a fixed-size message. A read may return either
  // one or both. The suffix, if present, is a third unit.
  pure def packetSize(p: Packet): int =
    if (p == Truncated) 1 else if (p == Extra) 3 else 2

  action init = {
    nondet ch = Set(Private, Full, WriterOpen).oneOf()
    nondet p = Set(Exact, Truncated, Extra, OtherFormat, OtherStage, OtherInput, ZeroDigest).oneOf()
    s' = { phase: Preparing, packet: p, channel: ch, queued: false,
           waited: false, clean: false, split: false, remaining: 0 }
  }

  // The parent waits for exit, so a blocking write to a full pipe can
  // never make progress. Failure to queue forces a failed exit.
  action write(fault: str): bool = all {
    s.phase == Preparing,
    s' = if (s.channel == Full)
         { ...s, phase: if (fault == "blockWrite") Stuck else Refused }
         else { ...s, phase: Queued, queued: true, remaining: packetSize(s.packet) },
  }

  // Even a successful exit without any result must fail closed. A
  // failed exit can leave an otherwise valid complete message behind.
  action reap = {
    nondet ok = Set(true, false).oneOf()
    all {
      s.phase == Preparing or s.phase == Queued,
      s' = { ...s, phase: Reaped, waited: true, clean: ok },
    }
  }

  action begin(fault: str): bool = all {
    s.phase == Reaped or (s.phase == Queued and fault == "early"),
    s' = { ...s, phase: if (s.clean or fault == "failed" or fault == "early") Reading else Refused },
  }

  val consumed = if (s.queued) packetSize(s.packet) - s.remaining else 0
  action read(fault: str): bool = {
    nondet n = Set(1, 2).oneOf()
    all {
      s.phase == Reading,
      if (s.remaining == 0)
        s' = { ...s, phase:
          if (s.channel == WriterOpen and fault == "waitBody") Stuck
          else if ((fault == "short" and s.queued) or (fault == "empty" and not(s.queued)))
            CheckingEnd else Refused }
      else all {
        n <= s.remaining, consumed + n <= 2,
        s' = { ...s, phase: if (consumed + n == 2) CheckingEnd
                      else if (fault == "rejectSplit") Refused else Reading,
               split: s.split or n == 1, remaining: s.remaining - n },
      },
    }
  }

  // Reading the exact count is insufficient. EOF must follow now.
  // An empty pipe with a surviving writer returns EAGAIN. Waiting for
  // that writer can stall forever even after a successful Wait.
  action check(fault: str): bool = {
    val format = match s.packet {
      | OtherFormat => fault == "format"
      | OtherStage => fault == "root"
      | OtherInput => fault == "source"
      | ZeroDigest => fault == "zero"
      | _ => true
    }
    val eof = (s.remaining == 0 or fault == "suffix") and
              (s.channel != WriterOpen or fault == "again")
    all {
      s.phase == CheckingEnd,
      s' = { ...s, phase:
        if (s.remaining == 0 and s.channel == WriterOpen and fault == "blockRead") Stuck
        else if (format and eof) Accepted else Refused },
    }
  }

  action step = any {
    write("normal"), reap, begin("normal"), read("normal"), check("normal"), s' = s,
  }

  val bounded = s.phase != Stuck
  val joined = s.phase == Accepted implies s.waited and s.clean
  val exact = s.phase == Accepted implies and {
    s.queued, s.channel == Private, s.packet == Exact, consumed == 2, s.remaining == 0,
  }
  val intact = and {
    s.clean, s.queued, s.channel == Private, s.packet == Exact,
  } implies s.phase != Refused
  val safe = and { bounded, joined, exact, intact }

  action waitForRoom = any { step, write("blockWrite") }
  action waitForBody = any { step, read("waitBody") }
  action waitForWriter = any { step, check("blockRead") }
  action beforeWait = any { step, begin("early") }
  action ignoreExit = any { step, begin("failed") }
  action missing = any { step, read("empty") }
  action rejectSplit = any { step, read("rejectSplit") }
  action shortRead = any { step, read("short") }
  action allowSuffix = any { step, check("suffix") }
  action retryIsEnd = any { step, check("again") }
  action unknownFormat = any { step, check("format") }
  action otherStage = any { step, check("root") }
  action otherInput = any { step, check("source") }
  action noDigest = any { step, check("zero") }

  val noWhole = not(s.phase == Accepted and not(s.split))
  val noSplit = not(s.phase == Accepted and s.split)
  val noLateFailure = not(s.phase == Refused and s.queued and s.waited and
                          not(s.clean) and s.packet == Exact and s.channel == Private)
}
