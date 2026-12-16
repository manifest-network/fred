// ENG-2310. One already paired, authenticated connection for one
// claimed instance. The channels are FIFO. Model data delivery all the
// way through the local pipe, including a short write of a whole frame.
// A result here is never a verified tree, a drain or a custody decision.
module migrationRelay {
  type Role = Sender | Receiver
  pure val roles = Set(Sender, Receiver)
  type Process = Running | Succeeded | Failed
  type Flow = { sent: int, written: int, ended: bool, delivered: bool }
  pure val emptyFlow = { sent: 0, written: 0, ended: false, delivered: false }
  type Notice = Absent | InFlight | Received
  type State = {
    out: Role -> Flow,
    result: Role -> Process,
    notice: Notice,
    lost: bool, reported: bool, foreign: bool, extra: bool,
    failedAfterEnd: bool,
  }
  var s: State
  action init = s' = {
    out: Map(Sender -> emptyFlow, Receiver -> emptyFlow),
    result: Map(Sender -> Running, Receiver -> Running),
    notice: Absent,
    lost: false, reported: false, foreign: false, extra: false, failedAfterEnd: false,
  }
  val active = not(s.lost) and not(s.reported)

  // Charge the whole next record before exposing bytes. Two units
  // fit in either direction. They can be split into separate frames.
  action send(fault: str): bool = {
    nondet from = roles.oneOf()
    nondet amount = Set(1, 2).oneOf()
    val f = s.out.get(from)
    all {
      active, not(f.ended) or fault == "late",
      f.sent + amount <= 2 or (fault == "reset" and f.sent == 1),
      s' = { ...s, out: s.out.set(from, { ...f, sent: f.sent + amount }),
             extra: s.extra or f.ended },
    }
  }
  action write = {
    nondet from = roles.oneOf()
    val f = s.out.get(from)
    all {
      active, not(f.delivered), f.written < f.sent,
      s' = { ...s, out: s.out.set(from, { ...f, written: f.written + 1 }) },
    }
  }

  // Output EOF can arrive before Wait returns. An error exit after
  // clean output is possible, as is exit with data buffered in a pipe.
  action endOutput = {
    nondet from = roles.oneOf()
    val f = s.out.get(from)
    all {
      active, f.sent > 0, not(f.ended),
      s' = { ...s, out: s.out.set(from, { ...f, ended: true }) },
    }
  }
  action closeInput(fault: str): bool = {
    nondet from = roles.oneOf()
    val f = s.out.get(from)
    all {
      not(f.delivered),
      any {
        all { active, f.ended, f.written == f.sent or fault == "short" },
        all { fault == "cut", s.lost, not(f.ended), f.written == f.sent, f.sent > 0 },
      },
      s' = { ...s, out: s.out.set(from, { ...f, delivered: true }) },
    }
  }
  action waitProcess = {
    nondet role = roles.oneOf()
    nondet result = Set(Succeeded, Failed).oneOf()
    all {
      active, s.result.get(role) == Running,
      s' = { ...s, result: s.result.set(role, result),
             failedAfterEnd: s.failedAfterEnd or (role == Sender and result == Failed
               and s.out.get(Sender).delivered) },
    }
  }

  // Only the sender can provide a terminal success notice. It has
  // consumed the entire reverse direction before it speaks. Forward
  // payload and its end may still be queued ahead of that notice.
  action announce(fault: str): bool = all {
    active, s.notice == Absent, s.out.get(Sender).ended or fault == "early",
    s.out.get(Receiver).delivered or fault == "oneWay",
    s.result.get(Sender) == Succeeded or (fault == "eof" and s.result.get(Sender) == Failed),
    s' = { ...s, notice: InFlight },
  }
  action receive(fault: str): bool = all {
    active, s.out.get(Sender).delivered or fault == "early",
    if (fault != "foreign") s.notice == InFlight else s.notice == Absent,
    s' = { ...s, notice: Received, foreign: fault == "foreign" },
  }
  // An observed error, timeout, cancellation or restart permanently
  // ends this attempt. Unobserved loss on A cannot withdraw a notice
  // that B already has. The reporting gate uses B's local observations.
  action lose = all { active, s' = { ...s, lost: true } }
  action report(fault: str): bool = all {
    not(s.reported), not(s.lost) or fault == "stale" or fault == "truncated",
    s.out.get(Receiver).ended, s.out.get(Sender).delivered,
    s.result.get(Receiver) == Succeeded or (fault == "unchecked" and s.result.get(Receiver) == Failed),
    s.notice == Received or (fault == "truncated" and s.lost and s.notice == Absent),
    s' = { ...s, reported: true },
  }
  action step = any {
    send("normal"), write, endOutput, closeInput("normal"), waitProcess,
    announce("normal"), receive("normal"), report("normal"), lose,
    s' = s,
  }

  val bounded = roles.forall(r => s.out.get(r).sent <= 2)
  val flushed = roles.forall(r => {
    val f = s.out.get(r)
    f.delivered implies (f.ended and f.written == f.sent and f.written > 0)
  })
  val final = not(s.extra)
  val authentic = not(s.foreign)
  val ordered = and {
    (s.notice != Absent and not(s.foreign)) implies and {
      s.out.get(Sender).ended, s.out.get(Receiver).delivered, s.result.get(Sender) == Succeeded,
    },
    (s.notice == Received and not(s.foreign)) implies s.out.get(Sender).delivered,
  }
  val complete = s.reported implies and {
    not(s.lost), s.notice == Received,
    roles.forall(r => s.out.get(r).delivered and s.result.get(r) == Succeeded),
  }
  val safe = and { bounded, flushed, final, authentic, ordered, complete }

  action resetBudget = any { step, send("reset") }
  action dataAfterEnd = any { step, send("late") }
  action shortWrite = any { step, closeInput("short") }
  action disconnectAsEnd = any { step, closeInput("cut") }
  action earlyNotice = any { step, announce("early") }
  action earlyReceipt = any { step, receive("early") }
  action oneWay = any { step, announce("oneWay") }
  action eofOnly = any { step, announce("eof") }
  action otherChannel = any { step, receive("foreign") }
  action skipLocalExit = any { step, report("unchecked") }
  action trustDisconnect = any { step, report("truncated") }
  action lateReport = any { step, report("stale") }

  val noSuccess = not(s.reported and roles.forall(r => s.out.get(r).written == 2))
  val noLostNotice = not(s.lost and s.notice == InFlight and s.out.get(Sender).delivered
    and s.result.get(Receiver) == Succeeded)
  val noLateFailure = not(s.failedAfterEnd and s.result.get(Sender) == Failed
    and s.out.get(Receiver).delivered and s.result.get(Receiver) == Succeeded)
  val noEarlyWait = not(s.result.get(Sender) == Succeeded and s.out.get(Sender).sent > 0
    and s.out.get(Sender).written == 0 and not(s.out.get(Sender).ended))
}
