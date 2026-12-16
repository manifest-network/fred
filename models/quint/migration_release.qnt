// ENG-2310. Reopening the same worker group with a new local release
// does not change an existing assignment. Each revision stands for the
// loader, both role digests, service identity and directory together.
// migrationRuntime checks bytes on disk. This model asks which trusted
// revision supplies the comparison, even if both pass qualification.
module migrationRelease {
  type Revision = Bare | First | Second
  type Role = Sender | Receiver
  type Phase = Idle | Claimed | Pinned | Running | Compared
  type State = {
    available: Revision, frozen: Revision, role: Role, phase: Phase,
    loader: Revision, runtime: Revision, side: Role, reader: Revision,
  }
  var s: State
  action init = s' = {
    available: Bare, frozen: Bare, role: Sender, phase: Idle,
    loader: Bare, runtime: Bare, side: Sender, reader: Bare,
  }

  // An assigned domain used for cleanup may lack a release. Publishing
  // a new configuration never edits a lock that has already been taken.
  action provision = all {
    s.available != Second, s.phase != Compared,
    s' = { ...s, available: if (s.available == Bare) First else Second },
  }
  action claim = {
    nondet side = Set(Sender, Receiver).oneOf()
    all {
      s.phase == Idle,
      s' = { ...s, role: side, frozen: s.available, phase: Claimed },
    }
  }
  action pin(rev: Revision): bool = all {
    s.phase == Claimed, rev != Bare,
    s' = { ...s, loader: rev, phase: Pinned },
  }
  action launch(rev: Revision, side: Role): bool = all {
    s.phase == Pinned, rev != Bare,
    s' = { ...s, runtime: rev, side: side, phase: Running },
  }
  action compare(rev: Revision): bool = all {
    s.phase == Running, s.role == Receiver, rev != Bare,
    s' = { ...s, reader: rev, phase: Compared },
  }
  action step = any {
    provision, claim, pin(s.frozen), launch(s.frozen, s.role),
    compare(s.frozen), s' = s,
  }

  val configured = s.frozen == Bare implies s.loader == Bare
  val sameLoader = s.loader != Bare implies s.loader == s.frozen
  val sameRuntime = s.runtime != Bare implies s.runtime == s.frozen
  val sameRole = s.runtime != Bare implies s.side == s.role
  val sameReader = s.reader != Bare implies s.reader == s.frozen
  val safe = and { configured, sameLoader, sameRuntime, sameRole, sameReader }

  action lateSetup = any { step, all { s.frozen == Bare, pin(s.available) } }
  action latestLoader = any { step, all { s.frozen != Bare, pin(s.available) } }
  action latestRuntime = any { step, launch(s.available, s.role) }
  action defaultSender = any { step, launch(s.frozen, Sender) }
  action latestReader = any { step, compare(s.available) }

  // This is a reachability witness for a retained, unchanged release
  // directory. Replaced bytes still have to pass their original digests.
  val noOldReader = not(s.phase == Compared and s.reader == First and s.available == Second)
  val noNewSender = not(s.phase == Running and s.role == Sender and s.runtime == Second)
}
