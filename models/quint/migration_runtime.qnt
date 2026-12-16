// ENG-2310. One trusted loader and one locally qualified release.
// The source directory can change during provisioning. A trusted
// qualification binds role, kernel and a digest of the entire image.
// Model the digest as collision free and the copy as bounded.
module migrationRuntime {
  type Platform = Match | OtherRole | OtherKernel
  type Asset = Rsync | Bridge | Library
  pure val required = Set(Rsync, Bridge, Library)
  type Supply = Approved | Changed | Missing | Extra
  type Phase = Selecting | Building | Checked | Frozen | Running | Mismatch | Refused
  type State = {
    phase: Phase, platform: Platform, source: Supply,
    copied: Set[Asset], wrong: Set[Asset], extra: bool,
    readOnly: bool, rotated: bool,
  }
  var s: State

  action init = {
    nondet platform = Set(Match, OtherRole, OtherKernel).oneOf()
    s' = {
      phase: Selecting, platform: platform, source: Approved,
      copied: Set(), wrong: Set(), extra: false, readOnly: false, rotated: false,
    }
  }

  action qualify(fault: str): bool = all {
    s.phase == Selecting,
    s.platform == Match or (fault == "role" and s.platform == OtherRole)
      or (fault == "kernel" and s.platform == OtherKernel),
    s' = { ...s, phase: Building },
  }
  // Starting with an approved directory makes an initial check pass.
  // Subsequent replacements can affect even a single pending file.
  action replace = {
    nondet other = Set(Approved, Changed, Missing, Extra).oneOf()
    all {
      s.phase == Building or s.phase == Checked or s.phase == Frozen,
      s' = { ...s, source: other,
             rotated: s.rotated or (s.phase == Frozen and other == Changed) },
    }
  }
  action copy = {
    nondet f = required.exclude(s.copied).oneOf()
    all {
      s.phase == Building, s.source != Missing,
      s' = { ...s, copied: s.copied.union(Set(f)),
             wrong: if (s.source == Changed) s.wrong.union(Set(f)) else s.wrong },
    }
  }
  // Only closed, enumerated names enter the fresh private tree.
  // Compare the bytes actually copied, including every library.
  action check(fault: str): bool = {
    val complete = s.copied == required or
      (fault == "missing" and s.copied == required.exclude(Set(Bridge)))
    val matches = s.wrong == Set() or fault == "before" or
      (fault == "libs" and s.wrong == Set(Library))
    all {
      s.phase == Building, complete,
      s' = { ...s, phase: if (matches) Checked else Mismatch,
             extra: fault == "all" and s.source == Extra },
    }
  }
  // Building and verification are private. No mount or writable
  // descriptor may escape during these phases. No untrusted code runs.
  action seal(lock: bool): bool = all {
    s.phase == Checked, s' = { ...s, phase: Frozen, readOnly: lock },
  }
  action execute(reopen: bool): bool = all {
    s.phase == Frozen,
    s' = { ...s, phase: Running,
           wrong: if (reopen and s.source == Changed) required else s.wrong },
  }
  action refuse = all {
    (s.phase == Selecting and s.platform != Match) or (s.phase == Building and s.source == Missing),
    s' = { ...s, phase: Refused },
  }
  action step = any {
    qualify("normal"), replace, copy, check("normal"), seal(true),
    execute(false), refuse,
    all { Set(Mismatch, Running, Refused).contains(s.phase), s' = s },
  }

  val qualified = s.phase == Running implies s.platform == Match
  val closedImage = s.phase == Running implies s.readOnly and not(s.extra)
  val exactBytes = s.phase == Running implies s.copied == required and s.wrong == Set()
  val safe = and { qualified, closedImage, exactBytes }

  action wrongRole = any { step, qualify("role") }
  action wrongKernel = any { step, qualify("kernel") }
  action reuseEarlierHash = any { step, check("before") }
  action ignoreLibraries = any { step, check("libs") }
  action skipHelper = any { step, check("missing") }
  action copyEverything = any { step, check("all") }
  action leaveWritable = any { step, seal(false) }
  action useOriginal = any { step, execute(true) }
  action lateWrite = any {
    step, all { s.phase == Checked, s' = { ...s, wrong: Set(Bridge) } },
  }

  val noLaunch = s.phase != Running
  val noSwap = not(s.phase == Running and s.rotated and s.source == Changed)
  val noMixedRefusal = not(s.phase == Mismatch and s.copied == required
                            and s.wrong == Set(Library) and s.source == Approved)
}
