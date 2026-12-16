// ENG-2310. One trusted loader and one locally qualified release.
// Expected identity binds platform, role, names, sizes and bytes.
// All destination paths and metadata are fixed by the loader. Model
// digest equality as collision free and file/count limits as a bound.
module migrationRuntime {
  type Platform = Match | OtherRole | OtherKernel
  type Asset = Rsync | Bridge | Linker | Library
  pure val required = Set(Rsync, Bridge, Linker, Library)
  // Invalid includes unsafe ownership or mode, a symlink or alias.
  type Supply = Approved | Changed | Missing | Extra | Invalid | Oversized
  type Phase = Selecting | Building | Checked | Frozen | Running | Mismatch | Refused
  type State = {
    phase: Phase, platform: Platform, source: Supply,
    copied: Set[Asset], wrong: Set[Asset], extra: bool,
    regular: bool, fixedLayout: bool, bounded: bool,
    isolated: bool, openWriter: bool, readOnly: bool, restricted: bool,
    rotated: bool, fallback: bool, frozenWrite: bool, refusedAt: Phase,
  }
  var s: State

  action init = {
    nondet platform = Set(Match, OtherRole, OtherKernel).oneOf()
    s' = {
      phase: Selecting, platform: platform, source: Approved,
      copied: Set(), wrong: Set(), extra: false,
      regular: true, fixedLayout: true, bounded: true,
      isolated: true, openWriter: false, readOnly: false, restricted: false,
      rotated: false, fallback: false, frozenWrite: false, refusedAt: Selecting,
    }
  }

  action qualify(fault: str): bool = all {
    s.phase == Selecting,
    s.platform == Match or (fault == "role" and s.platform == OtherRole)
      or (fault == "kernel" and s.platform == OtherKernel),
    s' = { ...s, phase: Building, isolated: fault != "expose" },
  }
  // Provisioning can change even one pending file. A rotation after
  // freezing must not affect the executed image.
  action replace = {
    nondet other = Set(Approved, Changed, Missing, Extra, Invalid, Oversized).oneOf()
    all {
      s.phase == Building or s.phase == Checked or s.phase == Frozen,
      s' = { ...s, source: other,
             rotated: s.rotated or (s.phase == Frozen and other == Changed) },
    }
  }
  action copy(fault: str): bool = {
    nondet f = required.exclude(s.copied).oneOf()
    all {
      s.phase == Building, not(s.openWriter), s.source != Missing,
      s.source != Invalid or fault == "links",
      s.source != Oversized or fault == "size",
      s' = { ...s, copied: s.copied.union(Set(f)), openWriter: true,
             regular: s.regular and s.source != Invalid,
             bounded: s.bounded and s.source != Oversized,
             fixedLayout: s.fixedLayout and fault != "path",
             wrong: if (s.source == Changed) s.wrong.union(Set(f)) else s.wrong },
    }
  }
  action closeWriter = all {
    Set(Building, Checked).contains(s.phase), s.openWriter, s' = { ...s, openWriter: false },
  }
  action check(fault: str): bool = {
    val complete = s.copied == required or
      (fault == "missing" and s.copied == required.exclude(Set(Bridge)))
    val matches = s.wrong == Set() or fault == "before" or
      (fault == "libs" and s.wrong == Set(Library)) or
      (fault == "linker" and s.wrong == Set(Linker))
    all {
      s.phase == Building, complete, not(s.openWriter) or fault == "leak" or fault == "lateClose",
      s' = { ...s, phase: if (matches) Checked else Mismatch,
             extra: fault == "all" and s.source == Extra },
    }
  }
  // A per-mount restriction cannot by itself attest that nobody
  // holds another write capability. Check both facts independently.
  action seal(fault: str): bool = all {
    s.phase == Checked, s.isolated or fault == "expose",
    not(s.openWriter) or fault == "leak",
    s' = { ...s, phase: Frozen, readOnly: fault != "writable",
           restricted: fault != "mount" },
  }
  action write = all {
    s.phase == Checked or s.phase == Frozen,
    s.openWriter or not(s.isolated) or (s.phase == Frozen and not(s.readOnly)),
    s' = { ...s, wrong: s.wrong.union(Set(Bridge)),
           frozenWrite: s.frozenWrite or (s.phase == Frozen and s.readOnly) },
  }
  action execute(fault: str): bool = all {
    s.phase == Frozen,
    s' = { ...s, phase: Running,
           wrong: if (fault == "reopen" and s.source == Changed) required else s.wrong },
  }
  // I/O, bound, mount readback and exec errors all end the attempt.
  action refuse = all {
    Set(Selecting, Building, Checked, Frozen).contains(s.phase),
    s' = { ...s, phase: Refused, refusedAt: s.phase, openWriter: false },
  }
  action progress(fault: str): bool = any {
    qualify(fault), all { s.phase == Selecting, s.platform != Match, refuse }, replace, copy(fault), closeWriter, check(fault),
    seal(fault), write, execute(fault),
    all { Set(Mismatch, Running, Refused).contains(s.phase), s' = s },
  }
  action step = any { progress("normal"), refuse }

  val qualified = s.phase == Running implies s.platform == Match
  val closedImage = s.phase == Running implies and {
    s.readOnly, s.restricted, s.isolated, not(s.openWriter), not(s.extra),
  }
  val safeEntries = s.phase == Running implies s.regular and s.fixedLayout and s.bounded
  val exactBytes = s.phase == Running implies s.copied == required and s.wrong == Set()
  val noHost = not(s.fallback)
  val noFrozenWrite = s.phase == Running implies not(s.frozenWrite)
  val safe = and { qualified, closedImage, safeEntries, exactBytes, noHost, noFrozenWrite }

  // The single-fault checks focus on the path to execution.
  action wrongRole = progress("role")
  action wrongKernel = progress("kernel")
  action reuseEarlierHash = progress("before")
  action ignoreLibraries = progress("libs")
  action ignoreLinker = progress("linker")
  action skipHelper = progress("missing")
  action copyEverything = progress("all")
  action leaveWritable = progress("writable")
  action useOriginal = progress("reopen")
  action lateWrite = progress("leak")
  action closeAfterCheck = progress("lateClose")
  action shareDraft = progress("expose")
  action acceptAlias = progress("links")
  action copyMetadata = progress("path")
  action unboundedCopy = progress("size")
  action weakMount = progress("mount")
  action fallback = all {
    Set(Refused, Mismatch).contains(s.phase),
    s' = { ...s, phase: Running, fallback: true },
  }
  action hostFallback = any { step, all { s.phase == Refused, fallback } }
  action mismatchFallback = any { progress("normal"), all { s.phase == Mismatch, fallback } }
  val noMismatchFallback = not(s.fallback and s.wrong != Set())

  // Witnesses use subsets of the nominal transitions. Avoid
  // terminating most simulated traces on the first possible I/O
  // error while preserving that choice in the exhaustive safety run.
  action uninterrupted = progress("normal")
  action failSeal = any { uninterrupted, all { s.phase == Checked, refuse } }
  action failExec = any { uninterrupted, all { s.phase == Frozen, refuse } }

  val noLaunch = s.phase != Running
  val noSwap = not(s.phase == Running and s.rotated and s.source == Changed)
  val noMixedRefusal = not(s.phase == Mismatch and s.copied == required
                            and s.wrong == Set(Library) and s.source == Approved)
  val noRefusal = s.phase != Refused
  val noBuildFailure = not(s.phase == Refused and s.refusedAt == Building)
  val noSealFailure = not(s.phase == Refused and s.refusedAt == Checked)
  val noExecFailure = not(s.phase == Refused and s.refusedAt == Frozen)
}
