// ENG-2310. Refine one "exact" bit in migrationImport. Both trees are
// quiescent. Directory enumeration, stat, digest equality and the local
// project attestation are observations here. The import model separately
// requires all instances, drain, sync and a durable seal before handoff.
module migrationFidelity {
  // Four paths have identical payloads and metadata. Each pair shares one
  // inode. A fifth tenant path has the same basename as Fred's root marker.
  // A sixth is a symlink. Neither its referent nor physical inode numbers
  // are part of the cross-host comparison.
  type Tree = {
    paths: Set[int], inodes: int -> int, nlink: int -> int,
    bytes: int, meta: int, target: int, holes: Set[int],
    project: int, supported: bool,
  }
  pure val files = Set(1, 2, 3, 4)
  pure val original = {
    paths: files.union(Set(5, 6)), inodes: Map(1 -> 9, 2 -> 9, 3 -> 8, 4 -> 8),
    nlink: Map(1 -> 2, 2 -> 2, 3 -> 2, 4 -> 2),
    bytes: 7, meta: 8, target: 9, holes: Set(2),
    project: 10, supported: true,
  }
  pure val restored = {
    ...original, inodes: Map(1 -> 1, 2 -> 1, 3 -> 2, 4 -> 2), project: 20,
  }
  pure def group(t: Tree, p: int): Set[int] =
    files.filter(q => t.inodes.get(q) == t.inodes.get(p))
  pure def contained(t: Tree): bool =
    files.forall(p => group(t, p).size() == t.nlink.get(p))

  type Case = Complete | MoreSparse | Rewired | ExternalA | ExternalB
    | MissingNested | Extra | BadBytes | BadMeta | Followed | Dense
    | ForeignMarker | Unsupported | WrongInstance | OldGeneration | OldEpoch
    | ForeignSource | UnsupportedSource
  pure val cases = Set(Complete, MoreSparse, Rewired, ExternalA, ExternalB,
    MissingNested, Extra, BadBytes, BadMeta, Followed, Dense, ForeignMarker,
    Unsupported, WrongInstance, OldGeneration, OldEpoch, ForeignSource, UnsupportedSource)
  pure def outside(t: Tree): Tree = { ...t, nlink: Map(1 -> 3, 2 -> 3, 3 -> 2, 4 -> 2) }
  pure def source(c: Case): Tree = match c {
    | ExternalA => outside(original)
    | ForeignSource => { ...original, project: restored.project }
    | UnsupportedSource => { ...original, supported: false }
    | _ => original
  }
  pure def received(c: Case): Tree = match c {
    | MoreSparse => { ...restored, holes: Set(2, 3) }
    | Rewired => { ...restored, inodes: Map(1 -> 1, 2 -> 2, 3 -> 1, 4 -> 2) }
    | ExternalB => outside(restored)
    | MissingNested => { ...restored, paths: restored.paths.exclude(Set(5)) }
    | Extra => { ...restored, paths: restored.paths.union(Set(7)) }
    | BadBytes => { ...restored, bytes: 6 }
    | BadMeta => { ...restored, meta: 7 }
    | Followed => { ...restored, target: 8 }
    | Dense => { ...restored, holes: Set() }
    | ForeignMarker => { ...restored, project: original.project }
    | Unsupported => { ...restored, supported: false }
    | _ => restored
  }

  // The same tree can legitimately appear in another volume or attempt.
  // Authenticate the exact comparison context separately from its bytes.
  pure val expected = { instance: 1, generation: 2, epoch: 3 }
  pure def presented(c: Case): { instance: int, generation: int, epoch: int } = match c {
    | WrongInstance => { ...expected, instance: 2 }
    | OldGeneration => { ...expected, generation: 1 }
    | OldEpoch => { ...expected, epoch: 2 }
    | _ => expected
  }

  var scenario: Case
  var accepted: bool
  action init = {
    nondet c = cases.oneOf()
    all { scenario' = c, accepted' = false }
  }

  action compare(fault: str): bool = {
    val a = source(scenario)
    val b = received(scenario)
    val evidence = presented(scenario)
    all {
      scenario' = scenario,
      accepted' = and {
        a.project == 10 or fault == "sourceMarker", b.project == 20 or fault == "marker",
        a.supported or fault == "sourcePolicy", b.supported or fault == "allow",
        contained(a) or fault == "externalA",
        contained(b) or fault == "externalB",
        files.forall(p => group(a, p) == group(b, p)) or fault == "countOnly",
        (a.paths.subseteq(b.paths) or fault == "basename"),
        (b.paths.subseteq(a.paths) or fault == "extras"),
        a.bytes == b.bytes or fault == "payload",
        a.meta == b.meta or fault == "metadata",
        a.target == b.target or fault == "follow",
        a.holes.subseteq(b.holes) or fault == "dense",
        evidence.instance == expected.instance or fault == "position",
        evidence.generation == expected.generation or fault == "generation",
        evidence.epoch == expected.epoch or fault == "epoch",
      },
    }
  }

  action step = compare("normal")
  val exact = accepted implies Set(Complete, MoreSparse).contains(scenario)
  val safe = exact
  val noCopy = not(accepted and scenario == Complete)
  val noSparseCopy = not(accepted and scenario == MoreSparse)
  action trustSourceProject = compare("sourceMarker")
  action skipSourcePolicy = compare("sourcePolicy")
  action trustProject = compare("marker")
  action skipPolicy = compare("allow")
  action skipSourceCount = compare("externalA")
  action skipStageCount = compare("externalB")
  action countOnly = compare("countOnly")
  action skipBasename = compare("basename")
  action ignoreExtras = compare("extras")
  action skipBytes = compare("payload")
  action skipMetadata = compare("metadata")
  action followLink = compare("follow")
  action allowDense = compare("dense")
  action skipPosition = compare("position")
  action skipGeneration = compare("generation")
  action skipEpoch = compare("epoch")
}
