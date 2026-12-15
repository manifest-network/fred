// ENG-2308 / ENG-2313. Every required instance of one immutable manifest.
// Units are integral. A negative observation represents unknown usage.
// Zero durable quota means scratch, whose effective limit can still be
// positive. The caller has already bound the complete set to one fence.
module migrationFit {
  type Volume = {
    instance: int, durable: bool, scratch: bool,
    stopped: int, received: int, inodes: int, bytesLimit: int, inodeLimit: int,
  }
  const volumes: Set[Volume]

  var checked: Set[Volume]
  var sealed: bool

  pure def fits(v: Volume): bool = and {
    not(v.durable and v.scratch),
    v.bytesLimit > 0, v.inodeLimit > 0,
    v.stopped >= 0, v.stopped <= v.bytesLimit,
    v.received >= 0, v.received <= v.bytesLimit,
    v.inodes >= 0, v.inodes <= v.inodeLimit,
  }

  action init = all { checked' = Set(), sealed' = false }

  action verifyOne = {
    nondet v = volumes.oneOf()
    all {
      not(sealed), fits(v),
      checked' = checked.union(Set(v)), sealed' = sealed,
    }
  }

  action seal = all {
    not(sealed), volumes != Set(), checked == volumes,
    checked' = checked, sealed' = true,
  }

  // Re-inspect on interruption. A durable seal survives.
  action restart = all {
    checked' = if (sealed) checked else Set(), sealed' = sealed,
  }

  action step = any { verifyOne, seal, restart }

  val allFit = sealed implies and {
    volumes != Set(),
    volumes.forall(v => fits(v)),
  }
  val neverSealed = not(sealed)
}

// Small TLC fixtures. Use the same relative sizes as a 120 to 30 downgrade
// with 12 used. The old quota is irrelevant once the stopped set is known.
module fitFixtures {
  pure val under = {
    instance: 1, durable: true, scratch: false,
    stopped: 12, received: 12, inodes: 2, bytesLimit: 30, inodeLimit: 4,
  }
  pure val boundary = {
    ...under, instance: 2, stopped: 30, received: 30, inodes: 4,
  }
}

module exactFit {
  import fitFixtures.*
  import migrationFit(volumes = Set(under, boundary)).*
}

module overByOne {
  import fitFixtures.*
  import migrationFit(volumes = Set(under, { ...boundary, stopped: 31 })).*

  // The first instance has plenty of spare capacity. Sealing based on
  // aggregate capacity, or only this instance, loses the second refusal.
  action firstOnly = any {
    step,
    all { checked.contains(under), checked' = checked, sealed' = true },
  }
}

module destinationExpansion {
  import fitFixtures.*
  import migrationFit(volumes = Set(under, { ...boundary, received: 31 })).*
}

module tooManyInodes {
  import fitFixtures.*
  import migrationFit(volumes = Set(under, { ...boundary, inodes: 5 })).*
}

module unreadable {
  import fitFixtures.*
  import migrationFit(volumes = Set(under, { ...boundary, stopped: -1 })).*
}

module durableToScratch {
  import fitFixtures.*
  import migrationFit(volumes = Set(under, { ...boundary, scratch: true })).*
}
