#!/usr/bin/env python3
"""Check the cases marked exhaustive in every reachable state, with pinned Quint and TLC."""

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from run import ROOT, VERSION, load_cases, run_schedules

MODULE = re.compile(r"^module (\w+) \{")
DISTINCT = re.compile(r"(\d+) distinct states found")


def single_variant(source, keep, variants):
    """Return source without the modules of the other variants.

    Quint compiles a whole file for the checker, and a file with many
    instances of one module can exceed the compiler's input limit.
    """
    kept, dropping = [], False
    for line in source.splitlines(keepends=True):
        match = MODULE.match(line)
        if match and match.group(1) in variants and match.group(1) != keep:
            dropping = True
        if not dropping:
            kept.append(line)
        elif line.rstrip() == "}":
            dropping = False
    return "".join(kept)


def run_checker(command, cwd, timeout):
    """Run one checker command. Return its output and exit code, -1 on a timeout.

    Quint starts Java processes of its own. The command gets a session of its
    own, so that a timeout or an interrupt stops all of them, and its temporary
    files a directory of its own, so that a stopped checker's files are removed.
    That directory is in the system's temporary location, not under cwd: the
    Apalache launcher passes its path to Java unquoted, and cwd may hold spaces.
    """
    scratch = tempfile.mkdtemp(prefix="fred-quint-")
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd=cwd,
        env={**os.environ, "TMPDIR": scratch}, start_new_session=True,
    )
    try:
        output, code = process.communicate(timeout=timeout)[0], process.returncode
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        output = process.communicate()[0] + f"\nChecker timed out after {timeout} seconds\n"
        code = -1
    finally:
        # Also after an interrupt, and for a process that outlives Quint.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        shutil.rmtree(scratch, ignore_errors=True)
    return output, code


def matches(case, output, code, states):
    """Require evidence from the requested TLC check, including a loop on a liveness failure."""
    temporal = "temporal" in case
    if case["expect_violation"]:
        if code != 1 or "[violation]" not in output:
            return False
        if not temporal:
            return ("Error: Invariant q_inv is violated." in output
                    or "Error: Invariant q_inv is violated by the initial state:" in output)
        # A broken safety invariant, deadlock or translation error is never
        # evidence for a temporal counterexample. TLC prints the loop edge
        # explicitly, including a one-state loop for an infinite stutter.
        return (
            "Error: Temporal property q_temporalProps was violated." in output
            and "Error: The following behavior constitutes a counter-example:" in output
            and re.search(r"^(?:State \d+: Stuttering|Back to state \d+:)", output, re.MULTILINE) is not None
        )
    if code != 0 or "Model checking completed. No error has been found." not in output:
        return False
    if temporal and "Checking temporal properties for the complete state space" not in output:
        return False
    return states is not None and case.get("distinct_states") in (None, states)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quint", type=Path, default=ROOT / "node_modules/.bin/quint")
    parser.add_argument("--model", help="Select cases by model filename stem")
    parser.add_argument("--temporal-only", action="store_true", help="Only check temporal properties")
    parser.add_argument("--timeout", type=int, default=600, help="Seconds allowed per case")
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "exhaustive")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    quint = str(args.quint.resolve())
    version = subprocess.run([quint, "--version"], capture_output=True, text=True, check=True).stdout.strip()
    if version != VERSION:
        parser.error(f"expected Quint {VERSION}, got {version}")
    if shutil.which("java") is None:
        parser.error("no java on PATH: the exhaustive check runs TLC, which needs a Java runtime")
    try:
        every_case = load_cases(ROOT / "cases.json")
    except ValueError as err:
        parser.error(str(err))
    cases = [case for case in every_case if case.get("exhaustive")]
    if args.temporal_only:
        cases = [case for case in cases if "temporal" in case]
    if args.model:
        cases = [case for case in cases if Path(case["model"]).stem == args.model]
    if not cases:
        parser.error("no exhaustive cases match the requested filters")
    if not args.temporal_only:
        run_schedules(quint, cases)
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)

    # A parser/type error must never masquerade as an expected counterexample.
    for model in sorted({case["model"] for case in cases}):
        subprocess.run([quint, "typecheck", str(ROOT / model)], check=True)

    results = []
    for index, case in enumerate(cases):
        path = (ROOT / case["model"]).resolve()
        name = f"{index:02d}-{path.stem}-{case['variant']}"
        if "temporal" in case:
            name += f"-{case['temporal']}"
        source = path.read_text()
        checked = path
        # A model that imports another file is checked whole, where it is.
        if ' from "' not in source:
            variants = {other["variant"] for other in every_case if other["model"] == case["model"]}
            checked = out / f"{name}.qnt"
            checked.write_text(single_variant(source, case["variant"], variants))
        command = [
            quint, "verify", str(checked), "--backend=tlc",
            f"--main={case['variant']}", f"--invariant={case['invariant']}",
            f"--step={case['step']}",
        ]
        if "temporal" in case:
            command.append(f"--temporal={case['temporal']}")
        start = time.monotonic()
        # The checker leaves its working files in the current directory.
        output, code = run_checker(command, out, args.timeout)
        (out / (name + ".log")).write_text(output)
        counts = DISTINCT.findall(output)
        states = int(counts[-1]) if counts else None
        matched = matches(case, output, code, states)
        recorded = case.get("distinct_states")
        detail = "" if case["expect_violation"] else f" ({states} distinct states" + (
            ")" if recorded in (None, states) else f", recorded {recorded})")
        results.append(dict(
            **case, sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            command=command, exit_code=code, observed_distinct_states=states,
            matched_expectation=matched, seconds=round(time.monotonic() - start, 2),
        ))
        prop = case.get("temporal", case["invariant"])
        print(f"{'PASS' if matched else 'FAIL'} {name}: {prop}{detail}", flush=True)

    report = dict(quint=VERSION, backend="tlc", results=results)
    (out / "results.json").write_text(json.dumps(report, indent=2) + "\n")
    return 0 if all(result["matched_expectation"] for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
