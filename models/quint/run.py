#!/usr/bin/env python3
"""Reproduce sampled invariants and expected counterexamples with pinned Quint."""

import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent
VERSION = "0.33.0"


def load_cases(path):
    """Temporal assertions can only be checked on behaviors, never sampled as invariants."""
    cases = json.loads(path.read_text())
    for case in cases:
        if "temporal" not in case:
            continue
        prop = case["temporal"]
        if (not isinstance(prop, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", prop)
                or case.get("exhaustive") is not True or case.get("sample") is not False):
            raise ValueError("temporal cases need one named property, exhaustive=true and sample=false")
    return cases


SCHEDULES = (
    ("migration_durable_receipt.qnt", "migrationDurableReceiptTests", "migration_durable_receipt_test.qnt"),
    ("migration_prefix.qnt", "migrationPrefixTests", "migration_prefix_test.qnt"),
    ("migration_dispatch.qnt", "migrationDispatchTests", "migration_dispatch_test.qnt"),
    ("migration_dispatch.qnt", "migrationDispatchDeadlineTests", "migration_dispatch_test.qnt"),
    ("migration_sync_window.qnt", "migrationSyncWindowTests", "migration_sync_window_test.qnt"),
    ("migration_sync_guard.qnt", "migrationSyncGuardTests", "migration_sync_guard_test.qnt"),
    ("migration_export_inspection.qnt", "migrationExportInspectionTests", "migration_export_inspection_test.qnt"),
    ("migration_opening.qnt", "migrationOpeningTests", "migration_opening_test.qnt"),
    ("migration_storage_return.qnt", "migrationStorageReturnTests", "migration_storage_return_test.qnt"),
    ("migration_adapters.qnt", "migrationAdaptersTests", "migration_adapters_test.qnt"),
    ("migration_retirement_inventory.qnt", "migrationRetirementInventoryTests", "migration_retirement_inventory_test.qnt"),
    ("migration_retained_placement.qnt", "migrationRetainedPlacementTests", "migration_retained_placement_test.qnt"),
    ("migration_adapter_commit.qnt", "migrationAdapterCommitTests", "migration_adapter_commit_test.qnt"),
    ("migration_verification.qnt", "migrationVerificationTests", "migration_verification_test.qnt"),
    ("migration_restore_admission.qnt", "migrationRestoreAdmissionTests", "migration_restore_admission_test.qnt"),
    ("migration_command_claim.qnt", "migrationCommandClaimTests", "migration_command_claim_test.qnt"),
    ("migration_export_drain.qnt", "migrationExportDrainTests", "migration_export_drain_test.qnt"),
    ("migration_export_close.qnt", "migrationExportCloseTests", "migration_export_close_test.qnt"),
    ("migration_recovery_reader.qnt", "migrationRecoveryReaderTests", "migration_recovery_reader_test.qnt"),
    ("migration_reader_return.qnt", "migrationReaderReturnTests", "migration_reader_return_test.qnt"),
    ("migration_reader_checks.qnt", "migrationReaderChecksTests", "migration_reader_checks_test.qnt"),
    ("migration_recorded_set.qnt", "migrationRecordedSetTests", "migration_recorded_set_test.qnt"),
    ("migration_private_seal.qnt", "migrationPrivateSealTests", "migration_private_seal_test.qnt"),
    ("migration_private_reservation.qnt", "migrationPrivateReservationTests", "migration_private_reservation_test.qnt"),
    ("migration_handoff_snapshot.qnt", "migrationHandoffSnapshotTests", "migration_handoff_snapshot_test.qnt"),
    ("migration_creation_read.qnt", "migrationCreationReadTests", "migration_creation_read_test.qnt"),
    ("migration_pending_read.qnt", "migrationPendingReadTests", "migration_pending_read_test.qnt"),
    ("migration_lease_pair.qnt", "migrationLeasePairTests", "migration_lease_pair_test.qnt"),
    ("migration_receipt_commit.qnt", "migrationReceiptCommitTests", "migration_receipt_commit_test.qnt"),
    ("migration_receipt_recovery.qnt", "migrationReceiptRecoveryTests", "migration_receipt_recovery_test.qnt"),
)


def run_schedules(quint, cases):
    """Run deterministic schedules for selected models with the same verified CLI."""
    selected = {case["model"] for case in cases}
    for model, main_module, test_file in SCHEDULES:
        if model in selected:
            subprocess.run(
                [quint, "test", "--backend=typescript", f"--main={main_module}",
                 str(ROOT / test_file)], check=True, timeout=600,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quint", type=Path, default=ROOT / "node_modules/.bin/quint")
    parser.add_argument("--samples", type=int, default=2000)
    parser.add_argument("--steps", type=int, default=30)
    parser.add_argument("--seed", type=int, default=1517)
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--model", help="Select cases by model filename stem")
    parser.add_argument("--out", type=Path, default=ROOT / "results")
    args = parser.parse_args()
    if min(args.samples, args.steps, args.jobs) <= 0:
        parser.error("samples, steps, and jobs must be positive")
    quint = str(args.quint.resolve())
    version = subprocess.run([quint, "--version"], capture_output=True, text=True, check=True).stdout.strip()
    if version != VERSION:
        parser.error(f"expected Quint {VERSION}, got {version}")
    try:
        cases = load_cases(ROOT / "cases.json")
    except ValueError as err:
        parser.error(str(err))
    # A case sampling cannot decide at this budget is left to verify.py.
    cases = [case for case in cases if case.get("sample", True)]
    if args.model:
        cases = [case for case in cases if Path(case["model"]).stem == args.model]
    if not cases:
        parser.error("no cases match --model")
    run_schedules(quint, cases)
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)

    # A parser/type error must never masquerade as an expected counterexample.
    for model in sorted({case["model"] for case in cases}):
        subprocess.run([quint, "typecheck", str(ROOT / model)], check=True)

    def run(item):
        index, case = item
        path = (ROOT / case["model"]).resolve()
        name = f"{index:02d}-{path.stem}-{case['variant']}"
        command = [
            quint, "run", str(path), "--backend=typescript",
            f"--main={case['variant']}", f"--invariant={case['invariant']}",
            f"--step={case['step']}", f"--max-samples={args.samples}",
            f"--max-steps={args.steps}", f"--seed={args.seed}",
            f"--out-itf={out / (name + '.itf.json')}",
        ]
        start = time.monotonic()
        try:
            process = subprocess.run(command, capture_output=True, text=True, timeout=600)
            output = process.stdout + process.stderr
            code = process.returncode
        except subprocess.TimeoutExpired:
            output, code = "Runner timed out after 600 seconds", -1
        (out / (name + ".log")).write_text(output)
        matched = (
            code == 1 and "[violation]" in output and "Invariant violated" in output
            if case["expect_violation"] else code == 0
        )
        result = dict(
            **case, sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            command=command, exit_code=code, matched_expectation=matched,
            seconds=round(time.monotonic() - start, 2),
        )
        print(f"{'PASS' if matched else 'FAIL'} {name}: {case['invariant']}", flush=True)
        return result

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        results = list(pool.map(run, enumerate(cases)))
    report = dict(quint=VERSION, backend="typescript", seed=args.seed,
                  samples=args.samples, steps=args.steps, results=results)
    (out / "results.json").write_text(json.dumps(report, indent=2) + "\n")
    return 0 if all(result["matched_expectation"] for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
