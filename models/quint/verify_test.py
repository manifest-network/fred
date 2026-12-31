"""Regression checks for the exhaustive runner; no Quint or Java needed."""

import io
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

import run
import verify


def running(pid):
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
        # A zombie and a dead task have both stopped executing (proc_pid_stat(5)).
        return state not in {"Z", "X", "x"}
    # The read itself fails with ESRCH when the process is reaped during it.
    except (FileNotFoundError, ProcessLookupError):
        return False


class CaseResultsTests(unittest.TestCase):
    progress = {"temporal": "finishCommit", "expect_violation": False, "distinct_states": 3072}
    blocked = {"temporal": "missingCustody", "expect_violation": True}
    broken = {"expect_violation": True}
    checked = "Checking temporal properties for the complete state space with 3072 total distinct states\n"
    completed = "Model checking completed. No error has been found.\n"
    violation = "[violation] Found an issue\n"
    invariant = "Error: Invariant q_inv is violated.\n" + violation
    temporal = (
        "Error: Temporal property q_temporalProps was violated.\n"
        "Error: The following behavior constitutes a counter-example:\n"
        "State 1: <Initial predicate>\n"
    )

    def test_completion_needs_the_temporal_pass_and_state_count(self):
        output = self.checked + self.completed
        self.assertTrue(verify.matches(self.progress, output, 0, 3072))
        self.assertFalse(verify.matches(self.progress, self.completed, 0, 3072))
        self.assertFalse(verify.matches(self.progress, self.checked, 0, 3072))
        self.assertFalse(verify.matches(self.progress, output, -1, 3072))
        self.assertFalse(verify.matches(self.progress, output, 0, 3071))

    def test_only_a_temporal_counterexample_satisfies_a_stall_control(self):
        for edge in ("State 2: Stuttering", "Back to state 1: <readDecision>"):
            output = self.temporal + edge + "\n" + self.violation
            self.assertTrue(verify.matches(self.blocked, output, 1, 3072))
            self.assertFalse(verify.matches(self.broken, output, 1, 3072))
            self.assertFalse(verify.matches(self.blocked, output, -1, 3072))
        self.assertTrue(verify.matches(self.broken, self.invariant, 1, 1))
        for output in (self.invariant, self.violation, self.temporal + self.violation,
                       "Error: Deadlock reached.\n" + self.violation, "error: error\n"):
            with self.subTest(output=output):
                self.assertFalse(verify.matches(self.blocked, output, 1, 1))

    def test_negative_control_can_fail_in_the_initial_state(self):
        output = "Error: Invariant q_inv is violated by the initial state:\nx = 0\n" + self.violation
        self.assertTrue(verify.matches(self.broken, output, 1, 1))
        self.assertFalse(verify.matches(self.blocked, output, 1, 1))
        self.assertFalse(verify.matches(self.broken, self.violation, 1, 1))

    def test_unpinned_count_still_requires_a_completed_search(self):
        case = dict(self.progress, distinct_states=None)
        output = self.checked + self.completed
        self.assertTrue(verify.matches(case, output, 0, 3072))
        self.assertFalse(verify.matches(case, output, 0, None))


class CaseSelectionTests(unittest.TestCase):
    def test_schedule_runs_once_after_version_check_in_both_runners(self):
        case = dict(model="migration_export_inspection.qnt", variant="migrationExportInspection",
                    step="step", invariant="safe", exhaustive=True)
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "cases.json").write_text(json.dumps([case, case]))
            cli = str((root / "cli").resolve())
            for runner in (run, verify):
                for version in ("unexpected", runner.VERSION):
                    with (self.subTest(runner=runner.__name__, version=version),
                          mock.patch.object(runner, "ROOT", root),
                          mock.patch.object(runner.sys, "argv", [runner.__name__, "--quint", cli, "--out", folder]),
                          mock.patch.object(runner.sys, "stderr", new_callable=io.StringIO),
                          mock.patch.object(verify.shutil, "which", return_value="java"),
                          mock.patch.object(runner.subprocess, "run") as invoke):
                        failed = runner.subprocess.CalledProcessError(1, "schedule")
                        invoke.side_effect = [mock.Mock(stdout=version), failed]
                        if version != runner.VERSION:
                            with self.assertRaises(SystemExit) as error:
                                runner.main()
                            self.assertEqual(error.exception.code, 2)
                            self.assertEqual(invoke.call_count, 1)
                        else:
                            with self.assertRaises(runner.subprocess.CalledProcessError) as error:
                                runner.main()
                            self.assertIs(error.exception, failed)
                            self.assertEqual(invoke.call_count, 2)
                            self.assertEqual(invoke.call_args.args[0][:2], [cli, "test"])
                            self.assertTrue(invoke.call_args.kwargs["check"])
                        self.assertEqual(invoke.call_args_list[0].args[0], [cli, "--version"])

    def test_schedules_follow_the_selected_model(self):
        self.assertIs(verify.run_schedules, run.run_schedules)
        required = (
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
        self.assertCountEqual(run.SCHEDULES, required)
        with mock.patch.object(run.subprocess, "run") as invoke:
            cases = [dict(model=model) for model, _, _ in required]
            run.run_schedules("cli", cases + cases)
            self.assertEqual(invoke.call_count, len(required))
            invoke.assert_has_calls([
                mock.call(["cli", "test", "--backend=typescript", f"--main={main}",
                           str(run.ROOT / file)], check=True, timeout=600)
                for _, main, file in required
            ], any_order=True)
        with mock.patch.object(run.subprocess, "run") as invoke:
            run.run_schedules("cli", [dict(model="migration_reservation.qnt")])
            invoke.assert_not_called()
            # A file can contain several modules. Run every matching
            # suite once even if the selected cases repeat the file.
            for model in sorted({name for name, _, _ in required}):
                invoke.reset_mock()
                case = dict(model=model)
                run.run_schedules("cli", [case, case])
                self.assertCountEqual(invoke.call_args_list, [
                    mock.call(["cli", "test", "--backend=typescript", f"--main={main}",
                               str(run.ROOT / file)], check=True, timeout=600)
                    for name, main, file in required if name == model
                ])

    def test_both_runners_reject_invalid_temporal_cases(self):
        self.assertIs(run.load_cases, verify.load_cases)
        case = dict(temporal="recover", sample=False, exhaustive=True)
        invalid = [case | bad for bad in (
            {"temporal": None}, {"temporal": 1}, {"temporal": "a,b"}, {"temporal": ""},
            {"sample": True}, {"sample": None}, {"sample": 0}, {"exhaustive": False},
            {"exhaustive": 1}, {"exhaustive": None},
        )]
        for missing in ("sample", "exhaustive"):
            invalid.append({key: value for key, value in case.items() if key != missing})
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for bad in invalid:
                (root / "cases.json").write_text(json.dumps([bad]))
                for runner in (run, verify):
                    with self.subTest(runner=runner.__name__, case=bad):
                        with (mock.patch.object(runner, "ROOT", root),
                              mock.patch.object(runner.sys, "argv", [runner.__name__, "--out", folder]),
                              mock.patch.object(runner.sys, "stderr", new_callable=io.StringIO) as stderr,
                              mock.patch.object(verify.shutil, "which", return_value="java"),
                              mock.patch.object(runner.subprocess, "run", return_value=mock.Mock(stdout=runner.VERSION)),
                              self.assertRaises(SystemExit) as error):
                            runner.main()
                        self.assertEqual(error.exception.code, 2)
                        self.assertIn("temporal cases", stderr.getvalue())

    def test_temporal_only_keeps_the_safety_check_and_labels_the_log(self):
        # Select a model with fixed schedules so running them here is observable.
        model = "migration_export_inspection"
        base = dict(model=f"{model}.qnt", variant="protocol", step="step", invariant="safe",
                    exhaustive=True, expect_violation=False)
        for selection in ((), ("--model", model)):
            with self.subTest(selection=selection), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                (root / "cases.json").write_text(json.dumps([base, dict(base, sample=False, temporal="drains")]))
                (root / base["model"]).write_text("module protocol {}\n")
                output = CaseResultsTests.checked + CaseResultsTests.completed + "3072 distinct states found\n"
                command = ["verify.py", "--temporal-only", *selection, "--out", folder]
                with (mock.patch.object(verify, "ROOT", root), mock.patch.object(verify.sys, "argv", command),
                      mock.patch.object(verify.shutil, "which", return_value="java"),
                      mock.patch.object(verify.subprocess, "run", return_value=mock.Mock(stdout=verify.VERSION)) as invoke,
                      mock.patch.object(verify, "run_checker", return_value=(output, 0)) as check):
                    self.assertEqual(verify.main(), 0)
                self.assertEqual([call.args[0][1] for call in invoke.call_args_list], ["--version", "typecheck"])
                check.assert_called_once()
                self.assertIn("--temporal=drains", check.call_args.args[0])
                self.assertIn("--invariant=safe", check.call_args.args[0])
                self.assertEqual((root / f"00-{model}-protocol-drains.log").read_text(), output)


class RunCheckerTests(unittest.TestCase):
    def wait_for_exit(self, child, deadline):
        # Observe the deadline first. A stall between calls cannot
        # turn an earlier live observation into a false timeout.
        while True:
            expired = time.monotonic() >= deadline
            if not running(child):
                return
            self.assertFalse(expired, "the checker's child is still running")
            time.sleep(0.05)

    def test_task_states(self):
        with mock.patch.object(Path, "read_text") as read:
            for state in "ZXxRSDTtI":
                with self.subTest(state=state):
                    read.return_value = f"123 (name with ) inside) {state} 1"
                    self.assertEqual(running(123), state in "RSDTtI")
            for error in (FileNotFoundError, ProcessLookupError):
                with self.subTest(error=error):
                    read.side_effect = error
                    self.assertFalse(running(123))

    def test_first_terminal_read_ends_wait_even_at_deadline(self):
        with (mock.patch.object(Path, "read_text", side_effect=["1 (c) R", "1 (c) Z"]) as read,
              mock.patch.object(time, "monotonic", side_effect=[0, 5]),
              mock.patch.object(time, "sleep") as pause):
            self.wait_for_exit(1, 5)
            pause.assert_called_once_with(0.05)
            self.assertEqual(read.call_count, 2)

    def test_live_task_at_deadline_fails(self):
        with (mock.patch.object(Path, "read_text", return_value="1 (c) S") as read,
              mock.patch.object(time, "monotonic", return_value=5),
              mock.patch.object(time, "sleep") as pause):
            with self.assertRaisesRegex(AssertionError, "still running"):
                self.wait_for_exit(1, 5)
            read.assert_called_once_with()
            pause.assert_not_called()

    def check(self, script, timeout):
        """Run a stand-in checker that starts a child, as Quint starts Java."""
        with tempfile.TemporaryDirectory(prefix="with space ") as directory:
            script = 'printf %s "$TMPDIR" > scratch; ' + script
            output, code = verify.run_checker(["sh", "-c", script], directory, timeout)
            child = int((Path(directory) / "child").read_text())
            scratch = Path((Path(directory) / "scratch").read_text())
            deadline = time.monotonic() + 5
            # Stop at the first terminal observation. Re-reading the same
            # PID can race reaping or observe an unrelated replacement.
            self.wait_for_exit(child, deadline)
            self.assertFalse(scratch.exists(), "the checker's temporary directory was left")
            self.assertNotIn(Path(directory), scratch.parents)
            return output, code

    def test_timeout_stops_the_processes_the_checker_started(self):
        output, code = self.check('sleep 300 & echo $! > child; echo started; mktemp >/dev/null; wait', 1)
        self.assertEqual(code, -1)
        self.assertIn("started", output)
        self.assertIn("timed out after 1 seconds", output)

    def test_a_process_that_outlives_the_checker_is_stopped(self):
        output, code = self.check('sleep 300 >/dev/null 2>&1 & echo $! > child; echo done; exit 3', 30)
        self.assertEqual((code, output), (3, "done\n"))


if __name__ == "__main__":
    unittest.main()
