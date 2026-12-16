"""Regression checks for the exhaustive runner; no Quint or Java needed."""

from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

import verify


def running(pid):
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
        # A zombie and a dead task have both stopped executing (proc_pid_stat(5)).
        return state not in {"Z", "X", "x"}
    # The read itself fails with ESRCH when the process is reaped during it.
    except (FileNotFoundError, ProcessLookupError):
        return False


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
