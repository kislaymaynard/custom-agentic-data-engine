from pathlib import Path
import tempfile
import unittest

from experiments.control_recovery_probe import PHASES, check_case


class ControlRecoveryTests(unittest.TestCase):
    def test_abrupt_exit_at_each_persistence_boundary(self):
        with tempfile.TemporaryDirectory() as temporary:
            for phase in PHASES:
                with self.subTest(phase=phase):
                    result = check_case(Path(temporary) / phase, phase, 101)
                    self.assertTrue(result["retry_without_execution_checked"])
                    self.assertEqual(result["observations"], int(phase == "receipt_committed_before_response"))


if __name__ == "__main__":
    unittest.main()
