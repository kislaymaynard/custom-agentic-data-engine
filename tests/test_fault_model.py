from collections import Counter
import unittest

from experiments.fault_model import Config, State, explore, healthy_drain, transitions


class FaultModelTests(unittest.TestCase):
    def apply(self, state: State, config: Config, action: str) -> State:
        choices = dict(transitions(state, config))
        self.assertIn(action, choices)
        return choices[action]

    def test_bounded_exploration_checks_recovery_and_gc(self) -> None:
        for events, faults in ((2, 0), (2, 1), (2, 2), (3, 1), (3, 2)):
            with self.subTest(events=events, faults=faults):
                result = explore(Config(events=events, faults=faults))
                self.assertTrue(result["complete"])
                self.assertTrue(result["ok"], result["counterexample"])
                self.assertTrue(result["exhausted_state_space"])
                self.assertEqual(result["checked_states"], result["reachable_states"])
                self.assertEqual(result["healthy_drains_checked"], result["reachable_states"])
                self.assertGreater(result["gc_states"], 0)
                self.assertGreater(result["older_checkpoint_published_states"], 0)
                self.assertGreater(result["ambiguous_commit_states"], 0)
                if faults:
                    self.assertGreater(result["stale_rejections_checked"], 0)

    def test_unpersisted_input_is_unacknowledged_and_retried_after_crash(self) -> None:
        config = Config(events=1, faults=1)
        accepted = self.apply(State(), config, "accept:1")
        self.assertNotIn("ack:1", dict(transitions(accepted, config)))
        crashed = self.apply(accepted, config, "crash")
        self.assertIsNone(crashed.pending_input)
        self.assertEqual(crashed.durable_count, 0)
        self.assertEqual(crashed.acknowledged, ())
        final, _, error = healthy_drain(crashed, config)
        self.assertIsNone(error)
        self.assertEqual(final.delta_rows, (1,))
        self.assertEqual(final.acknowledged, (1,))

    def test_recovery_reconciles_commit_before_completion(self) -> None:
        config = Config(events=2, faults=1)
        state = State()
        for action in (
            "accept:1", "persist:1", "ack:1", "process:1", "stage:1-1",
            "delta_commit:1", "crash", "recover",
        ):
            state = self.apply(state, config, action)
        self.assertEqual(state.checkpoint_offset, 0)
        self.assertEqual(state.processed, 0)
        self.assertEqual(state.delta_rows, (1,))
        self.assertEqual(state.stage.version, 1)
        final, actions, error = healthy_drain(state, config)
        self.assertIsNone(error)
        self.assertEqual(final.delta_rows, (1, 2))
        self.assertEqual(final.total, 3)
        self.assertIn("complete:1-1", actions)

    def test_checkpoint_survives_log_collection_and_crash(self) -> None:
        config = Config(events=2, faults=1)
        complete, _, error = healthy_drain(State(), config)
        self.assertIsNone(error)
        self.assertEqual(complete.wal, ())
        self.assertEqual(complete.gc_floor, 2)
        crashed = self.apply(complete, config, "crash")
        recovered = self.apply(crashed, config, "recover")
        self.assertEqual(recovered.total, 3)
        self.assertEqual(recovered.delta_rows, (1, 2))
        _, _, error = healthy_drain(recovered, config)
        self.assertIsNone(error)

    def test_new_identity_after_ambiguous_commit_exposes_duplicates(self) -> None:
        result = explore(Config(protocol="new-transaction-after-ambiguous-commit"))
        self.assertFalse(result["ok"])
        witness = result["counterexample"]
        self.assertEqual(witness["error"], "duplicate published row")
        self.assertIn("crash", witness["trace"])
        self.assertIn("recover", witness["trace"])
        self.assertGreater(max(Counter(witness["state"]["delta_rows"]).values()), 1)

    def test_new_identity_negative_control_requires_a_crash(self) -> None:
        result = explore(
            Config(faults=0, protocol="new-transaction-after-ambiguous-commit")
        )
        self.assertTrue(result["ok"])
        self.assertTrue(result["exhausted_state_space"])
        self.assertIsNone(result["counterexample"])

    def test_premature_completion_exposes_missing_delta_output(self) -> None:
        result = explore(Config(protocol="staged-is-committed"))
        self.assertFalse(result["ok"])
        witness = result["counterexample"]
        self.assertEqual(
            witness["error"], "coordinator completed output that Delta has not committed"
        )
        self.assertGreater(witness["state"]["completed_offset"], 0)
        self.assertEqual(witness["state"]["delta_rows"], ())

    def test_missing_fencing_accepts_an_obsolete_epoch(self) -> None:
        result = explore(Config(protocol="missing-fencing"))
        self.assertFalse(result["ok"])
        witness = result["counterexample"]
        self.assertEqual(witness["error"], "obsolete owner write accepted")
        request_epoch, active_epoch, _ = witness["state"]["obsolete_writes"][0]
        self.assertLess(request_epoch, active_epoch)

    def test_state_limit_does_not_report_success(self) -> None:
        result = explore(Config(max_states=1))
        self.assertFalse(result["complete"])
        self.assertFalse(result["ok"])
        self.assertEqual(result["stop_reason"], "state limit reached")


if __name__ == "__main__":
    unittest.main()
