import unittest

from experiments.source_activation_model import Attempt, Config, State, explore, healthy_drain, invariant, transitions


class SourceActivationModelTests(unittest.TestCase):
    def apply(self, state, config, action):
        choices = dict(transitions(state, config))
        self.assertIn(action, choices)
        return choices[action]

    def test_correct_exploration_exhausts_space_and_checks_drains(self):
        for faults in (0, 1):
            with self.subTest(faults=faults):
                result = explore(Config(faults=faults))
                self.assertTrue(result["ok"], result)
                self.assertEqual(result["checked_states"], result["reachable_states"])
                self.assertEqual(result["healthy_drains_checked"], result["checked_states"])

    def test_every_broken_control_exposes_its_actual_contract_violation(self):
        errors = {"split-publication": "visible cursor/result mismatch", "unverified-activation": "active result is not durably materialized and verified", "missing-cas": "accepted predecessor does not match committed chain", "missing-fence": "obsolete owner committed an activation", "retry-reactivates": "active head differs from latest committed outcome"}
        for protocol, error in errors.items():
            with self.subTest(protocol=protocol):
                result = explore(Config(protocol=protocol))
                self.assertFalse(result["ok"])
                self.assertEqual(result["counterexample"]["error"], error)
                self.assertEqual(result["counterexample"]["healthy_suffix"], [])
                state = State((Attempt(), Attempt()))
                for action in result["counterexample"]["trace"]:
                    state = self.apply(state, Config(protocol=protocol), action)
                self.assertEqual(invariant(state), error)

    def test_historical_receipt_resolution_does_not_reactivate_old_head(self):
        config = Config(faults=0)
        state = State((Attempt(), Attempt()))
        for target in (1, 2):
            for verb in ("propose", "materialize", "verify", "prepare", "activate", "resolve"):
                state = self.apply(state, config, f"{verb}:{target}")
        old_ledger = state.ledger
        state = self.apply(state, config, "resolve:1")
        self.assertEqual((state.cursor, state.result), (2, 2))
        self.assertEqual(state.ledger, old_ledger)

    def test_stale_prepared_intent_is_rejected_after_owner_restart(self):
        config = Config()
        state = State((Attempt(), Attempt()))
        for action in ("propose:2", "materialize:2", "verify:2", "prepare:2", "crash", "recover"):
            state = self.apply(state, config, action)
        self.assertNotIn("activate:2", dict(transitions(state, config)))
        state = self.apply(state, config, "reject:2")
        drained, actions, error = healthy_drain(state, config)
        self.assertIsNone(error)
        self.assertEqual(drained.cursor, 2)
        self.assertIn("propose:2", actions)

    def test_capped_search_is_not_reported_as_success(self):
        result = explore(Config(max_states=1))
        self.assertFalse(result["ok"])
        self.assertTrue(result["capped"])
        self.assertFalse(result["exhausted_state_space"])
        self.assertIsNone(result["counterexample"])

    def test_strict_configuration(self):
        for values in ({"cuts": True}, {"faults": 1.0}, {"cuts": 4}, {"faults": 3}, {"max_states": True}, {"protocol": "unknown"}):
            with self.subTest(values=values), self.assertRaises(ValueError):
                Config(**values)


if __name__ == "__main__":
    unittest.main()
