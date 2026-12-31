import unittest

from experiments.policies import Observation, Settings, decide


class PolicyTests(unittest.TestCase):
    def observation(self, **overrides):
        fields = {"now_ns": 1_000_000_000, "durable": 4096, "processed": 2048, "published": 1984, "checkpointed": 0, "oldest_pending_ns": 810_000_000, "since_publish_ns": 10_000_000, "checkpoint_ns": 20_000_000, "publish_ns": 5_000_000}
        fields.update(overrides)
        return Observation(**fields)

    def test_joint_publishes_before_a_checkpoint_that_would_consume_slack(self):
        observation = self.observation(processed=3000, published=2936)
        self.assertEqual(decide("joint", observation, Settings()).action, "publish")
        self.assertEqual(decide("independent", observation, Settings()).action, "checkpoint")

    def test_joint_limits_processing_at_the_replay_boundary(self):
        observation = self.observation(processed=2490, published=2490, checkpointed=0, oldest_pending_ns=999_000_000)
        decision = decide("joint", observation, Settings())
        self.assertEqual(decision.action, "process")
        self.assertEqual(decision.records, 10)

    def test_no_policy_publishes_or_processes_empty_input(self):
        observation = self.observation(durable=0, processed=0, published=0, checkpointed=0, oldest_pending_ns=None)
        for policy in ("fixed-small", "fixed-balanced", "fixed-large", "independent", "joint"):
            with self.subTest(policy=policy):
                self.assertEqual(decide(policy, observation, Settings()).action, "wait")

    def test_unknown_policy_is_rejected(self):
        with self.assertRaises(ValueError):
            decide("unsupported", self.observation(), Settings())


if __name__ == "__main__":
    unittest.main()
