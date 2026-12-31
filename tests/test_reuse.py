import unittest

from agentic_engine.reuse import (
    STRATEGIES,
    Ledger,
    ReuseRejected,
    leaf,
    make_plan,
    make_segment,
    merge,
    source_range,
)


class ReuseTests(unittest.TestCase):
    def setUp(self):
        self.segments = tuple(
            make_segment(name, rows)
            for name, rows in (
                ("a", ((1, 4), (2, -3), (1, 0))),
                ("b", ((2, 5), (3, 0), (1, -1))),
                ("c", ((1, -2), (4, 6))),
                ("d", ((2, 1), (4, -6))),
            )
        )

    @staticmethod
    def single_plan(name, value):
        segment = make_segment(name, ((1, value),))
        return make_plan(leaf(segment), (source_range(segment),))

    def tree_plan(self, changed=None, segments=None):
        segments = self.segments if segments is None else segments
        children = tuple(
            leaf(segment, **(changed if index == 0 and changed else {}))
            for index, segment in enumerate(segments)
        )
        root = merge((merge(children[:2]), merge(children[2:])))
        return make_plan(root, tuple(source_range(segment) for segment in segments))

    @staticmethod
    def activate(ledger, plan, request_id, epoch=1):
        return ledger.activate(
            plan,
            expected_predecessor=ledger.active_id,
            epoch=epoch,
            request_id=request_id,
        )

    def test_all_strategies_produce_exact_integer_groups(self):
        first, second = self.segments[:2]
        plan = make_plan(
            merge((leaf(first, multiplier=2), leaf(second, multiplier=-1))),
            (source_range(first), source_range(second)),
        )
        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=6)
                receipt = self.activate(ledger, plan, 1)
                self.assertEqual(receipt.groups, ((1, 9), (2, -11), (3, 0)))
                self.assertEqual(receipt.plan_id, plan.plan_id)
                self.assertEqual(receipt.computed_nodes, 3)
                self.assertEqual(receipt.reused_nodes, 0)
                self.assertEqual(ledger.stats["leaf_rows_computed"], 6)
                self.assertEqual(ledger.stats["leaf_rows_verified"], 6)
                self.assertEqual(ledger.stats["nodes_computed"], 3)
                self.assertEqual(ledger.stats["nodes_verified"], 3)

    def test_segment_rows_reject_boolean_and_float_numbers(self):
        for rows in (((True, 1),), ((1, False),), ((1.0, 1),), ((1, 1.0),)):
            with self.subTest(rows=rows):
                with self.assertRaises(ReuseRejected):
                    make_segment("invalid", rows)

    def test_range_indices_reject_boolean_and_float_numbers(self):
        segment = self.segments[0]
        for value in (True, False, 0.0, 1.0):
            for argument in ("start", "end"):
                with self.subTest(value=value, argument=argument):
                    with self.assertRaises(ReuseRejected):
                        source_range(segment, **{argument: value})
                    with self.assertRaises(ReuseRejected):
                        leaf(segment, **{argument: value})

    def test_semantic_integer_fields_reject_boolean_and_float_numbers(self):
        for value in (True, False, 1.0):
            with self.subTest(value=value):
                with self.assertRaises(ReuseRejected):
                    leaf(self.segments[0], multiplier=value)
                with self.assertRaises(ReuseRejected):
                    leaf(self.segments[0], version=value)
                with self.assertRaises(ReuseRejected):
                    merge((leaf(self.segments[0]),), version=value)

    def test_budget_and_epoch_reject_boolean_and_float_numbers(self):
        for value in (True, False, 1.0):
            with self.subTest(value=value):
                with self.assertRaises(ReuseRejected):
                    Ledger("frontier", max_live_artifacts=value)
                with self.assertRaises(ReuseRejected):
                    Ledger("frontier", max_live_artifacts=4, epoch=value)
                ledger = Ledger("frontier", max_live_artifacts=4)
                before = ledger.snapshot()
                with self.assertRaises(ReuseRejected):
                    ledger.fence(value)
                self.assertEqual(ledger.snapshot(), before)

    def test_activation_numeric_fields_are_strict_and_atomic(self):
        plan = self.single_plan("numeric", 1)
        for field in ("epoch", "request_id"):
            for value in (True, False, 1.0):
                with self.subTest(field=field, value=value):
                    ledger = Ledger("frontier", max_live_artifacts=2)
                    arguments = {"expected_predecessor": None, "epoch": 1, "request_id": 1}
                    arguments[field] = value
                    before = ledger.snapshot()
                    with self.assertRaises(ReuseRejected):
                        ledger.activate(plan, **arguments)
                    self.assertEqual(ledger.snapshot(), before)

    def test_positive_monotonic_request_ids(self):
        plan = self.single_plan("requests", 1)
        ledger = Ledger("frontier", max_live_artifacts=2)
        for request_id in (0, -1):
            with self.subTest(request_id=request_id):
                with self.assertRaises(ReuseRejected):
                    self.activate(ledger, plan, request_id)
        self.activate(ledger, plan, 5)
        before = ledger.snapshot()
        with self.assertRaises(ReuseRejected):
            self.activate(ledger, plan, 4)
        self.assertEqual(ledger.snapshot(), before)
        self.activate(ledger, plan, 6)

    def test_source_ranges_cover_a_segment_exactly_once(self):
        segment = self.segments[0]
        plan = make_plan(
            merge((leaf(segment, 0, 1), leaf(segment, 1, 3))),
            (source_range(segment),),
        )
        ledger = Ledger("frontier", max_live_artifacts=3)
        self.assertEqual(self.activate(ledger, plan, 1).groups, ((1, 4), (2, -3)))

    def test_duplicate_dag_paths_do_not_hide_duplicate_coverage(self):
        segment = self.segments[0]
        shared = leaf(segment)
        with self.assertRaises(ReuseRejected):
            make_plan(merge((shared, shared)), (source_range(segment),))

    def test_gap_and_overlap_coverage_are_rejected(self):
        segment = self.segments[0]
        for bounds in (((0, 1), (2, 3)), ((0, 2), (1, 3))):
            with self.subTest(bounds=bounds):
                children = tuple(leaf(segment, start, end) for start, end in bounds)
                with self.assertRaises(ReuseRejected):
                    make_plan(merge(children), (source_range(segment),))

    def test_coverage_binds_source_identity_and_content_version(self):
        segment = self.segments[0]
        renamed = make_segment("different-name", segment.rows)
        changed = make_segment(segment.segment_id, ((1, 400), (2, -3), (1, 0)))
        for other in (renamed, changed):
            with self.subTest(other=other.segment_id, digest=other.content_digest):
                with self.assertRaises(ReuseRejected):
                    make_plan(leaf(segment), (source_range(other),))
        with self.assertRaises(ReuseRejected):
            make_plan(
                merge((leaf(segment, 0, 1), leaf(changed, 1, 3))),
                (source_range(segment),),
            )

    def test_empty_ranges_do_not_add_source_rows(self):
        segment = self.segments[0]
        plan = make_plan(
            merge((leaf(segment, 0, 0), leaf(segment))),
            (source_range(segment),),
        )
        ledger = Ledger("frontier", max_live_artifacts=3)
        receipt = self.activate(ledger, plan, 1)
        self.assertEqual(receipt.groups, ((1, 4), (2, -3)))
        self.assertEqual(ledger.stats["leaf_rows_computed"], len(segment.rows))

    def test_one_cut_cannot_declare_two_versions_of_one_segment(self):
        original = self.segments[0]
        changed = make_segment(original.segment_id, ((1, 100), (2, -3), (1, 0)))
        with self.assertRaises(ReuseRejected):
            make_plan(
                merge((leaf(original), leaf(changed))),
                (source_range(original), source_range(changed)),
            )

    def test_new_artifact_verification_failure_is_atomic(self):
        from unittest.mock import patch

        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=20)
                self.activate(ledger, self.tree_plan(), 1)
                before = ledger.snapshot()
                with patch("agentic_engine.reuse._worker", return_value=((9999, 1),)):
                    with self.assertRaises(ReuseRejected):
                        self.activate(ledger, self.tree_plan(changed={"multiplier": 2}), 2)
                self.assertEqual(ledger.snapshot(), before)

    def test_repeat_reuse_matches_strategy_contract(self):
        plan = self.tree_plan()
        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=14)
                first = self.activate(ledger, plan, 1)
                second = self.activate(ledger, plan, 2)
                self.assertEqual(first.groups, second.groups)
                self.assertNotEqual(first.activation_id, second.activation_id)
                expected_reuse = 0 if strategy == "recompute" else len(plan.nodes)
                self.assertEqual(second.reused_nodes, expected_reuse)
                self.assertEqual(second.computed_nodes, len(plan.nodes) - expected_reuse)

    def test_local_semantic_changes_invalidate_only_branch_and_ancestors(self):
        original = self.tree_plan()
        changes = (
            {"multiplier": 3},
            {"skill": "dict-scale-v2"},
            {"schema": "integer-pairs-v2"},
            {"version": 2},
            {"state_predecessor": "prior-state"},
        )
        for strategy in ("dependency-trace", "frontier"):
            for changed in changes:
                with self.subTest(strategy=strategy, changed=changed):
                    ledger = Ledger(strategy, max_live_artifacts=14)
                    first = self.activate(ledger, original, 1)
                    plan = self.tree_plan(changed=changed)
                    second = self.activate(ledger, plan, 2)
                    self.assertNotEqual(original.plan_id, plan.plan_id)
                    self.assertEqual(second.reused_nodes, 4)
                    self.assertEqual(second.computed_nodes, 3)
                    expected = ((1, 9), (2, -3), (3, 0), (4, 0))
                    self.assertEqual(second.groups, expected if "multiplier" in changed else first.groups)
                    self.assertEqual(ledger.stats["retained_artifacts"], 7)

    def test_whole_cut_miss_recomputes_retained_children(self):
        for strategy in ("recompute", "whole-cut"):
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=14)
                self.activate(ledger, self.tree_plan(), 1)
                second = self.activate(ledger, self.tree_plan(changed={"version": 2}), 2)
                self.assertEqual(second.computed_nodes, 7)
                self.assertEqual(second.reused_nodes, 0)

    def test_source_content_change_invalidates_the_affected_branch(self):
        segments = list(self.segments)
        segments[0] = make_segment("a", ((1, 40), (2, -3), (1, 0)))
        for strategy in ("dependency-trace", "frontier"):
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=14)
                self.activate(ledger, self.tree_plan(), 1)
                receipt = self.activate(ledger, self.tree_plan(segments=tuple(segments)), 2)
                self.assertEqual(receipt.groups, ((1, 37), (2, 3), (3, 0), (4, 0)))
                self.assertEqual(receipt.reused_nodes, 4)
                self.assertEqual(receipt.computed_nodes, 3)

    def test_budget_rejection_is_atomic_and_same_request_can_retry_after_unpin(self):
        plans = tuple(self.single_plan(name, value) for name, value in (("one", 1), ("two", 2), ("three", 3)))
        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=2)
                first = self.activate(ledger, plans[0], 1)
                ledger.pin("reader", first.activation_id)
                second = self.activate(ledger, plans[1], 2)
                before = ledger.snapshot()
                with self.assertRaises(ReuseRejected):
                    self.activate(ledger, plans[2], 3)
                self.assertEqual(ledger.snapshot(), before)
                self.assertEqual(ledger.active_id, second.activation_id)
                ledger.unpin("reader")
                self.assertEqual(ledger.stats["retained_artifacts"], 1)
                third = self.activate(ledger, plans[2], 3)
                self.assertEqual(third.groups, ((1, 3),))
                self.assertEqual(ledger.stats["retained_artifacts"], 1)
                self.assertLessEqual(ledger.stats["peak_live_artifacts"], 2)

    def test_budget_includes_active_to_candidate_handoff(self):
        ledger = Ledger("frontier", max_live_artifacts=1)
        self.activate(ledger, self.single_plan("old", 1), 1)
        before = ledger.snapshot()
        with self.assertRaises(ReuseRejected):
            self.activate(ledger, self.single_plan("new", 2), 2)
        self.assertEqual(ledger.snapshot(), before)

    def test_generation_predecessors_prevent_aba_activation(self):
        first_plan = self.single_plan("a", 1)
        second_plan = self.single_plan("b", 2)
        third_plan = self.single_plan("c", 3)
        ledger = Ledger("frontier", max_live_artifacts=3)
        first = self.activate(ledger, first_plan, 1)
        self.activate(ledger, second_plan, 2)
        repeated = self.activate(ledger, first_plan, 3)
        self.assertEqual(first.plan_id, repeated.plan_id)
        self.assertNotEqual(first.activation_id, repeated.activation_id)
        before = ledger.snapshot()
        with self.assertRaises(ReuseRejected):
            ledger.activate(third_plan, expected_predecessor=first.activation_id, epoch=1, request_id=4)
        self.assertEqual(ledger.snapshot(), before)
        self.activate(ledger, third_plan, 4)

    def test_cached_root_does_not_authorize_stale_predecessor(self):
        first_plan = self.single_plan("a", 1)
        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=3)
                first = self.activate(ledger, first_plan, 1)
                ledger.pin("reader", first.activation_id)
                second = self.activate(ledger, self.single_plan("b", 2), 2)
                before = ledger.snapshot()
                with self.assertRaises(ReuseRejected):
                    ledger.activate(first_plan, expected_predecessor=first.activation_id, epoch=1, request_id=3)
                self.assertEqual(ledger.snapshot(), before)
                self.assertEqual(ledger.active_id, second.activation_id)
                restored = self.activate(ledger, first_plan, 3)
                self.assertNotEqual(restored.activation_id, first.activation_id)

    def test_fence_rejects_stale_epoch_even_for_retained_exact_retry(self):
        plan = self.single_plan("epoch", 1)
        ledger = Ledger("frontier", max_live_artifacts=2)
        first = self.activate(ledger, plan, 1)
        ledger.fence(2)
        self.assertEqual(ledger.active_id, first.activation_id)
        before = ledger.snapshot()
        with self.assertRaises(ReuseRejected):
            ledger.activate(plan, expected_predecessor=None, epoch=1, request_id=1)
        self.assertEqual(ledger.snapshot(), before)
        with self.assertRaises(ReuseRejected):
            self.activate(ledger, plan, 2, epoch=1)
        self.assertEqual(ledger.snapshot(), before)
        second = self.activate(ledger, plan, 2, epoch=2)
        self.assertNotEqual(second.activation_id, first.activation_id)
        before = ledger.snapshot()
        with self.assertRaises(ReuseRejected):
            ledger.fence(1)
        self.assertEqual(ledger.snapshot(), before)

    def test_retained_exact_retry_returns_old_receipt_without_reactivation(self):
        first_plan = self.single_plan("a", 1)
        ledger = Ledger("frontier", max_live_artifacts=3)
        first = self.activate(ledger, first_plan, 1)
        ledger.pin("reader", first.activation_id)
        second = self.activate(ledger, self.single_plan("b", 2), 2)
        before = ledger.snapshot()
        retried = ledger.activate(first_plan, expected_predecessor=None, epoch=1, request_id=1)
        self.assertEqual(retried, first)
        self.assertEqual(ledger.active_id, second.activation_id)
        self.assertEqual(ledger.snapshot(), before)
        with self.assertRaises(ReuseRejected):
            ledger.activate(first_plan, expected_predecessor=second.activation_id, epoch=1, request_id=1)
        self.assertEqual(ledger.snapshot(), before)

    def test_retired_request_is_rejected_without_unbounded_history(self):
        ledger = Ledger("frontier", max_live_artifacts=2)
        original = self.single_plan("original", 1)
        self.activate(ledger, original, 1)
        for request_id in range(2, 15):
            self.activate(ledger, self.single_plan(str(request_id), request_id), request_id)
            self.assertEqual(ledger.stats["retained_artifacts"], 1)
            self.assertEqual(ledger.stats["retained_activations"], 1)
            self.assertEqual(ledger.stats["retained_requests"], 1)
        before = ledger.snapshot()
        with self.assertRaises(ReuseRejected):
            ledger.activate(original, expected_predecessor=None, epoch=1, request_id=1)
        self.assertEqual(ledger.snapshot(), before)

    def test_reader_and_recovery_pins_preserve_shared_dependencies(self):
        shared, previous, current = (leaf(segment) for segment in self.segments[:3])
        first_plan = make_plan(merge((shared, previous)), tuple(source_range(segment) for segment in self.segments[:2]))
        second_plan = make_plan(merge((shared, current)), (source_range(self.segments[0]), source_range(self.segments[2])))
        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy):
                ledger = Ledger(strategy, max_live_artifacts=5)
                first = self.activate(ledger, first_plan, 1)
                ledger.pin("reader", first.activation_id)
                ledger.pin("recovery", first.activation_id)
                self.activate(ledger, second_plan, 2)
                self.assertEqual(ledger.stats["retained_artifacts"], 5)
                self.assertEqual(ledger.read_pin("reader"), first)
                ledger.unpin("reader")
                ledger.collect()
                self.assertEqual(ledger.stats["retained_artifacts"], 5)
                self.assertEqual(ledger.read_pin("recovery"), first)
                ledger.unpin("recovery")
                self.assertEqual(ledger.stats["retained_artifacts"], 3)
                self.assertEqual(ledger.stats["retained_activations"], 1)
                self.assertEqual(ledger.stats["retained_requests"], 1)

    def test_same_content_generations_have_independent_reader_lifetimes(self):
        plan = self.single_plan("a", 1)
        ledger = Ledger("frontier", max_live_artifacts=3)
        first = self.activate(ledger, plan, 1)
        ledger.pin("reader", first.activation_id)
        self.activate(ledger, self.single_plan("b", 2), 2)
        repeated = self.activate(ledger, plan, 3)
        self.assertEqual(ledger.read_pin("reader"), first)
        self.assertNotEqual(first.activation_id, repeated.activation_id)
        ledger.unpin("reader")
        self.assertEqual(ledger.active_id, repeated.activation_id)
        self.assertEqual(ledger.stats["retained_artifacts"], 1)
        self.assertEqual(ledger.stats["retained_activations"], 1)

    def test_pin_idempotency_and_reserved_active_pin(self):
        ledger = Ledger("frontier", max_live_artifacts=3)
        first = self.activate(ledger, self.single_plan("a", 1), 1)
        ledger.pin("reader", first.activation_id)
        before = ledger.snapshot()
        ledger.pin("reader", first.activation_id)
        self.assertEqual(ledger.snapshot(), before)
        second = self.activate(ledger, self.single_plan("b", 2), 2)
        before = ledger.snapshot()
        for pin_id, activation_id in (("reader", second.activation_id), ("active", first.activation_id), ("unknown", "missing-generation")):
            with self.subTest(pin_id=pin_id, activation_id=activation_id):
                with self.assertRaises(ReuseRejected):
                    ledger.pin(pin_id, activation_id)
                self.assertEqual(ledger.snapshot(), before)
        with self.assertRaises(ReuseRejected):
            ledger.unpin("active")
        self.assertEqual(ledger.snapshot(), before)

    def test_dependency_trace_and_frontier_make_identical_reuse_decisions(self):
        changed_segments = list(self.segments)
        changed_segments[0] = make_segment("a", ((1, 40), (2, -3), (1, 0)))
        original = self.tree_plan()
        plans = (
            original,
            original,
            self.tree_plan(changed={"multiplier": 3, "version": 2}),
            self.tree_plan(segments=tuple(changed_segments)),
            original,
        )
        ledgers = tuple(Ledger(strategy, max_live_artifacts=32) for strategy in ("dependency-trace", "frontier"))
        for request_id, plan in enumerate(plans, start=1):
            receipts = tuple(self.activate(ledger, plan, request_id) for ledger in ledgers)
            self.assertEqual(receipts[0].groups, receipts[1].groups)
            self.assertEqual(receipts[0].reused_nodes, receipts[1].reused_nodes)
            self.assertEqual(receipts[0].computed_nodes, receipts[1].computed_nodes)
            if request_id == 1:
                for ledger, receipt in zip(ledgers, receipts):
                    ledger.pin("reader", receipt.activation_id)
                    ledger.pin("recovery", receipt.activation_id)
            if request_id == 3:
                for ledger in ledgers:
                    ledger.unpin("reader")
            if request_id == 4:
                for ledger in ledgers:
                    ledger.unpin("recovery")
            for metric in ("leaf_rows_computed", "leaf_rows_verified", "nodes_computed", "nodes_verified", "nodes_reused", "retained_artifacts", "peak_live_artifacts", "retained_activations", "retained_requests"):
                self.assertEqual(ledgers[0].stats[metric], ledgers[1].stats[metric], metric)


if __name__ == "__main__":
    unittest.main()
