"""
tests/test_scoring.py
=====================
Unit tests for the pluggable scoring layer (scoring.py): the HeuristicScorer
rules, the score->decision mapping, the ScoreResult contract (including
model_version), and scorer selection / fallback.
"""

import os
import sys
import unittest

# The fallback-selection test intentionally triggers a "Unknown SCORER" warning;
# silence logging for the test process so output stays clean. Scorer code is
# unchanged.
import logging
logging.disable(logging.CRITICAL)

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_LAMBDA_DIR = os.path.dirname(_TESTS_DIR)
sys.path.insert(0, os.path.join(_LAMBDA_DIR, "score_api"))

import scoring
from scoring import (
    FeatureVector, ScoreResult, Scorer, HeuristicScorer, decide, get_scorer,
    REVIEW_THRESHOLD, BLOCK_THRESHOLD,
)


def _fv(amount=50.0, txn_count_5m=1, txn_sum_5m=50.0,
        distinct_devices_24h=1, baseline_avg=50.0, baseline_devices=1):
    return FeatureVector(
        amount=amount, txn_count_5m=txn_count_5m, txn_sum_5m=txn_sum_5m,
        distinct_devices_24h=distinct_devices_24h,
        baseline_avg=baseline_avg, baseline_devices=baseline_devices,
    )


class TestHeuristicScorer(unittest.TestCase):

    def setUp(self):
        self.scorer = HeuristicScorer()

    def test_clean_transaction_scores_low(self):
        r = self.scorer.score(_fv(amount=49.99, txn_count_5m=2, txn_sum_5m=100.0,
                                   baseline_avg=55.0))
        self.assertLess(r.score, REVIEW_THRESHOLD)
        self.assertEqual(r.reasons, [])
        self.assertEqual(r.decision, "allow")

    def test_high_velocity_raises_score(self):
        r = self.scorer.score(_fv(amount=49.99, txn_count_5m=15, txn_sum_5m=750.0,
                                   baseline_avg=55.0))
        self.assertGreaterEqual(r.score, 35)
        self.assertIn("high_txn_velocity", r.reasons)

    def test_elevated_velocity_distinct_from_high(self):
        r = self.scorer.score(_fv(txn_count_5m=7, baseline_avg=55.0))
        self.assertIn("elevated_txn_velocity", r.reasons)
        self.assertNotIn("high_txn_velocity", r.reasons)

    def test_amount_far_above_baseline_raises_score(self):
        r = self.scorer.score(_fv(amount=500.0, txn_sum_5m=500.0, baseline_avg=50.0))
        self.assertIn("amount_far_above_baseline", r.reasons)
        self.assertGreaterEqual(r.score, REVIEW_THRESHOLD)

    def test_amount_above_baseline_mid_tier(self):
        r = self.scorer.score(_fv(amount=150.0, baseline_avg=50.0))  # 3x
        self.assertIn("amount_above_baseline", r.reasons)
        self.assertNotIn("amount_far_above_baseline", r.reasons)

    def test_device_fanout_raises_score(self):
        r = self.scorer.score(_fv(distinct_devices_24h=12, baseline_avg=50.0))
        self.assertIn("unusual_device_fanout", r.reasons)
        self.assertGreaterEqual(r.score, 25)

    def test_score_capped_at_100(self):
        r = self.scorer.score(_fv(amount=10000.0, txn_count_5m=20, txn_sum_5m=50000.0,
                                   distinct_devices_24h=20, baseline_avg=50.0))
        self.assertEqual(r.score, 100)
        self.assertEqual(r.decision, "block")

    def test_zero_baseline_avoids_divide_by_zero(self):
        # baseline_avg = 0 must not raise and must skip amount/dollar rules.
        r = self.scorer.score(_fv(amount=999.0, txn_sum_5m=999.0, baseline_avg=0.0))
        self.assertNotIn("amount_above_baseline", r.reasons)
        self.assertNotIn("amount_far_above_baseline", r.reasons)
        self.assertNotIn("high_dollar_velocity", r.reasons)

    def test_result_carries_model_version(self):
        r = self.scorer.score(_fv())
        self.assertEqual(r.model_version, "heuristic-v1")
        self.assertIsInstance(r, ScoreResult)


class TestDecide(unittest.TestCase):

    def test_allow_band(self):
        self.assertEqual(decide(0), "allow")
        self.assertEqual(decide(REVIEW_THRESHOLD - 1), "allow")

    def test_review_band(self):
        self.assertEqual(decide(REVIEW_THRESHOLD), "review")
        self.assertEqual(decide(BLOCK_THRESHOLD - 1), "review")

    def test_block_band(self):
        self.assertEqual(decide(BLOCK_THRESHOLD), "block")
        self.assertEqual(decide(100), "block")


class TestScorerSelection(unittest.TestCase):

    def setUp(self):
        scoring._scorer = None  # reset singleton between tests

    def tearDown(self):
        scoring._scorer = None
        os.environ.pop("SCORER", None)

    def test_default_is_heuristic(self):
        os.environ.pop("SCORER", None)
        self.assertIsInstance(get_scorer(), HeuristicScorer)

    def test_explicit_heuristic(self):
        os.environ["SCORER"] = "heuristic"
        self.assertIsInstance(get_scorer(), HeuristicScorer)

    def test_unknown_scorer_falls_back_to_heuristic(self):
        os.environ["SCORER"] = "does-not-exist"
        # Must not raise -- a config typo cannot take scoring offline.
        self.assertIsInstance(get_scorer(), HeuristicScorer)

    def test_singleton_reused(self):
        self.assertIs(get_scorer(), get_scorer())

    def test_custom_scorer_satisfies_interface(self):
        # Demonstrates the extension seam: a new Scorer needs only score().
        class ConstantScorer(Scorer):
            model_version = "constant-test"

            def score(self, features: FeatureVector) -> ScoreResult:
                return ScoreResult(score=100, decision=decide(100),
                                   reasons=["test"], model_version=self.model_version)

        r = ConstantScorer().score(_fv())
        self.assertEqual(r.decision, "block")
        self.assertEqual(r.model_version, "constant-test")


if __name__ == "__main__":
    unittest.main()
