"""
scoring.py
==========
Fraud risk scoring behind a small, stable interface so the model can evolve
without touching the request-handling Lambda.

DESIGN
  The score API depends only on the abstract `Scorer` interface and two value
  objects, `FeatureVector` (input) and `ScoreResult` (output). The default
  implementation, `HeuristicScorer`, is the transparent rules-based scorer the
  project ships with. A future model-backed scorer (logistic regression, GBDT,
  a SageMaker endpoint client, etc.) only has to implement `Scorer.score()` and
  be selected via `get_scorer()`; no handler code changes.

WHY A HEURISTIC IS THE DEFAULT (and why no ML library is imported here)
  This Lambda runs inside the ~50ms card-authorization window. Importing a heavy
  ML runtime (scikit-learn, xgboost, a framework) would add hundreds of ms to
  cold starts and pull large dependencies into the deployment package -- a poor
  trade on the latency-critical path. The production-sensible pattern is either
  (a) a lightweight in-process model whose coefficients are loaded as data, or
  (b) calling a separately-scaled inference service. Both fit cleanly behind the
  `Scorer` seam below; the heuristic remains a safe, explainable fallback.

EXPLAINABILITY
  Every result carries `reasons` (the signals that fired) and a `model_version`.
  In fraud/risk systems an auditable "why" per decision is a hard requirement
  (dispute handling, regulator review), so it is part of the interface, not an
  afterthought.

SELECTING A SCORER
  get_scorer() reads the SCORER env var (default "heuristic"). Unknown values
  fall back to the heuristic with a warning rather than failing the auth path --
  a misconfiguration must never take scoring offline.
"""

import logging
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import List

logger = logging.getLogger(__name__)

# Decision thresholds (inclusive lower bounds). Single source of truth.
REVIEW_THRESHOLD = 30
BLOCK_THRESHOLD = 70


@dataclass(frozen=True)
class FeatureVector:
    """Inputs to scoring for a single transaction at decision time."""
    amount: float
    txn_count_5m: int
    txn_sum_5m: float
    distinct_devices_24h: int
    baseline_avg: float
    baseline_devices: int


@dataclass(frozen=True)
class ScoreResult:
    """Output of scoring: a 0-100 risk score, a decision, and the why."""
    score: int
    decision: str                       # "allow" | "review" | "block"
    reasons: List[str] = field(default_factory=list)
    model_version: str = "unknown"


def decide(score: int) -> str:
    """Map a 0-100 score to a decision. Shared by all scorers for consistency."""
    if score >= BLOCK_THRESHOLD:
        return "block"
    if score >= REVIEW_THRESHOLD:
        return "review"
    return "allow"


class Scorer(ABC):
    """Strategy interface: turn a FeatureVector into a ScoreResult."""

    #: Identifier surfaced in the API response and logs for auditability.
    model_version: str = "unknown"

    @abstractmethod
    def score(self, features: FeatureVector) -> ScoreResult:
        ...


class HeuristicScorer(Scorer):
    """
    Transparent, rules-based scorer -- the default. Each fired rule adds points
    and records a reason; the score is capped at 100 and mapped to a decision.

    The thresholds and weights are intentionally simple and explainable. They
    are the same rules documented in README.md ("Risk Signals") so the docs,
    the dashboard legend, and the code agree.
    """

    model_version = "heuristic-v1"

    def score(self, f: FeatureVector) -> ScoreResult:
        score = 0
        reasons: List[str] = []

        # Transaction velocity (count in the rolling 5-minute window)
        if f.txn_count_5m > 10:
            score += 35
            reasons.append("high_txn_velocity")
        elif f.txn_count_5m > 5:
            score += 15
            reasons.append("elevated_txn_velocity")

        # Amount relative to the user's 30-day baseline average
        if f.baseline_avg > 0:
            ratio = f.amount / f.baseline_avg
            if ratio > 5:
                score += 30
                reasons.append("amount_far_above_baseline")
            elif ratio > 2:
                score += 10
                reasons.append("amount_above_baseline")

        # Dollar velocity (sum in the rolling 5-minute window vs baseline)
        if f.baseline_avg > 0 and f.txn_sum_5m > f.baseline_avg * 10:
            score += 20
            reasons.append("high_dollar_velocity")

        # Device fanout (distinct devices in 24h vs typical)
        if f.distinct_devices_24h > max(f.baseline_devices * 3, 3):
            score += 25
            reasons.append("unusual_device_fanout")

        score = min(score, 100)
        return ScoreResult(
            score=score,
            decision=decide(score),
            reasons=reasons,
            model_version=self.model_version,
        )


# ── Scorer selection ─────────────────────────────────────────────────────────
_REGISTRY = {
    "heuristic": HeuristicScorer,
}

_scorer = None


def get_scorer() -> Scorer:
    """
    Return the process-wide scorer singleton, selected by the SCORER env var
    (default "heuristic"). Constructed once and reused across warm invocations.
    An unknown SCORER value logs a warning and falls back to the heuristic --
    a config typo must not take the auth path offline.
    """
    global _scorer
    if _scorer is None:
        name = os.environ.get("SCORER", "heuristic").lower()
        cls = _REGISTRY.get(name)
        if cls is None:
            logger.warning("Unknown SCORER=%r; falling back to heuristic", name)
            cls = HeuristicScorer
        _scorer = cls()
        logger.info("Initialized scorer: %s (model_version=%s)",
                    cls.__name__, _scorer.model_version)
    return _scorer
