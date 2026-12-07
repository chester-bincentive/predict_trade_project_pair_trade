from __future__ import annotations

import math
from typing import Any, Mapping


def decide(features: Mapping[str, Any]) -> dict[str, Any]:
    """Pure entry decision. No feeds, persistence, order state, or API access."""
    if features.get("history_ready") is not True:
        return {"action": "NO_TRADE", "direction": None, "reason": "spread_history_not_ready"}
    try:
        min_ou_history = int(features["min_ou_history_markets"])
        ou_history_count = int(features["ou_history_count"])
        min_rv_history = int(features["min_rv_history_markets"])
        rv_history_count = int(features["rv_history_count"])
        market_seconds_left = _finite_number(features["market_seconds_left"])
        min_market_time_left = _finite_number(features["min_market_time_left_seconds"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return {"action": "NO_TRADE", "direction": None, "reason": "incomplete_readiness_features"}
    if ou_history_count < min_ou_history:
        return {"action": "NO_TRADE", "direction": None, "reason": "ou_history_not_ready"}
    if rv_history_count < min_rv_history:
        return {"action": "NO_TRADE", "direction": None, "reason": "rv_history_not_ready"}
    if market_seconds_left <= min_market_time_left:
        return {"action": "NO_TRADE", "direction": None, "reason": "market_entry_cutoff"}
    try:
        ou_score = _finite_number(features["ou_score"])
        rv10 = _finite_number(features["rv10"])
        rv_q90 = _finite_number(features["rv_q90"])
        threshold = _finite_number(features["ou_entry_threshold"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return {"action": "NO_TRADE", "direction": None, "reason": "incomplete_features"}

    if threshold <= 0:
        return {"action": "NO_TRADE", "direction": None, "reason": "invalid_threshold"}
    if rv10 < 0 or rv_q90 < 0:
        return {"action": "NO_TRADE", "direction": None, "reason": "invalid_rv_feature"}
    if abs(ou_score) <= threshold:
        return {"action": "NO_TRADE", "direction": None, "reason": "ou_threshold_not_met"}
    if rv10 <= rv_q90:
        return {"action": "NO_TRADE", "direction": None, "reason": "rv10_q90_not_met"}

    # Established mapping: negative spread score buys UP; positive buys DOWN.
    direction = "UP" if ou_score < 0.0 else "DOWN"
    return {
        "action": "BUY",
        "direction": direction,
        "signal": "LOW_SPREAD" if direction == "UP" else "HIGH_SPREAD",
        "reason": "ou_and_rv_filters_met",
    }


def _finite_number(value: Any) -> float:
    if isinstance(value, bool):
        raise ValueError("boolean_is_not_numeric")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("feature_must_be_finite")
    return number
