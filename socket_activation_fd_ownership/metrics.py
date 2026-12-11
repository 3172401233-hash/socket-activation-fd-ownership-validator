"""Deterministic percentile, fingerprint and SLO helpers."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Sequence


def percentile(values: Sequence[float | int], percent: float) -> float:
    """Linear-interpolated percentile, matching common monitoring tools."""

    if not values:
        return 0.0
    ordered = sorted(float(value) for value in values)
    if percent <= 0:
        return ordered[0]
    if percent >= 100:
        return ordered[-1]
    position = (len(ordered) - 1) * percent / 100.0
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def ratio(numerator: float, denominator: float) -> float:
    if denominator == 0:
        return 0.0
    return numerator / denominator


def canonical_fingerprint(payload: Any) -> str:
    material = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=_json_default,
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()[:24]


def _json_default(value: Any) -> Any:
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if hasattr(value, "__dict__"):
        return vars(value)
    return str(value)


def deterministic_unit(index: int, seed: int) -> float:
    """Stable pseudo-random unit in [0, 1), independent of call order."""

    mixed = (index * 2_654_435_761 + seed * 2_246_822_519 + 1_013_904_223) & 0xFFFFFFFF
    mixed ^= mixed >> 16
    mixed = (mixed * 0x7FEB352D) & 0xFFFFFFFF
    mixed ^= mixed >> 15
    mixed = (mixed * 0x846CA68B) & 0xFFFFFFFF
    mixed ^= mixed >> 16
    return mixed / 0x1_0000_0000


@dataclass(frozen=True)
class SloThresholds:
    recovery_max_ms: int = 2_000
    throughput_min_ratio: float = 0.85
    p99_max_ratio: float = 1.10
    loss_max_rate: float = 0.0001


def latency_sample(index: int, seed: int, *, hardened: bool) -> float:
    """Deterministic connection-establishment latency in milliseconds."""

    unit = deterministic_unit(index, seed)
    baseline = 0.58 + 0.34 * unit
    tail_position = max(0.0, (unit - 0.972) / 0.028)
    baseline += 2.15 * tail_position * tail_position

    if not hardened:
        return round(baseline, 6)

    # Identity CAS, generation lease check and bounded registry accounting.
    overhead = 0.020 + 0.010 * unit
    if index % 1_000 == 7:
        overhead += 0.035
    # A small deterministic fraction observes one cutover/rollback barrier.
    if index % 2_000 < 10:
        overhead += 0.16 + 0.04 * unit
    return round(baseline * 1.018 + overhead, 6)


def deterministic_slo_report(
    seed: int = 7,
    connections: int = 12_000,
    *,
    recovery_ms: int = 41,
    cutover_ms: int = 12,
    barrier_ms: float | None = None,
    thresholds: SloThresholds | None = None,
) -> dict[str, Any]:
    """Build a reproducible SLO comparison for the hardened protocol model."""

    thresholds = thresholds or SloThresholds()
    baseline_samples = [latency_sample(i, seed, hardened=False) for i in range(connections)]
    hardened_samples = [latency_sample(i, seed, hardened=True) for i in range(connections)]
    baseline_p99 = percentile(baseline_samples, 99)
    hardened_p99 = percentile(hardened_samples, 99)
    p99_ratio = ratio(hardened_p99, baseline_p99)

    baseline_rps = 12_000.0
    baseline_window_ms = connections / baseline_rps * 1_000.0
    protocol_overhead_ms = connections * 0.0035
    if barrier_ms is None:
        barrier_ms = float(max(cutover_ms, 0) + max(recovery_ms, 0) * 0.10)
    barrier_cost_ms = float(barrier_ms)
    hardened_window_ms = baseline_window_ms + protocol_overhead_ms + barrier_ms
    hardened_rps = connections / hardened_window_ms * 1_000.0
    throughput_ratio = ratio(hardened_rps, baseline_rps)

    gates = [
        {
            "name": "recovery_within_2s",
            "pass": recovery_ms <= thresholds.recovery_max_ms,
            "actualMs": recovery_ms,
            "thresholdMs": thresholds.recovery_max_ms,
        },
        {
            "name": "throughput_at_least_85_percent",
            "pass": throughput_ratio >= thresholds.throughput_min_ratio,
            "actualRatio": round(throughput_ratio, 6),
            "thresholdRatio": thresholds.throughput_min_ratio,
            "baselineRps": round(baseline_rps, 3),
            "hardenedRps": round(hardened_rps, 3),
        },
        {
            "name": "p99_increase_at_most_10_percent",
            "pass": p99_ratio <= thresholds.p99_max_ratio,
            "actualRatio": round(p99_ratio, 6),
            "thresholdRatio": thresholds.p99_max_ratio,
            "baselineP99Ms": round(baseline_p99, 6),
            "hardenedP99Ms": round(hardened_p99, 6),
        },
    ]
    return {
        "model": "deterministic-connection-establishment",
        "seed": seed,
        "connections": connections,
        "recoveryMs": recovery_ms,
        "cutoverMs": cutover_ms,
        "barrierMs": round(barrier_cost_ms, 3),
        "baseline": {
            "rps": round(baseline_rps, 3),
            "p99Ms": round(baseline_p99, 6),
            "samples": len(baseline_samples),
        },
        "hardened": {
            "rps": round(hardened_rps, 3),
            "p99Ms": round(hardened_p99, 6),
            "samples": len(hardened_samples),
            "protocolOverheadMs": round(protocol_overhead_ms, 3),
            "barrierMs": round(barrier_cost_ms, 3),
        },
        "throughputRatio": round(throughput_ratio, 6),
        "p99Ratio": round(p99_ratio, 6),
        "gates": gates,
        "passed": all(gate["pass"] for gate in gates),
        "fingerprint": canonical_fingerprint(
            {
                "seed": seed,
                "connections": connections,
                "recoveryMs": recovery_ms,
                "cutoverMs": cutover_ms,
                "throughputRatio": round(throughput_ratio, 6),
                "p99Ratio": round(p99_ratio, 6),
            }
        ),
    }


def evaluate_measurement(measurement: dict[str, Any], thresholds: SloThresholds | None = None) -> dict[str, Any]:
    """Evaluate real or externally collected SLO measurements."""

    thresholds = thresholds or SloThresholds()
    switch_ms = float(measurement["switch_ms"])
    baseline_rps = float(measurement["baseline_throughput_rps"])
    hardened_rps = float(measurement["hardened_throughput_rps"])
    baseline_p99 = float(measurement["baseline_p99_ms"])
    hardened_p99 = float(measurement["hardened_p99_ms"])
    total_messages = int(measurement.get("total_messages", 0))
    lost_messages = int(measurement.get("lost_messages", 0))
    loss_rate = ratio(lost_messages, total_messages) if total_messages else 0.0
    throughput_ratio = ratio(hardened_rps, baseline_rps)
    p99_ratio = ratio(hardened_p99, baseline_p99)
    gates = [
        {"name": "recovery_within_2s", "pass": switch_ms <= thresholds.recovery_max_ms, "actualMs": switch_ms, "thresholdMs": thresholds.recovery_max_ms},
        {"name": "throughput_at_least_85_percent", "pass": throughput_ratio >= thresholds.throughput_min_ratio, "actualRatio": round(throughput_ratio, 6), "thresholdRatio": thresholds.throughput_min_ratio},
        {"name": "p99_increase_at_most_10_percent", "pass": p99_ratio <= thresholds.p99_max_ratio, "actualRatio": round(p99_ratio, 6), "thresholdRatio": thresholds.p99_max_ratio},
        {"name": "loss_below_0_01_percent", "pass": loss_rate < thresholds.loss_max_rate, "actualRate": loss_rate, "thresholdRate": thresholds.loss_max_rate},
    ]
    return {"passed": all(gate["pass"] for gate in gates), "gates": gates, "measurement": measurement}
