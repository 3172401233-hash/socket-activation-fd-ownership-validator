import unittest

from socket_activation_fd_ownership.metrics import (
    deterministic_slo_report,
    evaluate_measurement,
    percentile,
)


class SloTests(unittest.TestCase):
    def test_percentile_interpolation(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)
        self.assertEqual(percentile([1, 2, 3, 4], 0), 1)
        self.assertEqual(percentile([1, 2, 3, 4], 100), 4)

    def test_deterministic_gates_match_task_contract(self) -> None:
        report = deterministic_slo_report(seed=20261210)
        self.assertTrue(report["passed"])
        self.assertGreaterEqual(report["throughputRatio"], 0.85)
        self.assertLessEqual(report["p99Ratio"], 1.10)
        self.assertLessEqual(report["gates"][0]["actualMs"], 2_000)

    def test_external_measurement_gate(self) -> None:
        good = evaluate_measurement(
            {
                "switch_ms": 120,
                "total_messages": 10_000,
                "lost_messages": 0,
                "baseline_throughput_rps": 10_000,
                "hardened_throughput_rps": 9_200,
                "baseline_p99_ms": 1.0,
                "hardened_p99_ms": 1.05,
            }
        )
        self.assertTrue(good["passed"])
        bad = evaluate_measurement(
            {
                "switch_ms": 2_500,
                "total_messages": 10_000,
                "lost_messages": 10,
                "baseline_throughput_rps": 10_000,
                "hardened_throughput_rps": 7_000,
                "baseline_p99_ms": 1.0,
                "hardened_p99_ms": 1.2,
            }
        )
        self.assertFalse(bad["passed"])


if __name__ == "__main__":
    unittest.main()
