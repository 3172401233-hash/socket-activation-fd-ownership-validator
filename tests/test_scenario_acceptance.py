import unittest

from socket_activation_fd_ownership.scenario import (
    run_canonical_incident,
    run_chaos_campaign,
    run_legacy_incident,
)


class ScenarioAcceptanceTests(unittest.TestCase):
    def test_canonical_incident_passes_all_gates(self) -> None:
        report = run_canonical_incident(seed=7)
        self.assertEqual(report["status"], "PASS", msg=str([g for g in report["gates"] if not g["pass"]]))
        self.assertEqual(report["auditViolations"], [])
        self.assertTrue(report["slo"]["passed"])
        self.assertGreaterEqual(report["slo"]["throughputRatio"], 0.85)
        self.assertLessEqual(report["slo"]["p99Ratio"], 1.10)
        self.assertLessEqual(report["timeline"]["rollbackRecoveryMs"], 2_000)
        self.assertTrue(all(store["withinLimits"] for store in report["memory"]["stores"]))

    def test_canonical_fingerprint_is_deterministic(self) -> None:
        first = run_canonical_incident(seed=42, slo_connections=4_000)
        second = run_canonical_incident(seed=42, slo_connections=4_000)
        self.assertEqual(first["fingerprint"], second["fingerprint"])
        self.assertTrue(first["passed"])

    def test_chaos_campaign_has_zero_violations(self) -> None:
        campaign = run_chaos_campaign(seeds=(7, 42), cases_per_seed=4)
        self.assertTrue(campaign["passed"])
        self.assertEqual(campaign["totalViolations"], 0)
        self.assertEqual(campaign["totalCases"], 8)

    def test_legacy_negative_control_reproduces_all_pathologies(self) -> None:
        report = run_legacy_incident()
        self.assertTrue(report["passed"])
        pathologies = report["reproducedPathologies"]
        self.assertGreaterEqual(pathologies["old_accept_after_stop"], 2)
        self.assertGreaterEqual(pathologies["wrong_endpoint_after_fd_reuse"], 1)
        self.assertGreaterEqual(pathologies["cross_tenant_misaccept"], 1)
        self.assertGreaterEqual(pathologies["rollback_dual_generation_accept"], 1)
        self.assertGreaterEqual(pathologies["control_misrouted_to_non_owner"], 2)
        self.assertGreaterEqual(pathologies["duplicate_queue_accept"], 1)


if __name__ == "__main__":
    unittest.main()
