import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from socket_activation_fd_ownership.cli import main


class CliTests(unittest.TestCase):
    def test_demo_command_writes_pass_report(self) -> None:
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "demo.json"
            code = main(["demo", "--seed", "7", "--output", str(output)])
            self.assertEqual(code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(report["status"], "PASS")

    def test_acceptance_strict_small_campaign(self) -> None:
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "acceptance.json"
            code = main(
                [
                    "acceptance",
                    "--seeds",
                    "7",
                    "--chaos-cases",
                    "1",
                    "--connections",
                    "4000",
                    "--output",
                    str(output),
                    "--strict",
                ]
            )
            self.assertEqual(code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])
            self.assertEqual(report["gateSummary"]["chaosCases"], 1)

    def test_legacy_and_os_lab_commands(self) -> None:
        self.assertEqual(main(["legacy"]), 0)
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "os-lab.json"
            self.assertEqual(main(["os-lab", "--output", str(output)]), 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["passed"])

    def test_check_slo_command(self) -> None:
        with TemporaryDirectory() as tmp:
            measurement = Path(tmp) / "slo.json"
            measurement.write_text(
                json.dumps(
                    {
                        "switch_ms": 80,
                        "total_messages": 1000,
                        "lost_messages": 0,
                        "baseline_throughput_rps": 1000,
                        "hardened_throughput_rps": 950,
                        "baseline_p99_ms": 1.0,
                        "hardened_p99_ms": 1.08,
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(main(["check-slo", "--input", str(measurement)]), 0)


if __name__ == "__main__":
    unittest.main()
