"""Command line interface for the listener FD ownership validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .legacy import run_legacy_incident
from .metrics import deterministic_slo_report, evaluate_measurement
from .scenario import run_acceptance, run_canonical_incident, run_chaos_campaign, run_demo


def _parse_seeds(value: str) -> list[int]:
    return [int(part.strip()) for part in value.split(",") if part.strip()]


def _write_json(path: str | None, payload: dict[str, Any]) -> None:
    if path is None:
        print(json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=False))
        return
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {output}")


def _print_gate_summary(report: dict[str, Any]) -> None:
    summary = report.get("gateSummary", {})
    print(
        f"status={report['status']} gates={summary.get('passed', '?')}/"
        f"{summary.get('total', '?')} chaos={summary.get('chaosCases', '?')} "
        f"chaos_violations={summary.get('chaosViolations', '?')} legacy={summary.get('legacyPassed', '?')}"
    )
    if report.get("fingerprint"):
        print(f"fingerprint={report['fingerprint']}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="socket-activation-fd-ownership-validator",
        description="Deterministic listener generation/FD ownership acceptance validator.",
    )
    subparsers = parser.add_subparsers(dest="command")

    demo = subparsers.add_parser("demo", help="run the canonical incident")
    demo.add_argument("--seed", type=int, default=7)
    demo.add_argument("--output", default="artifacts/listener-demo-report.json")

    acceptance = subparsers.add_parser("acceptance", help="run seeds, chaos and SLO gates")
    acceptance.add_argument("--seeds", default="7,42,101,20261210")
    acceptance.add_argument("--chaos-cases", type=int, default=8)
    acceptance.add_argument("--connections", type=int, default=12_000)
    acceptance.add_argument("--output", default="artifacts/listener-acceptance.json")
    acceptance.add_argument("--strict", action="store_true", help="return non-zero on any failed gate")

    chaos = subparsers.add_parser("chaos", help="run randomized generation campaigns")
    chaos.add_argument("--seeds", default="7,42,101,20261210")
    chaos.add_argument("--cases", type=int, default=8)
    chaos.add_argument("--output", default="artifacts/listener-chaos-report.json")

    legacy = subparsers.add_parser("legacy", help="show the unsafe negative control")
    legacy.add_argument("--output", default=None)

    slo = subparsers.add_parser("slo", help="generate deterministic SLO report")
    slo.add_argument("--seed", type=int, default=7)
    slo.add_argument("--connections", type=int, default=12_000)
    slo.add_argument("--recovery-ms", type=int, default=40)
    slo.add_argument("--cutover-ms", type=int, default=8)
    slo.add_argument("--output", default="artifacts/listener-slo-report.json")

    check_slo = subparsers.add_parser("check-slo", help="evaluate a real measurement JSON file")
    check_slo.add_argument("--input", required=True)

    os_lab = subparsers.add_parser("os-lab", help="run real Linux socket/FD identity checks")
    os_lab.add_argument("--output", default="artifacts/listener-os-lab.json")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    if argv is None and len(sys.argv) == 1:
        argv = ["acceptance"]
    args = parser.parse_args(argv)

    if args.command == "demo":
        report = run_demo(seed=args.seed, output_path=args.output)
        print(f"canonical status={report['status']} fingerprint={report['fingerprint']}")
        return 0 if report["passed"] else 1

    if args.command == "acceptance":
        report = run_acceptance(
            args.output,
            seeds=_parse_seeds(args.seeds),
            chaos_cases=args.chaos_cases,
            connections=args.connections,
            strict=args.strict,
        )
        _print_gate_summary(report)
        return 0 if report["passed"] or not args.strict else 1

    if args.command == "chaos":
        report = run_chaos_campaign(seeds=_parse_seeds(args.seeds), cases_per_seed=args.cases)
        _write_json(args.output, report)
        print(f"chaos status={report['passed']} cases={report['totalCases']} violations={report['totalViolations']}")
        return 0 if report["passed"] else 1

    if args.command == "legacy":
        report = run_legacy_incident()
        _write_json(args.output, report)
        print(f"legacy reproduced={report['passed']}")
        return 0 if report["passed"] else 1

    if args.command == "slo":
        report = deterministic_slo_report(
            seed=args.seed,
            connections=args.connections,
            recovery_ms=args.recovery_ms,
            cutover_ms=args.cutover_ms,
        )
        _write_json(args.output, report)
        print(
            f"slo passed={report['passed']} throughputRatio={report['throughputRatio']} "
            f"p99Ratio={report['p99Ratio']}"
        )
        return 0 if report["passed"] else 1

    if args.command == "check-slo":
        measurement = json.loads(Path(args.input).read_text(encoding="utf-8"))
        report = evaluate_measurement(measurement)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["passed"] else 1

    if args.command == "os-lab":
        from .os_lab import run_os_socket_lab

        report = run_os_socket_lab()
        _write_json(args.output, report)
        print(f"os-lab passed={report['passed']} checks={len(report['checks'])}")
        return 0 if report["passed"] else 1

    parser.print_help()
    return 2
