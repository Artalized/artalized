#!/usr/bin/env python3
# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Single owner of the test-coverage flow (REQ-CI-003).

Subcommands:
  run <component>   run one component's pytest suite under coverage
  report            combine the collected data files, print the Markdown summary and
                    gate the combined line-coverage total against coverage-threshold.json
  (no subcommand)   run all four components, then report

CI and local runs share this one script so they cannot drift.

Exit codes of `report`: 0 at or above the floor, 1 below it, 2 on a missing or malformed
threshold file or missing coverage data (fail closed).
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_THRESHOLD_FILE = REPO_ROOT / "coverage-threshold.json"
DEFAULT_DATA_DIR = REPO_ROOT / ".coverage-data"
# The uv project whose environment provides the `coverage` tool for combine/json. It is fixed
# to this repository, independent of the directory the combine step runs in.
COVERAGE_TOOL_PROJECT = REPO_ROOT / "mock"
COMPONENT_PACKAGES = {
    "pipeline": "artalized_pipeline",
    "server": "artalized_server",
    "cli": "artalized_cli",
    "mock": "artalized_mock",
}
# The live-LLM suite is excluded from the baseline, mirroring ci.yml.
COMPONENT_PYTEST_ARGS = {
    "server": ["--ignore=tests/integration/test_mcp_e2e.py"],
}
EXIT_PASS = 0
EXIT_BELOW_THRESHOLD = 1
EXIT_CONFIG_ERROR = 2


class GateConfigError(Exception):
    """Threshold file or coverage data is missing or malformed."""


def load_threshold(threshold_file: Path) -> dict:
    """Parse the threshold file, failing closed on anything unusable."""
    try:
        threshold = json.loads(Path(threshold_file).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise GateConfigError(f"cannot read threshold file {threshold_file}: {error}") from error
    fail_under = threshold.get("fail_under") if isinstance(threshold, dict) else None
    if isinstance(fail_under, bool) or not isinstance(fail_under, (int, float)):
        raise GateConfigError(f"{threshold_file}: 'fail_under' must be a number")
    if not 0 <= fail_under <= 100:
        raise GateConfigError(f"{threshold_file}: 'fail_under' must be within 0..100")
    return threshold


def percent(covered: int, statements: int) -> float:
    """Line coverage percentage; an empty component counts as fully covered."""
    return 100.0 if statements == 0 else covered * 100.0 / statements


def aggregate(coverage_json: dict, components: list) -> dict:
    """Group coverage's own line counts by component and take its reported totals."""
    breakdown = {name: {"statements": 0, "covered": 0} for name in components}
    for file_path, file_data in coverage_json.get("files", {}).items():
        parts = Path(file_path).parts
        if parts and parts[0] in breakdown:
            summary = file_data["summary"]
            breakdown[parts[0]]["statements"] += summary["num_statements"]
            breakdown[parts[0]]["covered"] += summary["covered_lines"]
    totals = coverage_json["totals"]
    return {
        "components": breakdown,
        "statements": totals["num_statements"],
        "covered": totals["covered_lines"],
    }


def evaluate(aggregated: dict, fail_under: float) -> tuple:
    """Return (total percentage rounded to 2 decimals, passed)."""
    total_percent = round(percent(aggregated["covered"], aggregated["statements"]), 2)
    return total_percent, total_percent >= fail_under


def render_markdown(aggregated: dict, fail_under: float) -> str:
    """Summary table (per component + total) and the threshold verdict line."""
    total_percent, passed = evaluate(aggregated, fail_under)
    lines = [
        "### Test coverage",
        "",
        "| Component | Statements | Covered | % |",
        "| --- | ---: | ---: | ---: |",
    ]
    for name, counts in aggregated["components"].items():
        component_percent = percent(counts["covered"], counts["statements"])
        lines.append(f"| {name} | {counts['statements']} | {counts['covered']} | {component_percent:.2f}% |")
    lines.append(
        f"| **Total** | **{aggregated['statements']}** | **{aggregated['covered']}** | **{total_percent:.2f}%** |"
    )
    lines.append("")
    lines.append(f"Threshold: {fail_under}% (coverage-threshold.json) -- {'PASS' if passed else 'FAIL'}")
    return "\n".join(lines) + "\n"


def run_component(component: str, data_dir: Path) -> int:
    """Run one component's suite under coverage; return pytest's exit code."""
    data_dir.mkdir(parents=True, exist_ok=True)
    command = [
        "uv", "run", "coverage", "run",
        f"--data-file={data_dir / ('.coverage.' + component)}",
        f"--source={COMPONENT_PACKAGES[component]}",
        "-m", "pytest", *COMPONENT_PYTEST_ARGS.get(component, []),
    ]
    return subprocess.run(command, cwd=REPO_ROOT / component).returncode


def collect_coverage_json(data_dir: Path) -> dict:
    """Combine the per-component data files and export one coverage JSON document."""
    data_files = sorted(Path(data_dir).glob(".coverage.*"))
    if not data_files:
        raise GateConfigError(f"no coverage data files in {data_dir}")
    with tempfile.TemporaryDirectory() as scratch:
        combined = Path(scratch) / ".coverage"
        json_path = Path(scratch) / "coverage.json"
        coverage = ["uv", "run", "--project", str(COVERAGE_TOOL_PROJECT), "coverage"]
        steps = [
            [*coverage, "combine", "--keep", f"--data-file={combined}", *map(str, data_files)],
            [*coverage, "json", f"--data-file={combined}", "-o", str(json_path)],
        ]
        for step in steps:
            result = subprocess.run(step, cwd=REPO_ROOT, capture_output=True, text=True)
            if result.returncode != 0:
                raise GateConfigError(f"coverage {step[5]} failed: {result.stderr.strip() or result.stdout.strip()}")
        return json.loads(json_path.read_text(encoding="utf-8"))


def report(data_dir: Path, summary_file, threshold_file: Path) -> int:
    """Print the summary, optionally append it to a file, and return the gate exit code."""
    try:
        threshold = load_threshold(threshold_file)
        components = threshold.get("components") or list(COMPONENT_PACKAGES)
        aggregated = aggregate(collect_coverage_json(data_dir), components)
    except GateConfigError as error:
        print(f"coverage gate error: {error}", file=sys.stderr)
        return EXIT_CONFIG_ERROR
    markdown = render_markdown(aggregated, threshold["fail_under"])
    print(markdown, end="")
    if summary_file:
        with open(summary_file, "a", encoding="utf-8") as handle:
            handle.write(markdown)
    _, passed = evaluate(aggregated, threshold["fail_under"])
    return EXIT_PASS if passed else EXIT_BELOW_THRESHOLD


def add_common_options(parser: argparse.ArgumentParser, inherit: bool) -> None:
    """Options valid before or after the subcommand; subparsers must not reset the defaults."""
    default = argparse.SUPPRESS if inherit else None
    parser.add_argument("--threshold-file", type=Path, default=default or DEFAULT_THRESHOLD_FILE)
    parser.add_argument("--data-dir", type=Path, default=default or DEFAULT_DATA_DIR)
    parser.add_argument("--summary", type=Path, default=default)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_options(parser, inherit=False)
    subparsers = parser.add_subparsers(dest="command")
    run_parser = subparsers.add_parser("run", help="run one component under coverage")
    run_parser.add_argument("component", choices=list(COMPONENT_PACKAGES))
    add_common_options(run_parser, inherit=True)
    add_common_options(subparsers.add_parser("report", help="combine, summarise and gate"), inherit=True)
    return parser


def main(argv=None) -> int:
    arguments = build_parser().parse_args(argv)
    if arguments.command == "run":
        return run_component(arguments.component, arguments.data_dir)
    if arguments.command is None:
        for component in COMPONENT_PACKAGES:
            exit_code = run_component(component, arguments.data_dir)
            if exit_code != 0:
                return exit_code
    return report(arguments.data_dir, arguments.summary, arguments.threshold_file)


if __name__ == "__main__":
    sys.exit(main())
