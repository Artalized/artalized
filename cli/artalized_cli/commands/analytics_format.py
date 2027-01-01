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

"""Shared formatting and rendering for the node analytics commands (REQ-UI-112).

``node-history --stats`` / ``--compare`` print the aggregate blocks and ``pipeline-audit``
prints a per-node table; the table, number and percent formatters and the stats and compare
renderers live here so no command depends on another.
"""

from __future__ import annotations

from collections.abc import Sequence

TOKEN_KINDS = ("input", "output", "cache_creation", "cache_read", "thinking", "total")
STATUS_NAMES = ("completed", "failed", "cancelled", "skipped", "other")

# Compare metrics in display order: (label, path into the aggregates / delta map, formatter kind)
COMPARE_METRICS: tuple[tuple[str, str, str], ...] = (
    ("failure_rate", "failure_rate", "percent"),
    ("duration_p50_s", "duration_seconds.p50", "number"),
    ("duration_p95_s", "duration_seconds.p95", "number"),
    ("duration_max_s", "duration_seconds.max", "number"),
    *((f"tokens_{kind}_mean", f"tokens.{kind}.mean", "number") for kind in TOKEN_KINDS),
    ("cost_mean", "cost.mean", "number"),
    ("retry_rate", "retry_rate", "percent"),
    ("watchdog_recovery_rate", "watchdog_recovery_rate", "percent"),
)


def cell(value: object) -> str:
    return "-" if value is None else str(value)


def format_table(header: tuple[str, ...], rows: Sequence[tuple[str, ...]]) -> list[str]:
    widths = [max(len(str(row[i])) for row in [header, *rows]) for i in range(len(header))]
    return [
        "  ".join(str(cell).ljust(width) for cell, width in zip(row, widths)).rstrip()
        for row in [header, *rows]
    ]


def percent(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, (int, float)):
        return f"{value * 100:.2f}%"
    return str(value)


def number(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.4f}".rstrip("0").rstrip(".")
    return str(value)


def signed_number(value: object) -> str:
    if value is None:
        return "-"
    text = number(value)
    return text if text.startswith("-") else f"+{text}"


def signed_percent(value: object) -> str:
    if value is None:
        return "-"
    text = percent(value)
    return text if text.startswith("-") else f"+{text}"


def lookup(mapping: dict | None, path: str) -> object:
    """Follow a dotted path through nested dicts; any missing step yields ``None``."""
    current: object = mapping
    for key in path.split("."):
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def stats_lines(response: dict) -> list[str]:
    aggregates = response.get("aggregates") or {}
    duration = aggregates.get("duration_seconds") or {}
    cost = aggregates.get("cost") or {}
    status_counts = aggregates.get("status_counts") or {}
    rows: list[tuple[str, str]] = [
        ("executions", cell(aggregates.get("execution_count"))),
        *((f"status_{name}", cell(status_counts.get(name))) for name in STATUS_NAMES),
        ("failure_rate", percent(aggregates.get("failure_rate"))),
        ("duration_p50_s", number(duration.get("p50"))),
        ("duration_p95_s", number(duration.get("p95"))),
        ("duration_max_s", number(duration.get("max"))),
    ]
    for kind in TOKEN_KINDS:
        usage = (aggregates.get("tokens") or {}).get(kind) or {}
        rows.append((f"tokens_{kind}_mean", number(usage.get("mean"))))
        rows.append((f"tokens_{kind}_total", number(usage.get("total"))))
        rows.append((f"tokens_{kind}_reported", number(usage.get("reported_count"))))
    if cost.get("reported_count"):
        rows.append(("cost_total", number(cost.get("total"))))
        rows.append(("cost_mean", number(cost.get("mean"))))
    else:
        rows.append(("cost", "not reported"))
    rows.extend(
        [
            ("retry_rate", percent(aggregates.get("retry_rate"))),
            ("watchdog_recovery_rate", percent(aggregates.get("watchdog_recovery_rate"))),
            ("watchdog_recoveries", cell(aggregates.get("watchdog_recoveries"))),
        ]
    )
    return format_table(("metric", "value"), rows)


def compare_lines(
    response: dict, *, sides: tuple[str, str] = ("A", "B"), missing: str = "-"
) -> list[str]:
    """The metrics of two definitions; ``missing`` stands for a figure a side did not report."""
    side_a = (response.get("a") or {}).get("aggregates") or {}
    side_b = (response.get("b") or {}).get("aggregates") or {}
    delta = response.get("delta")
    rows: list[tuple[str, str, str, str, str]] = [
        (
            "executions",
            cell(side_a.get("execution_count")),
            cell(side_b.get("execution_count")),
            "",
            "",
        )
    ]
    for label, path, kind in COMPARE_METRICS:
        render = percent if kind == "percent" else number
        render_delta = signed_percent if kind == "percent" else signed_number
        entry = (delta or {}).get(path) or {}
        value_a, value_b = lookup(side_a, path), lookup(side_b, path)
        rows.append(
            (
                label,
                missing if value_a is None else render(value_a),
                missing if value_b is None else render(value_b),
                render_delta(entry.get("absolute")) if delta is not None else "",
                signed_percent(entry.get("relative")) if delta is not None else "",
            )
        )
    lines = format_table(("metric", *sides, "delta", "relative"), rows)
    if delta is None:
        lines.append(f"no delta: {cell(response.get('reason'))}")
    return lines
