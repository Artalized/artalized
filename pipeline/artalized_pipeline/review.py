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

"""On-demand pipeline tree review (REQ-PIPELINE-013).

Walks the full pipeline tree from a root YAML, resolves nested pipeline and node
references, and emits a canonical structured report of findings. Each finding
carries a :class:`Severity` so consumers (CLI, UI, validation nodes in other
pipelines) can gate or filter as they see fit. The reviewer never modifies any
pipeline file -- it only reads.

This module is invoked explicitly via the ``artalized-engine review`` CLI subcommand.
The pipeline engine (``engine.py``) does not reference it; lazy mid-run
discovery remains the engine's runtime contract per the
`Fail Fast at Startup` exception documented in REQ-PIPELINE-013.
"""

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

from .engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from .models import NodeType, PipelineConfig
from .pack_resolution import (
    describe_pipeline_reference_search,
    resolve_pipeline_reference,
)

# Depth at which deeply-nested pipelines emit a non-fatal performance hint.
# Chosen to match the typical hand-authored pipeline depth (root + two
# nesting levels) before the maintenance cost of deeper indirection
# starts outweighing the modularity benefit.
_PERFORMANCE_HINT_DEPTH_THRESHOLD = 4


class Severity(str, Enum):
    """Finding severity levels.

    ``FATAL`` denotes a structural problem that would prevent execution
    (missing files, broken references, context resolution failures, cycle
    candidates). ``WARNING`` and ``INFO`` denote non-fatal observations
    (style, naming conventions, performance hints) that consumers may
    surface or filter at their discretion.
    """

    FATAL = "fatal"
    WARNING = "warning"
    INFO = "info"


@dataclass
class Finding:
    """One observation produced by the reviewer.

    ``path`` is the nested location from the root pipeline to the offending
    element using ``parent > child > grandchild`` notation. ``node_id`` is
    populated when the finding refers to a specific node within a pipeline.
    """

    severity: Severity
    category: str
    message: str
    path: str
    node_id: str | None = None

    def to_dict(self) -> dict:
        return {
            "severity": self.severity.value,
            "category": self.category,
            "message": self.message,
            "path": self.path,
            "node_id": self.node_id,
        }


@dataclass
class Report:
    """Result of a full pipeline tree review.

    ``pipelines_visited`` records the resolved path of every pipeline file the
    reviewer parsed, in traversal order. ``findings`` is the list of findings
    collected across the whole tree.
    """

    root_pipeline: str
    findings: list[Finding] = field(default_factory=list)
    pipelines_visited: list[str] = field(default_factory=list)

    @property
    def fatal_count(self) -> int:
        return sum(1 for f in self.findings if f.severity == Severity.FATAL)

    @property
    def warning_count(self) -> int:
        return sum(1 for f in self.findings if f.severity == Severity.WARNING)

    @property
    def info_count(self) -> int:
        return sum(1 for f in self.findings if f.severity == Severity.INFO)

    def add(
        self,
        severity: Severity,
        category: str,
        message: str,
        path: str,
        node_id: str | None = None,
    ) -> None:
        self.findings.append(
            Finding(
                severity=severity,
                category=category,
                message=message,
                path=path,
                node_id=node_id,
            )
        )

    def to_dict(self) -> dict:
        return {
            "root_pipeline": self.root_pipeline,
            "pipelines_visited": list(self.pipelines_visited),
            "findings": [f.to_dict() for f in self.findings],
            "summary": {
                "total": len(self.findings),
                "fatal": self.fatal_count,
                "warning": self.warning_count,
                "info": self.info_count,
            },
        }


def review_pipeline_tree(workspace_root: Path, pipeline_path: Path) -> Report:
    """Traverse the full pipeline tree from ``pipeline_path`` and collect findings.

    The reviewer descends into every nested ``pipeline`` node, resolving
    references through the same shared pack-layer resolver the engine uses
    (:func:`pack_resolution.resolve_pipeline_reference`), so a bare reference
    and a pack-qualified ``<pack>:<id>`` reference both resolve here exactly
    as they do at pipeline startup.
    Cycles are reported as fatal findings rather than raised as exceptions:
    the goal is to surface every issue in one pass.

    Args:
        workspace_root: Root of the target workspace (contains ``.artalized/``).
        pipeline_path: Path to the root pipeline YAML.

    Returns:
        A :class:`Report` containing every finding collected during traversal.
        The returned report is always well-formed even when the root pipeline
        itself cannot be parsed.
    """
    report = Report(root_pipeline=str(pipeline_path))
    visited_paths: set[Path] = set()
    _review_pipeline(
        workspace_root=workspace_root,
        pipeline_path=pipeline_path,
        path_segments=[pipeline_path.stem],
        visiting=frozenset(),
        report=report,
        visited_paths=visited_paths,
    )
    return report


def _review_pipeline(
    workspace_root: Path,
    pipeline_path: Path,
    path_segments: list[str],
    visiting: frozenset[Path],
    report: Report,
    visited_paths: set[Path],
) -> None:
    nested_path = " > ".join(path_segments)

    if not pipeline_path.is_file():
        report.add(
            Severity.FATAL,
            "missing-file",
            f"Pipeline file not found: {pipeline_path}",
            nested_path,
        )
        return

    resolved = pipeline_path.resolve()

    if resolved in visiting:
        report.add(
            Severity.FATAL,
            "cycle",
            f"Pipeline cycle detected — '{pipeline_path.stem}' is already in the execution chain",
            nested_path,
        )
        return

    if resolved in visited_paths:
        # Same nested pipeline reached via a different parent. The first visit
        # already emitted findings for its content; revisiting would duplicate
        # them. Continue traversal of the parent, but do not re-validate.
        return
    visited_paths.add(resolved)
    report.pipelines_visited.append(str(pipeline_path))

    _check_context_file_resolution(pipeline_path, nested_path, report)

    config = _try_load_config(workspace_root, pipeline_path, nested_path, report)
    if config is None:
        return

    _collect_validation_findings(workspace_root, pipeline_path, nested_path, report)
    _collect_non_fatal_observations(config, pipeline_path, path_segments, nested_path, report)

    new_visiting = visiting | {resolved}
    for node in config.nodes:
        if node.type == NodeType.PIPELINE and node.pipeline_node_config:
            _descend_into_nested(
                workspace_root=workspace_root,
                parent_node=node,
                path_segments=path_segments,
                visiting=new_visiting,
                report=report,
                visited_paths=visited_paths,
            )


def _check_context_file_resolution(
    pipeline_path: Path,
    nested_path: str,
    report: Report,
) -> None:
    """Surface a fatal finding when the sibling context file cannot be read.

    Mirrors :func:`engine._load_pipeline_context` but never raises: a context
    file that exists yet is unreadable becomes a structured finding instead of
    halting traversal of sibling pipelines.
    """
    context_path = pipeline_path.parent / f"{pipeline_path.stem}.context.md"
    if not context_path.exists():
        return
    try:
        context_path.read_text(encoding="utf-8")
    except OSError as exc:
        report.add(
            Severity.FATAL,
            "context-resolution",
            f"Context file '{context_path}' exists but is unreadable: {exc}",
            nested_path,
        )


def _try_load_config(
    workspace_root: Path,
    pipeline_path: Path,
    nested_path: str,
    report: Report,
) -> PipelineConfig | None:
    try:
        return load_pipeline_config(pipeline_path, workspace_root=workspace_root)
    except PipelineStartupError as exc:
        for line in _split_collected_errors(str(exc)):
            report.add(Severity.FATAL, "parse-error", line, nested_path)
        return None
    except (OSError, ValueError) as exc:
        report.add(Severity.FATAL, "parse-error", str(exc), nested_path)
        return None


def _collect_validation_findings(
    workspace_root: Path,
    pipeline_path: Path,
    nested_path: str,
    report: Report,
) -> None:
    """Run engine startup validation; convert raised errors into fatal findings.

    ``validate_pipeline_startup`` collects every per-node validation error then
    raises a single :class:`PipelineStartupError` whose message lists each
    error on its own indented line. The reviewer splits that message back into
    individual findings so consumers can surface them one-by-one.
    """
    try:
        validate_pipeline_startup(workspace_root, pipeline_path)
    except PipelineStartupError as exc:
        for line in _split_collected_errors(str(exc)):
            if _is_nested_pipeline_traversal_error(line):
                # The descent emits these with the proper nested path and
                # node_id; suppress the engine's parent-level duplicate.
                continue
            category = _categorise_validation_error(line)
            report.add(Severity.FATAL, category, line, nested_path)


def _is_nested_pipeline_traversal_error(message: str) -> bool:
    """Detect engine errors that the review's own descent already reports."""
    lowered = message.lower()
    if "nested pipeline" in lowered:
        return True
    if "is already in the execution chain" in lowered:
        return True
    return False


def _split_collected_errors(message: str) -> list[str]:
    """Split engine error messages back into the individual collected items.

    Engine errors use the ``Pipeline cannot start — <header>:\\n  - <item>`` format.
    Each ``  - `` prefixed line is one collected error. Falls back to the whole
    message when the bullet structure is absent.
    """
    bullets: list[str] = []
    for raw_line in message.splitlines():
        stripped = raw_line.strip()
        if stripped.startswith("- "):
            bullets.append(stripped[2:].strip())
    if bullets:
        return bullets
    return [message.strip()]


def _categorise_validation_error(message: str) -> str:
    """Map an engine validation error string to a finding category.

    The categorisation is deliberately keyword-based to keep the mapping
    decoupled from the exact error wording in :mod:`engine`. Unknown messages
    fall through to ``"validation"``.
    """
    lowered = message.lower()
    if "cycle" in lowered:
        return "cycle"
    if "not found" in lowered and "nested pipeline" in lowered:
        return "broken-reference"
    if "references unknown node" in lowered:
        return "broken-reference"
    if "context file" in lowered:
        return "context-resolution"
    return "validation"


def _collect_non_fatal_observations(
    config: PipelineConfig,
    pipeline_path: Path,
    path_segments: list[str],
    nested_path: str,
    report: Report,
) -> None:
    _check_pipeline_id_matches_filename(config, pipeline_path, nested_path, report)
    _check_nesting_depth(path_segments, nested_path, report)


def _check_pipeline_id_matches_filename(
    config: PipelineConfig,
    pipeline_path: Path,
    nested_path: str,
    report: Report,
) -> None:
    if config.id != pipeline_path.stem:
        report.add(
            Severity.WARNING,
            "naming",
            f"Pipeline id '{config.id}' does not match filename stem '{pipeline_path.stem}'",
            nested_path,
        )


def _check_nesting_depth(
    path_segments: list[str],
    nested_path: str,
    report: Report,
) -> None:
    if len(path_segments) >= _PERFORMANCE_HINT_DEPTH_THRESHOLD:
        report.add(
            Severity.INFO,
            "performance",
            (
                f"Pipeline nesting depth {len(path_segments)} is at or beyond "
                f"the recommended threshold ({_PERFORMANCE_HINT_DEPTH_THRESHOLD}); "
                f"consider flattening the hierarchy"
            ),
            nested_path,
        )


def _descend_into_nested(
    workspace_root: Path,
    parent_node,
    path_segments: list[str],
    visiting: frozenset[Path],
    report: Report,
    visited_paths: set[Path],
) -> None:
    cfg = parent_node.pipeline_node_config
    name = cfg.name
    new_segments = path_segments + [name]
    nested_path_str = " > ".join(new_segments)
    resolution = resolve_pipeline_reference(workspace_root, name)
    nested_path_resolved = None if resolution is None else resolution.path
    if nested_path_resolved is None:
        report.add(
            Severity.FATAL,
            "broken-reference",
            (
                f"Nested pipeline '{name}' not found; "
                f"{describe_pipeline_reference_search(workspace_root, name)}"
            ),
            nested_path_str,
            node_id=parent_node.id,
        )
        return
    _review_pipeline(
        workspace_root=workspace_root,
        pipeline_path=nested_path_resolved,
        path_segments=new_segments,
        visiting=visiting,
        report=report,
        visited_paths=visited_paths,
    )


def render_human_readable(report: Report) -> str:
    """Format the report for terminal display.

    The output groups findings by severity (fatal first), labels each with its
    nested path, and prints the per-severity summary. Empty reports render as
    a short success line.
    """
    lines: list[str] = []
    lines.append(f"Pipeline review: {report.root_pipeline}")
    lines.append(f"Pipelines visited: {len(report.pipelines_visited)}")
    if not report.findings:
        lines.append("No findings.")
        return "\n".join(lines)

    by_severity: dict[Severity, list[Finding]] = {
        Severity.FATAL: [],
        Severity.WARNING: [],
        Severity.INFO: [],
    }
    for finding in report.findings:
        by_severity[finding.severity].append(finding)

    severity_titles = {
        Severity.FATAL: "Fatal",
        Severity.WARNING: "Warnings",
        Severity.INFO: "Info",
    }
    for severity, title in severity_titles.items():
        bucket = by_severity[severity]
        if not bucket:
            continue
        lines.append("")
        lines.append(f"{title} ({len(bucket)}):")
        for finding in bucket:
            node_suffix = f" [node: {finding.node_id}]" if finding.node_id else ""
            lines.append(f"  [{finding.category}] {finding.path}{node_suffix}")
            lines.append(f"      {finding.message}")

    lines.append("")
    lines.append(
        f"Summary: {report.fatal_count} fatal, "
        f"{report.warning_count} warning, "
        f"{report.info_count} info"
    )
    return "\n".join(lines)
