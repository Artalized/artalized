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

"""Findings file: the pipeline improver's cross-session memory.

The findings file lives next to the target pipeline and is keyed by
``pipeline.id`` (the file name, not the path, so a moved pipeline keeps its
history) and, within that, by a content hash of the target so an edited
target starts a fresh section while the old history is retained rather than
overwritten.

Content-hash choice (v1): the hash is computed over the pipeline YAML bytes
alone, mirroring ``dag_snapshot_id`` in ``pipeline/artalized_pipeline/cli.py``
(``hashlib.sha256(pipeline_path.read_bytes())``). Extending the hash to cover
every node-bundle file the pipeline resolves inside its own pack directory
would give a more precise "did the target actually change" signal, but
resolving which bundle files a given pipeline YAML pulls in is non-trivial
(it depends on each node's ``contract``/binding resolution) and is deferred;
YAML-bytes-only is accepted here as the pragmatic v1 choice.

Stdlib + PyYAML only, importable standalone the same way as
``improver_exercises.py`` (see that module's docstring for the import pattern).
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

_SCHEMA_VERSION = 1

# The reason a skipped re-proposal of an already-reverted hypothesis is
# recorded with. Records written before the ``measured`` field existed are
# recognised as unmeasured echoes by this reason alone (bug-025).
_ALREADY_REVERTED_REASON = "already reverted in an earlier session"


def content_hash(pipeline_path: str | Path) -> str:
    """Return the ``sha256:<hex>`` content hash identifying a target's current version."""
    digest = hashlib.sha256(Path(pipeline_path).read_bytes()).hexdigest()
    return f"sha256:{digest}"


def findings_path(pipeline_path: str | Path) -> Path:
    """Return the findings file path for a target: ``<dir>/<pipeline.id>.findings.yaml``."""
    pipeline_path = Path(pipeline_path)
    doc = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
    pipeline_id = doc["pipeline"]["id"]
    return pipeline_path.parent / f"{pipeline_id}.findings.yaml"


def pack_findings_path(workspace: str | Path, pack: str, pipeline_id: str) -> Path:
    """Return the findings file path for a pack-owned target, outside the installed pack.

    A pack target's pipeline lives in an installed pack copy the improver never
    writes to, so its memory is kept under the workspace:
    ``<workspace>/.artalized/improver/findings/<pack>/<pipeline_id>.findings.yaml``.
    The directory is named ``improver`` so measured scratch repositories do not
    pick it up.
    """
    directory = Path(workspace) / ".artalized" / "improver" / "findings" / pack
    directory.mkdir(parents=True, exist_ok=True)
    return directory / f"{pipeline_id}.findings.yaml"


def _empty_doc(pipeline_id: str) -> dict[str, Any]:
    return {
        "version": _SCHEMA_VERSION,
        "pipeline_id": pipeline_id,
        "targets": {},
    }


def load(path: str | Path) -> dict[str, Any]:
    """Load a findings file, or return a fresh empty document if it does not exist yet."""
    path = Path(path)
    if not path.is_file():
        # Derive pipeline_id from the file's own naming convention (<id>.findings.yaml).
        pipeline_id = path.name.removesuffix(".findings.yaml")
        return _empty_doc(pipeline_id)
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    return doc if doc is not None else _empty_doc(path.name.removesuffix(".findings.yaml"))


def save(path: str | Path, doc: dict[str, Any]) -> None:
    """Atomically write ``doc`` to ``path`` via a same-directory temp file + ``os.replace``."""
    path = Path(path)
    tmp_path = path.with_name(f".{path.name}.tmp")
    try:
        tmp_path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        os.replace(tmp_path, path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()


def _target(doc: dict[str, Any], target_hash: str) -> dict[str, Any]:
    targets = doc.setdefault("targets", {})
    return targets.setdefault(target_hash, {"baselines": [], "hypotheses": [], "sessions": [], "inventory": None})


def reverted_signatures(doc: dict[str, Any], reference_hash: str) -> set[str]:
    """Return the signatures genuinely reverted against the variant whose content hash is ``reference_hash``."""
    return {record["signature"] for record in _reverted_records(doc, reference_hash)}


def reverted_summaries(doc: dict[str, Any], reference_hash: str) -> list[str]:
    """Return the sorted change summaries genuinely reverted against ``reference_hash``."""
    return sorted({record.get("change_summary", "") for record in _reverted_records(doc, reference_hash)})


def _reverted_records(doc: dict[str, Any], reference_hash: str) -> list[dict[str, Any]]:
    """Every ``reverted`` hypothesis record measured against exactly ``reference_hash``.

    A verdict belongs to the content of the variant it was measured against --
    the session's reference (the original target, or the previous kept
    variant) -- not to the session-start target hash its section is filed
    under (bug-025). Keying on the section alone let a hypothesis that was
    kept and then redundantly re-tried against the *improved* variant read as
    reverted for the original content, so every later session skipped the
    valid fix forever. Every section is scanned, so a revert measured against
    a variant that later became a target's real content (an approved session)
    still applies to a session starting from that content.
    """
    records: list[dict[str, Any]] = []
    for section_hash, target in doc.get("targets", {}).items():
        sessions_with_a_keep: set[str] = set()
        for record in target.get("hypotheses", []):
            measured_against = _measured_against(record, section_hash, sessions_with_a_keep)
            if record.get("verdict") == "kept":
                sessions_with_a_keep.add(record.get("session", ""))
            elif (
                record.get("verdict") == "reverted"
                and _was_measured(record)
                and measured_against == reference_hash
            ):
                records.append(record)
    return records


def _was_measured(record: dict[str, Any]) -> bool:
    """Whether a record is a real measurement, not an echo of an earlier revert.

    A skipped re-proposal is recorded as ``reverted`` too, but it measured
    nothing: counting it as a revert of its own would let one revert
    re-assert itself against whatever content the skipping session started
    from, however that revert was originally keyed (bug-025).
    """
    if "measured" in record:
        return bool(record["measured"])
    return record.get("reason") != _ALREADY_REVERTED_REASON


def _measured_against(
    record: dict[str, Any], section_hash: str, sessions_with_a_keep: set[str]
) -> str | None:
    """The content hash a hypothesis was measured against, or None when it cannot be known.

    Records written before ``reference_hash`` existed carry no such field: the
    session-start target (the section hash) was their reference only until
    that session kept something, after which the reference is unknown and the
    record is ignored rather than guessed.
    """
    if "reference_hash" in record:
        return record["reference_hash"]
    if record.get("session", "") in sessions_with_a_keep:
        return None
    return section_hash


def hypothesis_signature(category: str, change_summary: str, diff_text: str) -> str:
    """Return a stable signature identifying a proposed change.

    Whitespace in ``change_summary`` and ``diff_text`` is normalized (collapsed and
    stripped) before hashing, so a semantically identical proposal reproduced with
    different incidental whitespace hashes equal.
    """
    normalized_summary = re.sub(r"\s+", " ", change_summary).strip()
    normalized_diff = re.sub(r"\s+", " ", diff_text).strip()
    payload = f"{category}\n{normalized_summary}\n{normalized_diff}".encode("utf-8")
    return f"sha256:{hashlib.sha256(payload).hexdigest()}"


def record_hypothesis(
    doc: dict[str, Any],
    target_hash: str,
    *,
    hypothesis_id: str,
    iteration: int,
    category: str,
    change_summary: str,
    signature: str,
    reference_hash: str,
    before: list[dict[str, Any]],
    after: list[dict[str, Any]],
    verdict: str,
    reason: str,
    session: str,
    measured: bool = True,
    guards: dict[str, Any] | None = None,
    evaluation: dict[str, Any] | None = None,
    harness_fallback: dict[str, Any] | None = None,
    rationale: str = "",
    variant_hash: str = "",
) -> None:
    """Append a hypothesis record to the target's history.

    ``rationale`` is the reason the propose agent gave for the change; it is stored only when the agent gave one,
    so a backport handler can quote why a tier was chosen.

    ``reference_hash`` is the content hash of the variant this hypothesis was
    measured against (see ``_reverted_records``); ``variant_hash`` is the content
    hash of the measured variant itself, so a reader can tell whether the figures
    belong to a given pipeline file; ``measured`` is False for a
    skipped re-proposal that recorded a known revert without remeasuring it.
    ``harness_fallback`` (iteration, target nodes, the engine's refusal text) is
    set when the touched-nodes harness was refused and the whole target was
    measured instead, so the record's scope is never read as a harness figure.
    """
    target = _target(doc, target_hash)
    record = {
        "id": hypothesis_id,
        "iteration": iteration,
        "category": category,
        "change_summary": change_summary,
        "signature": signature,
        "reference_hash": reference_hash,
        "before": before,
        "after": after,
        "verdict": verdict,
        "reason": reason,
        "session": session,
        "measured": measured,
        "guards": guards or {},
        "evaluation": evaluation,
    }
    if harness_fallback is not None:
        record["harness_fallback"] = harness_fallback
    if rationale:
        record["rationale"] = rationale
    if variant_hash:
        record["variant_hash"] = variant_hash
    target["hypotheses"].append(record)


def cached_baseline(
    doc: dict[str, Any],
    target_hash: str,
    baseline_hash: str,
    exercises_hash: str,
    runs_per_variant: int,
    binding_profile: str = "",
) -> list[dict[str, Any]] | None:
    """Return cached baseline runs for an exact (baseline hash, exercises hash, N, profile) match, or None.

    Keyed by ``baseline_hash`` -- the content hash of the pipeline actually
    *measured* for the baseline (``baseline_pipeline_path``, which may differ
    from ``target_hash`` when the ``baseline_pipeline`` input names a
    separate pipeline) -- rather than by ``target_hash`` alone (bug-007):
    editing the baseline pipeline, or switching ``baseline_pipeline`` between
    blank and a different id, must invalidate the cache even when the target
    itself is unchanged.

    There is no real "served model tier" signal available at lookup time
    (no tier input exists on this pipeline yet, and the previous
    ``model_tier="default"`` value was a binding profile name, not a tier),
    so tier invalidation is deferred until such an input exists; this is a
    documented v1 scoping choice, not an oversight.

    The binding profile the baseline was measured on is part of the key: a
    baseline measured on scripted mocks must never stand in for a session that
    measures the target on its real binding. A record that predates the key
    was measured on the target's declared profile, so it matches only a blank
    profile.
    """
    target = doc.get("targets", {}).get(target_hash)
    if target is None:
        return None
    for baseline in target.get("baselines", []):
        if any(run.get("trace") is None for run in baseline.get("runs") or []):
            continue  # predates trace capture: re-measure rather than build an unconfirmed inventory
        if (
            baseline.get("baseline_hash") == baseline_hash
            and baseline.get("exercises_hash") == exercises_hash
            and baseline.get("runs_per_variant") == runs_per_variant
            and baseline.get("binding_profile", "") == binding_profile
        ):
            return baseline.get("runs")
    return None


def record_baseline(
    doc: dict[str, Any],
    target_hash: str,
    *,
    baseline_hash: str,
    exercises_hash: str,
    runs_per_variant: int,
    runs: list[dict[str, Any]],
    binding_profile: str = "",
) -> None:
    """Append a new baseline measurement for this target, keyed by the profile it ran on."""
    target = _target(doc, target_hash)
    served_models = sorted({model for run in runs for model in run.get("served_models") or []})
    target["baselines"].append(
        {
            "baseline_hash": baseline_hash,
            "served_models": served_models,
            "exercises_hash": exercises_hash,
            "runs_per_variant": runs_per_variant,
            "binding_profile": binding_profile,
            "runs": runs,
            "measured_at": datetime.now(timezone.utc).isoformat(),
        }
    )


def cached_target_measurement(
    doc: dict[str, Any],
    target_hash: str,
    exercises_hash: str | None,
    runs_per_variant: int | None,
    binding_profile: str = "",
) -> list[dict[str, Any]] | None:
    """The runs of the unmodified target for an exact (exercises hash, N, profile) match, or None."""
    for record in doc.get("targets", {}).get(target_hash, {}).get("target_measurements", []):
        if (
            record.get("exercises_hash") == exercises_hash
            and record.get("runs_per_variant") == runs_per_variant
            and record.get("binding_profile", "") == binding_profile
        ):
            return record.get("runs")
    return None


def record_target_measurement(
    doc: dict[str, Any],
    target_hash: str,
    *,
    exercises_hash: str,
    runs_per_variant: int,
    runs: list[dict[str, Any]],
    binding_profile: str = "",
) -> None:
    """Append a measurement of the unmodified target, made when the baseline is another pipeline."""
    _target(doc, target_hash).setdefault("target_measurements", []).append(
        {
            "exercises_hash": exercises_hash,
            "runs_per_variant": runs_per_variant,
            "binding_profile": binding_profile,
            "runs": runs,
            "measured_at": datetime.now(timezone.utc).isoformat(),
        }
    )


@dataclass(frozen=True)
class DeliveredComparison:
    """What the latest session measured of a delivered pipeline and of its baseline.

    ``None`` runs mean that side was not measured; ``stop_reason`` says why the session ended and
    ``target_not_measured`` why the unmodified target has no figures, when the session recorded it.
    """

    baseline_runs: list[dict[str, Any]] | None
    delivered_runs: list[dict[str, Any]] | None
    delivered_source: str
    stop_reason: str
    review: str
    target_not_measured: str = ""


def delivered_comparison(
    doc: dict[str, Any], target_hash: str, baseline_hash: str, delivered_hash: str, applied: bool
) -> DeliveredComparison:
    """The latest session's figures for the pipeline file whose content is ``delivered_hash``.

    ``target_hash`` names the section: the target as it was when the session started. The
    delivered file is either that same content, or the last change the session kept and applied;
    a variant that is not the delivered content never supplies its figures. Raises
    ``ValueError`` when the findings hold no session for the target.
    """
    section = doc.get("targets", {}).get(target_hash, {})
    if not section.get("sessions"):
        raise ValueError(f"the findings file holds no session for the target {target_hash}")
    session = section["sessions"][-1]
    selection = (
        session.get("exercises_hash"), session.get("runs_per_variant"), session.get("binding_profile", ""),
    )
    delivered_runs: list[dict[str, Any]] | None = None
    source = ""
    if delivered_hash == target_hash:
        delivered_runs = cached_target_measurement(doc, target_hash, *selection)
        source = "the pipeline as generated"
    elif applied:
        kept = [
            record for record in section.get("hypotheses", [])
            if record.get("verdict") == "kept"
            and record.get("session") == session.get("session")
            and record.get("variant_hash") == delivered_hash
        ]
        if kept:
            delivered_runs = kept[-1]["after"]
            source = f"hypothesis {kept[-1]['id']} (kept and applied)"
    return DeliveredComparison(
        baseline_runs=cached_baseline(doc, target_hash, baseline_hash, *selection),
        delivered_runs=delivered_runs,
        delivered_source=source,
        stop_reason=session.get("stop_reason", "unknown"),
        review=session.get("review", ""),
        target_not_measured=session.get("target_not_measured", ""),
    )


def record_inventory(doc: dict[str, Any], target_hash: str, inventory: dict[str, Any]) -> None:
    """Store the behaviour inventory under the target's content hash."""
    _target(doc, target_hash)["inventory"] = inventory


def inventory_for(doc: dict[str, Any], target_hash: str) -> dict[str, Any] | None:
    """The stored behaviour inventory for a target content hash, or None."""
    return doc.get("targets", {}).get(target_hash, {}).get("inventory")


def record_backport(
    doc: dict[str, Any],
    target_hash: str,
    *,
    session: str,
    backport: dict[str, Any],
) -> None:
    """Record how an approved change of a provenance-bearing target was carried to its source.

    ``backport`` is the record built by ``improver_backport.backport``: the
    handler status (``backported``, ``overlay-only``, ``inexpressible`` or
    ``failed``), the regeneration comparison, the overlay, the source changes
    and the upstream reference that will replace the overlay. A change the
    handler could not express carries ``fragment_format_gap: true``.
    """
    target = _target(doc, target_hash)
    target.setdefault("backports", []).append({"session": session, **backport})


def record_not_applied(
    doc: dict[str, Any],
    target_hash: str,
    *,
    session: str,
    diff_text: str,
    reason: str,
) -> None:
    """Record an approved change that was deliberately not written anywhere.

    A pack target without a generator or backport route has no safe place to
    write the change, so the approved diff is kept here instead of being applied.
    """
    target = _target(doc, target_hash)
    target.setdefault("not_applied", []).append({"session": session, "reason": reason, "diff": diff_text})


OUTCOME_PATCHED = "patched"
OUTCOME_HITL_PENDING = "hitl-pending"
OUTCOME_REJECTED = "rejected"
OUTCOME_FAILED = "failed"
_TEMPLATE_OUTCOMES = (OUTCOME_PATCHED, OUTCOME_HITL_PENDING, OUTCOME_REJECTED, OUTCOME_FAILED)


def _find_backport_entry(target: dict[str, Any], session: str) -> dict[str, Any]:
    for entry in reversed(target.get("backports", [])):
        if entry.get("session") == session:
            return entry
    raise ValueError(f"no backport record for session {session!r}; record_backport must run first")


def _validate_template_outcome(outcome: str, region: dict[str, Any] | None, reason: str, pr_url: str, branch: str) -> None:
    if outcome not in _TEMPLATE_OUTCOMES:
        raise ValueError(f"unknown template back-port outcome {outcome!r}; expected one of {_TEMPLATE_OUTCOMES}")
    if outcome == OUTCOME_PATCHED and not (region and (pr_url or branch)):
        raise ValueError("outcome 'patched' requires a region and a pr_url or branch")
    if outcome == OUTCOME_FAILED and not reason:
        raise ValueError("outcome 'failed' requires a reason")


def record_template_backport(
    doc: dict[str, Any],
    target_hash: str,
    *,
    session: str,
    finding_id: str,
    outcome: str,
    region: dict[str, Any] | None,
    reason: str = "",
    pr_url: str = "",
    branch: str = "",
    patch_file: str = "",
) -> None:
    """Record one accepted finding's template back-port outcome inside the session's backport entry.

    A finding is one content change of the backport handler's
    ``source_changes.changes`` list; ``finding_id`` is its
    ``<node_id>.<property>`` string. The entry lives in
    ``targets.<hash>.backports[*].template_backports`` (no second record);
    one entry per finding id, a later call for the same finding replaces it
    (``hitl-pending`` becoming ``patched`` or ``rejected``). ``region`` is a
    plain ``{source, source_lines, kind}`` dict.
    """
    _validate_template_outcome(outcome, region, reason, pr_url, branch)
    entry = _find_backport_entry(_target(doc, target_hash), session)
    record = {
        "finding_id": finding_id,
        "outcome": outcome,
        "region": region,
        "branch": branch,
        "patch_file": patch_file,
        "pr_url": pr_url,
        "reason": reason,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    outcomes = [item for item in entry.get("template_backports", []) if item.get("finding_id") != finding_id]
    outcomes.append(record)
    entry["template_backports"] = outcomes


def unrecorded_findings(doc: dict[str, Any], target_hash: str, session: str, finding_ids: list[str]) -> list[str]:
    """Return the finding ids that have no recorded template back-port outcome yet."""
    target = doc.get("targets", {}).get(target_hash, {})
    recorded: set[str] = set()
    for entry in target.get("backports", []):
        if entry.get("session") == session:
            recorded.update(item["finding_id"] for item in entry.get("template_backports", []))
    return [finding_id for finding_id in finding_ids if finding_id not in recorded]


_BUDGET_RECORD_KEYS = (
    "exercises_hash", "runs_per_variant", "binding_profile", "budget", "unbounded_steps", "budget_refusal",
    "target_not_measured", "recorded_at",
)


def record_session(
    doc: dict[str, Any],
    target_hash: str,
    *,
    session: str,
    stop_reason: str,
    review: str,
    attempt_ledger: list[dict[str, Any]] | None = None,
    total_spend: float | None = None,
    skipped_exercises: list[dict[str, Any]] | None = None,
    exercises_hash: str | None = None,
    runs_per_variant: int | None = None,
    binding_profile: str = "",
    budget: dict[str, Any] | None = None,
    unbounded_steps: list[dict[str, Any]] | None = None,
    budget_refusal: dict[str, Any] | None = None,
    target_not_measured: str = "",
) -> None:
    """Upsert a session record (one per improver run against this target).

    The budget fields (`exercises_hash`, `runs_per_variant`, `budget`, `unbounded_steps`,
    `budget_refusal`, `recorded_at`) are written together, only when `budget` is passed; a later
    call that omits them carries the previous record's values over, like the spend fields.
    `target_not_measured` (why a due measurement of the unmodified target is missing) joins them
    only when it is set.

    A single improver run can call this more than once for the same
    session id -- `report` records it as `pending` and either `apply`
    (approved) or a rejection re-run of `report` records it again -- so this
    replaces the existing record for that session id instead of appending a
    second, conflicting one (bug-014). The attempt ledger, total spend and skipped
    exercises recorded by the `pending` call survive the later `approved` or
    `rejected` call, which does not repeat them: a verdict never erases the spend
    the session recorded.
    """
    target = _target(doc, target_hash)
    sessions = target["sessions"]
    record: dict[str, Any] = {"session": session, "stop_reason": stop_reason, "review": review}
    existing_index = next((i for i, existing in enumerate(sessions) if existing.get("session") == session), None)
    previous = sessions[existing_index] if existing_index is not None else {}
    if attempt_ledger is not None:
        record["attempt_ledger"] = attempt_ledger
        record["total_spend"] = total_spend
    else:
        for carried in ("attempt_ledger", "total_spend"):
            if carried in previous:
                record[carried] = previous[carried]
    if budget is not None:
        record["exercises_hash"] = exercises_hash
        record["runs_per_variant"] = runs_per_variant
        record["binding_profile"] = binding_profile
        record["budget"] = budget
        record["unbounded_steps"] = list(unbounded_steps or [])
        record["budget_refusal"] = budget_refusal
        if target_not_measured:
            record["target_not_measured"] = target_not_measured
        record["recorded_at"] = datetime.now(timezone.utc).isoformat()
    else:
        for carried in _BUDGET_RECORD_KEYS:
            if carried in previous:
                record[carried] = previous[carried]
    if skipped_exercises:
        record["skipped_exercises"] = skipped_exercises
    elif previous.get("skipped_exercises"):
        record["skipped_exercises"] = previous["skipped_exercises"]
    if existing_index is not None:
        sessions[existing_index] = record
    else:
        sessions.append(record)
