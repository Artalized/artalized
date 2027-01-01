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

"""Unit tests for the pipeline improver's findings-file module."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_findings as findings  # noqa: E402


def _write_pipeline(tmp_path: Path, pipeline_id: str = "my-pipeline") -> Path:
    path = tmp_path / "target.yaml"
    path.write_text(f"pipeline:\n  id: {pipeline_id}\n  nodes: []\n", encoding="utf-8")
    return path


def test_findings_path_named_by_pipeline_id_not_filename(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path, pipeline_id="my-pipeline")

    path = findings.findings_path(pipeline_path)

    assert path == tmp_path / "my-pipeline.findings.yaml"
    assert path.parent == pipeline_path.parent


def test_round_trip_save_and_load(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    path = findings.findings_path(pipeline_path)

    doc = findings.load(path)
    findings.record_baseline(
        doc,
        target_hash,
        baseline_hash="sha256:" + "a" * 64,
        exercises_hash="sha256:abc",
        runs_per_variant=3,
        runs=[
            {
                "passed": True,
                "metrics": {"total_tokens": 100, "cost": 0.1, "per_node": {}, "output_bytes": 10},
            }
        ],
    )
    findings.save(path, doc)

    reloaded = findings.load(path)

    assert reloaded["pipeline_id"] == "my-pipeline"
    assert reloaded["targets"][target_hash]["baselines"][0]["baseline_hash"] == "sha256:" + "a" * 64


def test_atomic_save_leaves_no_temp_file(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    path = findings.findings_path(pipeline_path)
    doc = findings.load(path)

    findings.save(path, doc)

    leftovers = list(tmp_path.glob(".*.tmp"))
    assert leftovers == []
    assert path.exists()


def test_reverted_signature_scoped_to_same_content_hash(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    other_hash = "sha256:" + "0" * 64
    path = findings.findings_path(pipeline_path)
    doc = findings.load(path)

    signature = findings.hypothesis_signature("cost", "use a cheaper model", "diff --git a b")
    findings.record_hypothesis(
        doc,
        target_hash,
        hypothesis_id="h1",
        iteration=1,
        category="cost",
        change_summary="use a cheaper model",
        signature=signature,
        reference_hash=target_hash,
        before=[],
        after=[],
        verdict="reverted",
        reason="regressed a check",
        session="run-1",
    )

    assert signature in findings.reverted_signatures(doc, target_hash)
    assert signature not in findings.reverted_signatures(doc, other_hash)


def _record(doc, section_hash, signature, verdict, session, iteration, **extra) -> None:
    doc.setdefault("targets", {}).setdefault(
        section_hash, {"baselines": [], "hypotheses": [], "sessions": []}
    )["hypotheses"].append(
        {
            "id": f"h{iteration}",
            "iteration": iteration,
            "category": "rulebook",
            "change_summary": "add label",
            "signature": signature,
            "before": [],
            "after": [],
            "verdict": verdict,
            "reason": "",
            "session": session,
            **extra,
        }
    )


def test_revert_against_improved_variant_does_not_poison_original_content() -> None:
    """bug-025: a revert is keyed to the variant it was measured against, not
    to the session-start target hash its section is filed under."""
    original_hash = "sha256:" + "1" * 64
    improved_hash = "sha256:" + "2" * 64
    doc = findings._empty_doc("p")
    _record(doc, original_hash, "sig-h", "kept", "run-1", 1, reference_hash=original_hash)
    _record(doc, original_hash, "sig-h", "reverted", "run-1", 2, reference_hash=improved_hash)

    assert "sig-h" not in findings.reverted_signatures(doc, original_hash)
    assert findings.reverted_summaries(doc, original_hash) == []
    # The revert still applies to a session starting from the improved content,
    # even though it is filed under the original target's section.
    assert "sig-h" in findings.reverted_signatures(doc, improved_hash)
    assert findings.reverted_summaries(doc, improved_hash) == ["add label"]


def test_legacy_record_without_reference_hash_after_a_keep_is_ignored() -> None:
    """bug-025: a findings file written before `reference_hash` existed (the
    poisoned demo workspace) must not keep blocking the kept hypothesis."""
    original_hash = "sha256:" + "1" * 64
    doc = findings._empty_doc("p")
    _record(doc, original_hash, "sig-h", "kept", "run-1", 1)
    _record(doc, original_hash, "sig-h", "reverted", "run-1", 2)
    _record(doc, original_hash, "sig-other", "reverted", "run-2", 1)

    reverted = findings.reverted_signatures(doc, original_hash)
    assert "sig-h" not in reverted
    # A legacy revert with no earlier keep in its session was measured
    # against the session-start target, so it still counts.
    assert "sig-other" in reverted


def test_hypothesis_signature_normalizes_whitespace() -> None:
    sig_a = findings.hypothesis_signature("cost", "use  a   cheaper model", "diff\n\n  a  b")
    sig_b = findings.hypothesis_signature("cost", "use a cheaper model", "diff a b")

    assert sig_a == sig_b


def test_cached_baseline_hit_requires_all_four_keys_to_match(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    path = findings.findings_path(pipeline_path)
    doc = findings.load(path)

    baseline_hash = "sha256:" + "a" * 64
    runs = [
        {
            "passed": True,
            "trace": {},
            "metrics": {"total_tokens": 1, "cost": None, "per_node": {}, "output_bytes": 1},
        }
    ]
    findings.record_baseline(
        doc,
        target_hash,
        baseline_hash=baseline_hash,
        exercises_hash="sha256:abc",
        runs_per_variant=3,
        runs=runs,
    )

    assert findings.cached_baseline(doc, target_hash, baseline_hash, "sha256:abc", 3) == runs

    # Four independent miss cases: baseline hash, exercises hash, N, and
    # target hash each mismatched alone (bug-007: editing the baseline
    # pipeline -- which changes its own content hash -- must invalidate the
    # cache even when the target itself is unchanged).
    other_baseline_hash = "sha256:" + "b" * 64
    assert findings.cached_baseline(doc, target_hash, other_baseline_hash, "sha256:abc", 3) is None
    assert findings.cached_baseline(doc, target_hash, baseline_hash, "sha256:different", 3) is None
    assert findings.cached_baseline(doc, target_hash, baseline_hash, "sha256:abc", 5) is None
    assert (
        findings.cached_baseline(doc, "sha256:" + "1" * 64, baseline_hash, "sha256:abc", 3) is None
    )


def test_record_session(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    path = findings.findings_path(pipeline_path)
    doc = findings.load(path)

    findings.record_session(
        doc, target_hash, session="run-1", stop_reason="max_iterations", review="approved"
    )

    assert doc["targets"][target_hash]["sessions"] == [
        {"session": "run-1", "stop_reason": "max_iterations", "review": "approved"}
    ]


def test_record_session_upserts_by_session_id(tmp_path: Path) -> None:
    """A session is recorded more than once per improver run (report, then apply or a
    rejection re-run of report); the second call must replace the first, not append a
    conflicting duplicate (bug-014)."""
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    path = findings.findings_path(pipeline_path)
    doc = findings.load(path)

    findings.record_session(
        doc, target_hash, session="run-1", stop_reason="max_iterations", review="pending"
    )
    findings.record_session(
        doc, target_hash, session="run-2", stop_reason="token_budget", review="pending"
    )
    findings.record_session(
        doc, target_hash, session="run-1", stop_reason="max_iterations", review="approved"
    )

    sessions = doc["targets"][target_hash]["sessions"]
    assert sessions == [
        {"session": "run-1", "stop_reason": "max_iterations", "review": "approved"},
        {"session": "run-2", "stop_reason": "token_budget", "review": "pending"},
    ]


def test_a_verdict_keeps_the_spend_the_pending_record_carried(tmp_path: Path) -> None:
    """`report` records the attempt ledger with `pending`; the rejection or approval that follows
    does not repeat it and must not erase it from the findings file."""
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    doc = findings.load(findings.findings_path(pipeline_path))
    ledger = [{"kind": "baseline", "iteration": 0, "run_id": "b1", "tokens": 7}]
    skipped = [{"name": "x", "reason": "r"}]

    findings.record_session(
        doc,
        target_hash,
        session="run-1",
        stop_reason="token budget exhausted",
        review="pending",
        attempt_ledger=ledger,
        total_spend=7,
        skipped_exercises=skipped,
    )
    findings.record_session(
        doc, target_hash, session="run-1", stop_reason="token budget exhausted", review="rejected"
    )

    assert doc["targets"][target_hash]["sessions"] == [
        {
            "session": "run-1",
            "stop_reason": "token budget exhausted",
            "review": "rejected",
            "attempt_ledger": ledger,
            "total_spend": 7,
            "skipped_exercises": skipped,
        }
    ]


def test_unmeasured_skip_record_is_not_a_revert_of_its_own() -> None:
    """bug-025: a skipped re-proposal records `reverted` without measuring
    anything; it must not re-assert the revert against the content its own
    session started from."""
    original_hash = "sha256:" + "1" * 64
    improved_hash = "sha256:" + "2" * 64
    doc = findings._empty_doc("p")
    _record(doc, original_hash, "sig-h", "reverted", "run-1", 1, reference_hash=improved_hash)
    _record(
        doc,
        original_hash,
        "sig-h",
        "reverted",
        "run-2",
        1,
        reference_hash=original_hash,
        measured=False,
    )
    # Legacy echo: no `measured` field, recognised by its reason alone.
    _record(doc, original_hash, "sig-h", "reverted", "run-3", 1)
    doc["targets"][original_hash]["hypotheses"][-1]["reason"] = (
        "already reverted in an earlier session"
    )

    assert "sig-h" not in findings.reverted_signatures(doc, original_hash)
    assert "sig-h" in findings.reverted_signatures(doc, improved_hash)


_REGION = {"source": "workflows/x/fragment/a.md", "source_lines": [3, 4], "kind": "literal"}


def _doc_with_backport(tmp_path: Path) -> dict:
    doc = findings._empty_doc("p")
    findings.record_backport(doc, "h1", session="s1", backport={"status": "backported"})
    return doc


@pytest.mark.parametrize(
    "outcome,kwargs",
    [
        (findings.OUTCOME_PATCHED, {"region": _REGION, "branch": "b"}),
        (findings.OUTCOME_PATCHED, {"region": _REGION, "pr_url": "http://pr"}),
        (findings.OUTCOME_HITL_PENDING, {"region": None}),
        (findings.OUTCOME_REJECTED, {"region": _REGION, "reason": "no"}),
        (findings.OUTCOME_FAILED, {"region": None, "reason": "parity"}),
    ],
)
def test_template_backport_outcome_round_trips(tmp_path: Path, outcome: str, kwargs: dict) -> None:
    doc = _doc_with_backport(tmp_path)
    findings.record_template_backport(
        doc, "h1", session="s1", finding_id="n.prompt", outcome=outcome, **kwargs
    )
    path = tmp_path / "f.yaml"
    findings.save(path, doc)
    entry = findings.load(path)["targets"]["h1"]["backports"][0]
    assert [item["outcome"] for item in entry["template_backports"]] == [outcome]
    assert entry["template_backports"][0]["finding_id"] == "n.prompt"


def test_template_backport_replaces_same_finding(tmp_path: Path) -> None:
    doc = _doc_with_backport(tmp_path)
    findings.record_template_backport(
        doc,
        "h1",
        session="s1",
        finding_id="n.prompt",
        outcome=findings.OUTCOME_HITL_PENDING,
        region=_REGION,
    )
    findings.record_template_backport(
        doc,
        "h1",
        session="s1",
        finding_id="n.other",
        outcome=findings.OUTCOME_REJECTED,
        region=None,
    )
    findings.record_template_backport(
        doc,
        "h1",
        session="s1",
        finding_id="n.prompt",
        outcome=findings.OUTCOME_PATCHED,
        region=_REGION,
        branch="b",
    )
    items = doc["targets"]["h1"]["backports"][0]["template_backports"]
    assert {item["finding_id"]: item["outcome"] for item in items} == {
        "n.prompt": "patched",
        "n.other": "rejected",
    }


def test_template_backport_validation_errors(tmp_path: Path) -> None:
    doc = _doc_with_backport(tmp_path)
    with pytest.raises(ValueError, match="unknown"):
        findings.record_template_backport(
            doc, "h1", session="s1", finding_id="a", outcome="bogus", region=None
        )
    with pytest.raises(ValueError, match="patched"):
        findings.record_template_backport(
            doc,
            "h1",
            session="s1",
            finding_id="a",
            outcome=findings.OUTCOME_PATCHED,
            region=_REGION,
        )
    with pytest.raises(ValueError, match="failed"):
        findings.record_template_backport(
            doc, "h1", session="s1", finding_id="a", outcome=findings.OUTCOME_FAILED, region=None
        )
    with pytest.raises(ValueError, match="backport record"):
        findings.record_template_backport(
            doc,
            "h1",
            session="other",
            finding_id="a",
            outcome=findings.OUTCOME_REJECTED,
            region=None,
        )


def test_unrecorded_findings(tmp_path: Path) -> None:
    doc = _doc_with_backport(tmp_path)
    findings.record_template_backport(
        doc, "h1", session="s1", finding_id="a", outcome=findings.OUTCOME_REJECTED, region=None
    )
    assert findings.unrecorded_findings(doc, "h1", "s1", ["a", "b"]) == ["b"]
    assert findings.unrecorded_findings(doc, "missing", "s1", ["a"]) == ["a"]


def test_budget_fields_are_written_with_recorded_at_only_when_passed_and_carried_over(
    tmp_path: Path,
) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)
    doc = findings.load(findings.findings_path(pipeline_path))
    budget = {"token_budget": 500.0, "source": "operator", "derivation": "operator-stated"}
    refusal = {"kind": "hypothesis", "iteration": 1}

    findings.record_session(
        doc,
        target_hash,
        session="run-1",
        stop_reason="r",
        review="pending",
        exercises_hash="ex1",
        runs_per_variant=3,
        budget=budget,
        unbounded_steps=[{"kind": "baseline", "iteration": 0}],
        budget_refusal=refusal,
    )
    record = doc["targets"][target_hash]["sessions"][0]
    assert record["budget"] == budget
    assert record["exercises_hash"] == "ex1" and record["runs_per_variant"] == 3
    assert record["unbounded_steps"] == [{"kind": "baseline", "iteration": 0}]
    assert record["budget_refusal"] == refusal
    assert record["recorded_at"]

    findings.record_session(doc, target_hash, session="run-1", stop_reason="r", review="approved")
    carried = doc["targets"][target_hash]["sessions"][0]
    assert carried["review"] == "approved"
    for key in (
        "exercises_hash",
        "runs_per_variant",
        "budget",
        "unbounded_steps",
        "budget_refusal",
        "recorded_at",
    ):
        assert carried[key] == record[key]

    findings.record_session(doc, target_hash, session="run-2", stop_reason="r", review="pending")
    assert "recorded_at" not in doc["targets"][target_hash]["sessions"][1]


def _record_with_rationale(doc, target_hash: str, rationale: str | None) -> dict:
    arguments = {} if rationale is None else {"rationale": rationale}
    findings.record_hypothesis(
        doc,
        target_hash,
        hypothesis_id="h1",
        iteration=1,
        category="cost",
        change_summary="Set model: sonnet on plan",
        signature="sha256:x",
        reference_hash=target_hash,
        before=[],
        after=[],
        verdict="kept",
        reason="median cost 0.9 -> 0.5",
        session="run-1",
        **arguments,
    )
    return doc["targets"][target_hash]["hypotheses"][0]


def test_the_propose_rationale_is_recorded_in_the_hypothesis(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)

    record = _record_with_rationale(
        findings.load(findings.findings_path(pipeline_path)), target_hash, "Plan needs less."
    )

    assert record["rationale"] == "Plan needs less."


def test_a_hypothesis_without_a_rationale_carries_no_rationale_key(tmp_path: Path) -> None:
    pipeline_path = _write_pipeline(tmp_path)
    target_hash = findings.content_hash(pipeline_path)

    record = _record_with_rationale(
        findings.load(findings.findings_path(pipeline_path)), target_hash, None
    )

    assert "rationale" not in record
