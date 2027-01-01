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

"""CI enumeration gate: every shipped pipeline gets a stubbed run (REQ-PIPELINE-071 AC-009).

Discovers pipelines the same way `test_demo_pack_pipelines.py`'s own guard
does -- by parsing `demo/register.sh`'s `DEMO_PACKS` array and globbing each
pack's shipped `pipelines/*.yaml`, plus globbing `demo/pipelines/*.yaml`
directly -- rather than a hand-maintained list, so a newly added pipeline is
covered with no test edit (the exact staleness `test_pipeline_schema_input_
refs.py`'s hardcoded pair demonstrates, and `test_demo_pack_pipelines.py`'s
glob avoids; see that module's own docstring). `DEMO_PACKS` is the
established "shipped pipeline corpus" this codebase already treats as
authoritative for this class of guard -- reused here rather than re-derived,
so the two guards can never disagree about what "shipped" means.

Both pipeline sets are stub-run against ONE unified workspace (not two
separate deployments): the reference pack's own examples deliberately
cross-reference sibling pipelines that live at the workspace level
(`example-pipeline-nested.yaml` invokes `sub-validate`, e.g.) -- exactly the
layout `demo/setup.sh` produces for the real demo, where pack pipelines and
workspace-level scenario pipelines coexist in the same `.artalized/pipelines`
lookup path. Splitting them into isolated fixtures (an earlier draft of this
guard did) reproduces `demo/setup.sh`'s pack-install step but not its pipeline
layout, and every such cross-reference fails to resolve as a result.

Each pipeline gets a full stubbed run (every enumerated path) and must pass:
this is the CI gate AC-015 describes (a hard failure exits non-zero), reused
here as a pytest assertion per pipeline. AC-014's speed budget is asserted
per pipeline rather than in aggregate, so a single pipeline's regression is
identified by name instead of an aggregate slowdown with no culprit.

**A green run here is not evidence that generation still works.** This module
exercises only pipelines already committed under `packs/` and `demo/`; it
never invokes `tools/generate_pipeline_from_manifest.py`, so a generator that
can no longer regenerate any of them at all -- refusing on a manifest shape
it cannot express, or drifting from what is committed -- passes this suite
just as green as a generator with no defect. That guarantee belongs to
`test_projection_manifest_fixtures.py`'s `TestTheCommittedPackIsWhatTheCommittedManifestProjects`
and `TestAGenerationRefusalIsARedTest` layers, which is the one that actually
re-runs the generator.
"""

import os
import shutil
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.stub_run import run_stubbed

from .test_demo_pack_pipelines import PACK_PIPELINES, REPO_ROOT, _pytest_ids

# `full_demo_workspace` (used as a parameter name below) is a module-scoped
# fixture defined in conftest.py -- pytest discovers it by name with no
# import required. See conftest.py's own docstring for why it lives there
# rather than in this module (or the other one that also uses it).

# REQ-PIPELINE-071 AC-014: budget for one full path-covering stubbed run of a
# single shipped pipeline. Generous enough not to flake on a loaded CI box
# while still catching a regression that makes stubbing not actually cheap --
# a real sandboxed script-node dispatch measures ~21ms/node in this tree
# (spec Notes), almost entirely subprocess/sandbox setup that a stubbed node
# never pays, so a whole pipeline's full path set finishing in low hundreds
# of milliseconds is the expected shape, not the exception this budget guards.
_PER_PIPELINE_BUDGET_SECONDS = 8.0

_MEMORY_TEMPROOT = "/dev/shm"


@pytest.fixture(autouse=True)
def _stub_state_in_memory(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep each stub run's throwaway state database off the disk.

    A stubbed run commits hundreds of times to a SQLite file in the default temp directory, and
    every commit waits for an fsync. On a host whose disk is busy those waits, not the cost of
    stubbing, decided whether a pipeline met its budget. Only a few small files live here at a
    time, so the inode limit that keeps pytest's own temp root on disk does not matter. Where
    `/dev/shm` is absent or unwritable the default temp directory stays.
    """
    if not (os.path.isdir(_MEMORY_TEMPROOT) and os.access(_MEMORY_TEMPROOT, os.W_OK)):
        yield
        return
    with tempfile.TemporaryDirectory(prefix="art-stub-", dir=_MEMORY_TEMPROOT) as memory_dir:
        monkeypatch.setattr(tempfile, "tempdir", memory_dir)
        yield


# Known, filed gaps this guard deliberately does not block on -- each is a
# real defect this rig discovered, distinct from anything REQ-PIPELINE-071's
# own code is responsible for fixing. Excluding a pipeline here is never
# silent: the reason is named next to the exclusion, and the excluded set is
# small and enumerated, not a broad category.
#
# REQ-PIPELINE-086 DEV-001 and DEV-004 are both resolved: `stub_paths.py`'s
# static path enumeration now models the continue set separately from the
# prune set in `simulate_terminals`, and `_activate_consumers` in
# `engine.py` now excludes only `pruned_ids` (not `continue_ids`) from its
# `edge_taken` bookkeeping, so a producer whose only consumer is a
# `when_false: continue` node is correctly recorded as having its edge
# taken. No pipeline needs excluding here for this reason any longer.
_KNOWN_GAP_PIPELINES: frozenset[tuple[str, str]] = frozenset()

# Decision nodes that live inside a NESTED pipeline, pinned per orchestration
# pipeline. Path enumeration walks only a pipeline's own decision nodes, so a
# gate one level down is never forced and takes stub dispatch's default --
# which matters for a `logic` or routed `script` node's `keys[0]` fallback.
# Kept as an empty mapping so a construct that needs nested pinning has an
# established place to declare it.
_NESTED_BRANCH_OVERRIDES: dict[tuple[str, str], dict[str, str]] = {}

# Paths whose forced decision node is a config-gated join the default configuration skips
# (`when: config.<key>` with `when_false: continue`): the forced value cannot take effect, so the
# run ends where the unforced run does, not where the static enumeration predicts. A listed path is
# waived only when the real run did not activate its forced node, which is what the reason states.
_GATED_OFF_FORCED_PATHS: dict[tuple[str, str], dict[str, str]] = {}


# Per-pipeline budget overrides: unlike `_KNOWN_GAP_PIPELINES` above (which
# skips the stub run outright, for a pipeline whose run itself cannot be
# trusted), an override here still runs the full stub-run path coverage and
# still has `report.ok` asserted unconditionally -- it only raises the
# elapsed-time ceiling for that one pipeline, with a recorded reason. The
# timing assertion always runs; no pipeline is exempt from it.
@dataclass(frozen=True)
class _Budget:
    seconds: float
    reason: str


_PIPELINE_BUDGET_OVERRIDES: dict[tuple[str, str], _Budget] = {
    # The two entries below were not part of REQ-EXTENSION-031's own
    # 7-pipeline known-gap set (DEV-002): both measure marginally over the
    # 8.0s default on this box (10.2-10.5s and 8.9s respectively) -- the same
    # real per-node artalized-mock-agent dispatch cost, just below the threshold that used to warrant a dedicated
    # comment. Given an override, not left failing, so the timing assertion
    # has no exemption for any pipeline (AC-004's own binding clause).
    ("demo", "development.yaml"): _Budget(
        13.0,
        "Real artalized-mock-agent dispatch across all four enumerated "
        "paths (measured 8.9s); marginally over the 8.0s default on a "
        "loaded box.",
    ),
    ("artalized", "pipeline-improver"): _Budget(
        460.0,
        "REQ-PLATFORM-061 added the blind `evaluate` agent node inside the "
        "retry region, so every one of the ~100 attempts (2 paths x 49 "
        "attempts + 2 first attempts) pays a second real "
        "`_execute_mock_agent` dispatch at ~1.25s/call: +~125s over the "
        "174.86s REQ-PLATFORM-052 measurement, matching the 308.80s "
        "measured on this branch/box (budgeted with ~50% headroom, as "
        "before). REQ-PLATFORM-052's own rationale follows, still true for "
        "`propose`: "
        "REQ-PLATFORM-052: `decide`'s `retry:` block (`max_attempts: 49`) "
        "re-enters the whole Execution region -- including the `propose` "
        "agent node -- on every attempt, and both enumerated paths "
        "(`retry-taken`, `retry-exhausted`) steer `decide`'s synthesized "
        "output to keep `continue_state == 'continue'` for the full 49 "
        "attempts before falling through, so each path pays a real "
        "artalized-mock-agent dispatch (`_execute_mock_agent` -> "
        "`run_sandboxed`) on `propose` for every attempt -- the same "
        "structural cost of dispatching each agent node, just with a "
        "much higher `max_attempts`. Confirmed by profiling: 100 real "
        "`_execute_mock_agent` calls (2 paths x 49 attempts + 2 first "
        "attempts) accounted for ~125s of the ~176s total, at ~1.25s/call. "
        "No script node in this pipeline is ever really executed under "
        "stub dispatch -- every `script` node here declares a typed "
        "`outputs:` schema, so `_stub_dispatch_node` synthesizes its output "
        "and returns before `improver_pipeline.py` is even imported, let "
        "alone able to spawn the real measurement subprocesses "
        "`improver_measure.py` uses for a genuine run. Measured 174.86s on "
        "this branch/box; budgeted with ~50% headroom.",
    ),
    ("artalized", "pipeline-supervisor"): _Budget(
        26.0,
        "REQ-CLI-035: six enumerated paths (the `preflight`, `watch` and `classify` gates, each "
        "forced both ways), and every path that reaches the `classify` agent pays a real "
        "artalized-mock-agent dispatch (`_execute_mock_agent` -> `run_sandboxed`) beside the "
        "stubbed script nodes, the same structural cost of dispatching each agent node "
        "(measured 11.26s on an idle box and 17.17s on a loaded one; budgeted with ~50% headroom over the loaded figure).",
    ),
    ("reference", "example-cache-ttl"): _Budget(
        15.0,
        "REQ-CI-007: its single path pays four real artalized-mock-agent dispatches "
        "(`base`, `continued`, `branched` and `plain`), the same structural cost of dispatching "
        "each agent node (measured 4.36-5.46s over four runs and 9.80s on a saturated box; "
        "budgeted with ~50% headroom over the highest figure).",
    ),
}


def _budget_for(pack: str, stem: str) -> float:
    """Resolve the effective speed budget for one pipeline.

    A pipeline with no override uses the shared default; one with an
    override uses its own recorded, reasoned ceiling instead. Either way the
    timing assertion always runs -- there is no exemption, only a wider or
    narrower ceiling.
    """
    override = _PIPELINE_BUDGET_OVERRIDES.get((pack, stem))
    return override.seconds if override is not None else _PER_PIPELINE_BUDGET_SECONDS


def _pipeline_path(workspace: Path, pack: str, stem: str) -> Path:
    return workspace / ".artalized" / "packs-fetched" / pack / "pipelines" / f"{stem}.yaml"


_DEMO_PIPELINES_DIR = REPO_ROOT / "demo" / "pipelines"


def _is_standalone_pipeline_file(path: Path) -> bool:
    """True for a file this guard should stub-run on its own.

    Filters out two shapes globbing `demo/pipelines/**/*.yaml` otherwise
    sweeps up along with real pipelines:

    - Test Runner test-case files (`development/tests/*.yaml`): trigger/
      wait_state/hitl_send step sequences, not pipeline definitions at all
      -- detected by content (no top-level `pipeline:` key) rather than by
      hardcoding the `tests/` directory name, so the same distinction holds
      if a future test-case file lands somewhere else.
    - `user_invocable: false` subpipeline-only configs (e.g.
      `sub-validate.yaml`, `scoped-review.yaml`): these declare `inputs:`
      only a call site (a parent pipeline's `pipeline:` node, in-tree or in
      the reference pack) binds, so triggering them standalone (no call
      site, no bound values) fails on an unrelated question -- "was this
      invoked correctly" -- not on anything a stubbed run is meant to catch.
      They are still exercised transitively: a stubbed run of any pipeline
      that invokes them recurses into a real nested `run_pipeline` call
      (stub dispatch propagates to the recursion), with the caller
      supplying real subpipeline_inputs.
    """
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or "pipeline" not in doc:
        return False
    pipeline_body = doc.get("pipeline") or {}
    return isinstance(pipeline_body, dict) and pipeline_body.get("user_invocable", True)


DEMO_WORKSPACE_PIPELINES = sorted(
    p.relative_to(_DEMO_PIPELINES_DIR)
    for p in _DEMO_PIPELINES_DIR.glob("**/*.yaml")
    if _is_standalone_pipeline_file(p)
)


def _demo_pytest_ids(paths: list[Path]) -> list[str]:
    return [str(p) for p in paths]


class TestEveryShippedPipelineGetsAStubbedRun:
    def test_at_least_one_pipeline_is_discovered(self):
        assert PACK_PIPELINES, (
            "no shipped pipelines discovered by enumeration -- this guard "
            "would silently cover nothing"
        )

    @pytest.mark.parametrize(("pack", "stem"), PACK_PIPELINES, ids=_pytest_ids(PACK_PIPELINES))
    def test_stub_run_passes_within_the_speed_budget(self, pack, stem, full_demo_workspace):
        if (pack, stem) in _KNOWN_GAP_PIPELINES:
            pytest.skip(f"{pack}/{stem}: known gap, see _KNOWN_GAP_PIPELINES")
        pipeline_path = _pipeline_path(full_demo_workspace, pack, stem)

        started = time.monotonic()
        report = run_stubbed(
            full_demo_workspace,
            pipeline_path,
            nested_branch_overrides=_NESTED_BRANCH_OVERRIDES.get((pack, stem)),
        )
        elapsed = time.monotonic() - started

        # Correctness is asserted unconditionally, even for a pipeline with a
        # raised budget override below -- an override widens the timing
        # ceiling, never the "every path reaches its predicted terminal" one.
        gated_off = _GATED_OFF_FORCED_PATHS.get((pack, stem), {})
        failing = [
            r.to_dict()
            for r in report.path_results
            if r.status != "pass"
            and not (r.path.path_id in gated_off and not r.forced_node_activated)
        ]
        assert not failing, f"{pack}/{stem}: stub run path failure(s): {failing}"

        budget = _budget_for(pack, stem)
        assert elapsed < budget, (
            f"{pack}/{stem}: stubbed run took {elapsed:.2f}s, budget is "
            f"{budget}s (AC-014) -- report: {report.to_dict()}"
        )


def _author_personal_pack_scripts(workspace: Path, rel_path: Path) -> None:
    """Author the `demo-personal` pack's script into the workspace for `personal-hello`.

    That pack normally exists only in the personal pack source
    `demo/scripts/personal_pack_demo.py` builds at launch, so `full_demo_workspace` does not
    deploy it; startup validation then cannot resolve the `confine` node's script. Copying the
    script into the workspace's authored packs lets the stub run cover the pipeline.
    """
    if str(rel_path) != "personal-hello.yaml":
        return
    scripts_dir = workspace / ".artalized" / "packs" / "demo-personal" / "scripts"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(
        REPO_ROOT / "demo" / "scripts" / "personal_confine.sh", scripts_dir / "confine.sh"
    )


class TestEveryDemoScenarioPipelineGetsAStubbedRun:
    def test_at_least_one_pipeline_is_discovered(self):
        assert DEMO_WORKSPACE_PIPELINES, (
            "no demo/pipelines/*.yaml discovered -- this guard would silently cover nothing"
        )

    @pytest.mark.parametrize(
        "rel_path", DEMO_WORKSPACE_PIPELINES, ids=_demo_pytest_ids(DEMO_WORKSPACE_PIPELINES)
    )
    def test_stub_run_passes_within_the_speed_budget(self, rel_path, full_demo_workspace):
        pipeline_path = full_demo_workspace / ".artalized" / "pipelines" / rel_path
        _author_personal_pack_scripts(full_demo_workspace, rel_path)

        started = time.monotonic()
        report = run_stubbed(full_demo_workspace, pipeline_path)
        elapsed = time.monotonic() - started

        # Demo scenario pipelines have no known budget overrides today, but
        # share the same effective-budget mechanism as the pack class above
        # ("demo", str(rel_path)) never matches a _PIPELINE_BUDGET_OVERRIDES
        # key, so this resolves to the plain default.
        budget = _budget_for("demo", str(rel_path))
        assert elapsed < budget, (
            f"{rel_path}: stubbed run took {elapsed:.2f}s, budget is "
            f"{budget}s (AC-014) -- report: {report.to_dict()}"
        )
        failing = [r.to_dict() for r in report.path_results if r.status != "pass"]
        assert report.ok, f"{rel_path}: stub run path failure(s): {failing}"


class TestBudgetMechanismFailsClosed:
    """AC-005 (REQ-EXTENSION-031): the budget mechanism cannot decay back
    into a silent skip set. Every override is a visible, reasoned decision;
    an unlisted pipeline gets the plain default and no exemption path exists
    -- these tests fail if a skip branch, an empty reason, or a stale
    override reappears. Cheap by design: no real pipeline is run here, only
    the resolution-and-comparison logic itself.
    """

    def test_every_override_has_a_positive_budget_and_a_real_reason(self):
        placeholders = {"", "todo", "tbd", "n/a"}
        for (pack, stem), budget in _PIPELINE_BUDGET_OVERRIDES.items():
            assert budget.seconds > 0, f"{pack}/{stem}: non-positive budget {budget.seconds}"
            reason = budget.reason.strip()
            assert reason, f"{pack}/{stem}: override has an empty reason"
            assert reason.lower() not in placeholders, (
                f"{pack}/{stem}: override reason is a placeholder: {reason!r}"
            )

    def test_unlisted_pipeline_resolves_to_the_plain_default(self):
        synthetic_key = ("no-such-pack", "no-such-pipeline-stem")
        assert synthetic_key not in _PIPELINE_BUDGET_OVERRIDES
        assert _budget_for(*synthetic_key) == _PER_PIPELINE_BUDGET_SECONDS

    def test_over_budget_elapsed_time_fails_the_comparison(self):
        synthetic_key = ("no-such-pack", "no-such-pipeline-stem")
        budget = _budget_for(*synthetic_key)
        over_budget_elapsed = budget + 1.0
        assert not (over_budget_elapsed < budget), (
            "an elapsed time above the effective budget must not compare "
            "as within budget -- the same `elapsed < budget` assertion the "
            "real stub-run tests above use"
        )

    def test_no_override_exists_for_a_pipeline_outside_the_discovered_corpus(self):
        # Two discovered corpora feed `_budget_for`: pack pipelines
        # (`PACK_PIPELINES`, keyed by (pack, stem)) and demo scenario
        # pipelines (`DEMO_WORKSPACE_PIPELINES`, keyed as ("demo",
        # str(rel_path)) -- see the "demo" scenario test class above). An
        # override must resolve against one of the two or it is stale.
        known_demo_keys = {("demo", str(p)) for p in DEMO_WORKSPACE_PIPELINES}
        discovered = set(PACK_PIPELINES) | known_demo_keys
        stale = set(_PIPELINE_BUDGET_OVERRIDES) - discovered
        assert not stale, (
            f"override(s) for pipeline(s) not in the discovered pipeline "
            f"corpus -- a deleted pipeline must not leave a stale exemption "
            f"behind: {sorted(stale)}"
        )

    def test_no_skip_or_known_gap_branch_keyed_on_speed_budget_remains(self):
        assert "_KNOWN_SPEED_BUDGET_GAP_PIPELINES" not in globals(), (
            "a `_KNOWN_SPEED_BUDGET_GAP_PIPELINES` skip set has reappeared -- "
            "the timing assertion must always run; use a reasoned "
            "_PIPELINE_BUDGET_OVERRIDES entry instead"
        )
