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

"""Contract test: the run-failure-reason rule must be identical in both packages.

`artalized_server.failure_reason` mirrors `artalized_pipeline.failure_reason`
because the server does not depend on the pipeline package at runtime (it is
a dev-only dependency, declared for exactly this test). Nothing in either
package can detect drift on its own: the pipeline cannot import the server,
and the server's `RunMonitorStore.get_failed_node_summary` re-applies the
rule against the same `node_runs` rows the engine's `IdentityStore.list_node_runs`
reads.

If the mirror drifts -- a changed label format, a different `ORDER BY`, a
looser blank-reason predicate -- the headless CLI and the server attribute
the SAME run to DIFFERENT nodes, and both keep passing their own suites. This
is the test that catches it.
"""

from pathlib import Path
from types import ModuleType

import pytest

from artalized_pipeline import failure_reason as pipeline_failure_reason
from artalized_pipeline.identity import IdentityStore, NodeRunStatus, RunStatus
from artalized_server import failure_reason as server_failure_reason
from artalized_server.run_monitor import RunMonitorStore


def _row(
    node_id: str,
    status: str,
    failure_reason: str | None = None,
    short_id: str | None = None,
) -> dict:
    return {
        "node_id": node_id,
        "short_id": short_id,
        "status": status,
        "failure_reason": failure_reason,
    }


# Each case is (name, rows-in-selection-order, expected selection). The rows
# are already ordered by FAILED_NODE_ORDER_BY, which is what both packages
# document as their precondition.
_SELECTION_CASES: list[tuple[str, list[dict], tuple[str, str] | None]] = [
    (
        "no failed rows",
        [
            _row("scan", "completed", short_id="scan"),
            _row("build", "running", short_id="build"),
        ],
        None,
    ),
    (
        "failed row with a blank reason is skipped",
        [_row("ghost", "failed", "", short_id="ghost")],
        None,
    ),
    (
        "failed row with a NULL reason is skipped",
        [_row("ghost", "failed", None, short_id="ghost")],
        None,
    ),
    (
        "failed row with a whitespace-only reason is skipped",
        [_row("ghost", "failed", "   \n\t ", short_id="ghost")],
        None,
    ),
    (
        "short_id is preferred over node_id",
        [_row("0193-uuid-key", "failed", "boom", short_id="optimize")],
        ("optimize", "boom"),
    ),
    (
        "node_id is used when short_id is None",
        [_row("0193-uuid-key", "failed", "boom", short_id=None)],
        ("0193-uuid-key", "boom"),
    ),
    (
        "earliest failed row with a reason wins",
        [
            _row("first", "failed", "root cause", short_id="first"),
            _row("second", "failed", "downstream fallout", short_id="second"),
        ],
        ("first", "root cause"),
    ),
    (
        "a reasonless failed row does not outrank a later real one",
        [
            _row("swept", "failed", "", short_id="swept"),
            _row("real", "failed", "PRECONDITION FAILED", short_id="real"),
        ],
        ("real", "PRECONDITION FAILED"),
    ),
]


class TestSharedConstantsAreIdentical:
    def test_template_literal_is_byte_identical(self) -> None:
        assert (
            pipeline_failure_reason.RUN_FAILURE_REASON_TEMPLATE
            == server_failure_reason.RUN_FAILURE_REASON_TEMPLATE
        )

    def test_order_by_clause_is_byte_identical(self) -> None:
        """The ordering decides WHICH failed node a run is attributed to. The
        pipeline splices it into `list_node_runs`, the server into
        `list_run_node_run_states` (which `get_failed_node_summary` reads); a
        divergence names different nodes."""
        assert (
            pipeline_failure_reason.FAILED_NODE_ORDER_BY
            == server_failure_reason.FAILED_NODE_ORDER_BY
        )


def _public_surface(module: ModuleType) -> set[str]:
    """The public names the module itself DEFINES, independent of `__all__`.

    Anchoring the surface check on `__all__` alone only catches drift someone
    already took the deliberate step of declaring. Deriving the surface from
    the module's own namespace catches an addition nobody remembered to list.

    Imported names are excluded by their `__module__` (e.g. `Mapping` reports
    `collections.abc`). Plain data constants carry no `__module__` at all, so
    they default to "defined here" -- correct for these modules, whose only
    constants are their own.
    """
    return {
        name
        for name, obj in vars(module).items()
        if not name.startswith("_")
        and not isinstance(obj, ModuleType)
        and getattr(obj, "__module__", module.__name__) == module.__name__
    }


class TestMirroredPublicSurface:
    """Pin WHAT the mirror covers, not just that the covered parts agree.

    The behavioural tests above compare only the helpers someone thought to
    compare. A rule helper added to the canonical pipeline module and
    forgotten on the server side would be silently absent with a green suite
    -- exactly the drift this module pair exists to prevent. These tests make
    the surface itself the contract, so either addition fails here and forces
    an explicit mirror-or-not decision.
    """

    # The shared rule: which node is named, and how the reason is rendered.
    MIRRORED_SURFACE = frozenset(
        {
            "RUN_FAILURE_REASON_TEMPLATE",
            "FAILED_NODE_ORDER_BY",
            "format_run_failure_reason",
            "select_failed_node",
        }
    )

    # Pipeline-only: renders a caught exception as the run's STORED reason,
    # which is the engine's job because the engine owns its own terminal
    # transition. The server does hold caught exceptions but has no
    # equivalent renderer -- it classifies them through
    # `server/artalized_server/runner.py`'s own subprocess-death detection,
    # which has no pipeline-side counterpart.
    PIPELINE_ONLY_SURFACE = frozenset({"exception_reason"})

    def test_server_mirror_exports_exactly_the_shared_rule(self) -> None:
        assert set(server_failure_reason.__all__) == self.MIRRORED_SURFACE

    def test_pipeline_canonical_exports_the_shared_rule_plus_its_own(self) -> None:
        assert set(pipeline_failure_reason.__all__) == (
            self.MIRRORED_SURFACE | self.PIPELINE_ONLY_SURFACE
        )

    def test_every_declared_export_actually_exists_on_both_sides(self) -> None:
        """`__all__` is a claim; these assert it against the real modules, so
        the two tests above cannot be satisfied by an accurate list naming a
        symbol that was never defined (or was renamed)."""
        for name in self.MIRRORED_SURFACE:
            assert hasattr(pipeline_failure_reason, name), name
            assert hasattr(server_failure_reason, name), name
        for name in self.PIPELINE_ONLY_SURFACE:
            assert hasattr(pipeline_failure_reason, name), name
            assert not hasattr(server_failure_reason, name), name

    @pytest.mark.parametrize(
        "module",
        [pipeline_failure_reason, server_failure_reason],
        ids=["pipeline", "server"],
    )
    def test_all_declares_every_public_name_the_module_defines(self, module: ModuleType) -> None:
        """The tests above compare `__all__` against a literal, so a public
        helper that was simply never added to `__all__` is invisible to every
        one of them -- the drift stays silent exactly when the author forgot
        the bookkeeping. Comparing the declared list against the names the
        module really defines makes an undeclared addition on either side go
        red, so the mirror decision is forced by the code, not by the list.
        """
        assert _public_surface(module) == set(module.__all__)


class TestFormattingAgrees:
    @pytest.mark.parametrize(
        ("label", "reason"),
        [
            ("optimize", "exit code 1"),
            ("0193-uuid-key", "PRECONDITION FAILED: Nothing to optimize."),
            ("node with 'quotes'", "multi\nline\nreason"),
            ("", ""),
        ],
    )
    def test_both_packages_render_the_same_reason(self, label: str, reason: str) -> None:
        assert pipeline_failure_reason.format_run_failure_reason(
            label, reason
        ) == server_failure_reason.format_run_failure_reason(label, reason)


class TestSelectionAgrees:
    @pytest.mark.parametrize(
        ("rows", "expected"),
        [pytest.param(rows, expected, id=name) for name, rows, expected in _SELECTION_CASES],
    )
    def test_both_packages_pick_the_same_row(
        self, rows: list[dict], expected: tuple[str, str] | None
    ) -> None:
        pipeline_choice = pipeline_failure_reason.select_failed_node(rows)
        server_choice = server_failure_reason.select_failed_node(rows)
        assert pipeline_choice == expected
        assert server_choice == expected


class TestEndToEndAgreementOverOneDatabase:
    """The two packages read the SAME `node_runs` rows from the SAME file --
    the pipeline through `IdentityStore.list_node_runs` plus its selection
    helper, the server through `RunMonitorStore.get_failed_node_summary`'s
    query. Only a test that exercises both against one database can catch an
    ordering or predicate drift between the two independently-written SQL
    statements."""

    @staticmethod
    def _seed_run(db_path: Path, pipeline_id: str) -> tuple[IdentityStore, str]:
        store = IdentityStore(db_path)
        branch = store.get_or_create_branch(pipeline_id, "main")
        run = store.create_run(pipeline_id, branch["id"], "api", dag_snapshot_id="snap")
        store.transition_run(run["id"], RunStatus.RUNNING)
        return store, run["id"]

    @staticmethod
    def _both_summaries(
        store: IdentityStore, db_path: Path, run_id: str
    ) -> tuple[tuple[str, str] | None, tuple[str, str] | None]:
        pipeline_choice = pipeline_failure_reason.select_failed_node(store.list_node_runs(run_id))
        server_choice = RunMonitorStore(db_path).get_failed_node_summary(run_id)
        return pipeline_choice, server_choice

    def test_both_name_the_same_node(self, tmp_path: Path) -> None:
        """One open row, one reasonless failed row, one genuinely failed row
        whose node declares no short ID -- every branch of the predicate at
        once, over real store writes."""
        db_path = tmp_path / "state.db"
        store, run_id = self._seed_run(db_path, "pipe-contract")

        store.create_node_run(run_id, "prepare", short_id="prepare")
        reasonless = store.create_node_run(run_id, "ghost", short_id="ghost")
        store.transition_node_run(reasonless["id"], NodeRunStatus.FAILED, failure_reason="")
        real = store.create_node_run(run_id, "0193-uuid-key")
        store.transition_node_run(
            real["id"],
            NodeRunStatus.FAILED,
            failure_reason="PRECONDITION FAILED: Nothing to optimize.",
        )

        pipeline_choice, server_choice = self._both_summaries(store, db_path, run_id)

        assert pipeline_choice == server_choice
        assert pipeline_choice == (
            "0193-uuid-key",
            "PRECONDITION FAILED: Nothing to optimize.",
        )

    def test_both_pick_the_earliest_failure(self, tmp_path: Path) -> None:
        """Two genuine failures: the later one is a consequence of the first,
        so both packages must name the first."""
        db_path = tmp_path / "state.db"
        store, run_id = self._seed_run(db_path, "pipe-contract-order")

        first = store.create_node_run(run_id, "first", short_id="first")
        second = store.create_node_run(run_id, "second", short_id="second")
        # Stamped in reverse order so the answer can only come from the
        # ordering clause, never from write order.
        store.transition_node_run(
            second["id"], NodeRunStatus.FAILED, failure_reason="downstream fallout"
        )
        store.transition_node_run(first["id"], NodeRunStatus.FAILED, failure_reason="root cause")

        pipeline_choice, server_choice = self._both_summaries(store, db_path, run_id)

        assert pipeline_choice == server_choice
        assert pipeline_choice == ("first", "root cause")

    def test_both_report_no_node_when_none_carries_a_reason(self, tmp_path: Path) -> None:
        """A failure outside any node's execution has no node to name; both
        packages must fall back rather than one of them inventing a row."""
        db_path = tmp_path / "state.db"
        store, run_id = self._seed_run(db_path, "pipe-contract-empty")

        store.create_node_run(run_id, "prepare", short_id="prepare")
        swept = store.create_node_run(run_id, "ghost", short_id="ghost")
        store.transition_node_run(swept["id"], NodeRunStatus.FAILED, failure_reason="   ")

        pipeline_choice, server_choice = self._both_summaries(store, db_path, run_id)

        assert pipeline_choice == server_choice
        assert pipeline_choice is None

    def test_both_render_the_same_run_reason(self, tmp_path: Path) -> None:
        """The end product both components write to the run row must be the
        same string, not merely the same node."""
        db_path = tmp_path / "state.db"
        store, run_id = self._seed_run(db_path, "pipe-contract-render")

        failed = store.create_node_run(run_id, "optimize", short_id="optimize")
        store.transition_node_run(
            failed["id"],
            NodeRunStatus.FAILED,
            failure_reason="PRECONDITION FAILED: Nothing to optimize.",
        )

        pipeline_choice, server_choice = self._both_summaries(store, db_path, run_id)

        assert pipeline_failure_reason.format_run_failure_reason(
            *pipeline_choice
        ) == server_failure_reason.format_run_failure_reason(*server_choice)
        assert pipeline_failure_reason.format_run_failure_reason(*pipeline_choice) == (
            "node 'optimize' failed: PRECONDITION FAILED: Nothing to optimize."
        )
