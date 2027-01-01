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

"""REQ-PIPELINE-107: server-owned run-audit tables, store accessors and retention."""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.audit_model import SCOPES
from artalized_pipeline.identity import IdentityStore
from artalized_server.audit_verdicts import (
    list_deep_verdicts_for_definition_hash,
    standing_deep_verdict_ids,
)
from artalized_server.history_retention import prune_to_cap
from artalized_server.run_monitor import RunMonitorStore
from tests.deep_audit_rows import insert_deep_verdict
from tests.legacy_audit_rows import (
    audit_verdict_row_to_dict,
    get_audit_cache,
    get_run_audit,
    insert_audit_verdict,
    record_audit_cost,
    upsert_audit_cache,
    upsert_run_audit,
)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "state.db"


@pytest.fixture
def store(db_path: Path) -> RunMonitorStore:
    return RunMonitorStore(db_path)


def _columns(db: Path, table: str) -> set[str]:
    conn = sqlite3.connect(db)
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


def _verdicts(store: RunMonitorStore, column: str, value: str) -> list[dict]:
    """The stored verdict rows, per-run and deep, whose `column` holds `value`."""
    with store.open_read_connection() as conn:
        rows = conn.execute(
            f"SELECT * FROM node_run_audit_verdicts WHERE {column} = ? ORDER BY rowid", (value,)
        ).fetchall()
    return [audit_verdict_row_to_dict(row) for row in rows]


def _run_with_node_run(db_path: Path, store: RunMonitorStore) -> tuple[str, str]:
    branch = store.get_or_create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", "snap-1")
    node_run = IdentityStore(db_path).create_node_run(
        run["id"], node_id="n", node_type="agent", definition_hash="hash-1"
    )
    return run["id"], node_run["id"]


def test_fresh_database_has_audit_columns_and_tables(db_path: Path, store: RunMonitorStore) -> None:
    assert "audit_option" in _columns(db_path, "runs")
    assert "node_type" in _columns(db_path, "node_runs")
    for table in ("run_audits", "node_run_audit_verdicts", "node_audit_cache"):
        assert _columns(db_path, table)
    assert "inputs_digest" in _columns(db_path, "node_audit_cache")
    assert "inputs_digest" in _columns(db_path, "node_run_audit_verdicts")


def test_preexisting_database_is_migrated_idempotently(db_path: Path) -> None:
    RunMonitorStore(db_path)
    conn = sqlite3.connect(db_path)
    conn.execute("ALTER TABLE runs DROP COLUMN audit_option")
    conn.execute("ALTER TABLE node_runs DROP COLUMN node_type")
    conn.executescript(
        "DROP TABLE node_audit_cache; DROP TABLE node_run_audit_verdicts; DROP TABLE run_audits;"
    )
    conn.commit()
    conn.close()

    RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    assert "audit_option" in _columns(db_path, "runs")
    assert "node_type" in _columns(db_path, "node_runs")
    assert _columns(db_path, "node_run_audit_verdicts")


def test_database_with_the_three_column_cache_key_is_rebuilt_keeping_its_rows(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    verdict = insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")
    conn = sqlite3.connect(db_path)
    conn.executescript(
        "DROP TABLE node_audit_cache;"
        "CREATE TABLE node_audit_cache (definition_hash TEXT NOT NULL, scope TEXT NOT NULL, "
        "scope_version INTEGER NOT NULL, verdict_id TEXT NOT NULL, "
        "sample_count INTEGER NOT NULL DEFAULT 0, "
        "PRIMARY KEY (definition_hash, scope, scope_version));"
        "ALTER TABLE node_run_audit_verdicts DROP COLUMN inputs_digest;"
    )
    conn.execute(
        "INSERT INTO node_audit_cache VALUES ('hash-1', 'intent', 1, ?, 3)", (verdict["id"],)
    )
    conn.commit()
    conn.close()

    migrated = RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    assert "inputs_digest" in _columns(db_path, "node_run_audit_verdicts")
    entry = get_audit_cache(migrated, "hash-1", "intent", 1)
    assert entry["sample_count"] == 3
    assert entry["verdict"]["inputs_digest"] is None
    assert get_audit_cache(migrated, "hash-1", "intent", 1, "abc") is None
    upsert_audit_cache(migrated, "hash-1", "intent", 1, verdict["id"], 1, "abc")
    assert get_audit_cache(migrated, "hash-1", "intent", 1, "abc")["sample_count"] == 1


def test_database_without_the_cached_verdict_column_backfills_it_from_the_source(
    db_path: Path, store: RunMonitorStore
) -> None:
    """A `cached` verdict stored before the column existed takes its source's verdict."""
    run_id, node_run_id = _run_with_node_run(db_path, store)
    source = insert_audit_verdict(
        store, run_id, node_run_id, "intent", 1, "finding", severity="warn"
    )
    later_run, later_node_run = _run_with_node_run(db_path, store)
    insert_audit_verdict(
        store, later_run, later_node_run, "intent", 1, "cached", severity="warn",
        cached_from_node_run_id=source["node_run_id"],
    )  # fmt: skip
    conn = sqlite3.connect(db_path)
    conn.execute("ALTER TABLE node_run_audit_verdicts DROP COLUMN cached_verdict")
    conn.commit()
    conn.close()

    migrated = RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    [cached] = _verdicts(migrated, "audited_run_id", later_run)
    [audited] = _verdicts(migrated, "audited_run_id", run_id)
    assert cached["cached_verdict"] == "finding"
    assert audited["cached_verdict"] is None


def test_audit_cost_is_recorded_once_per_execution(db_path: Path, store: RunMonitorStore) -> None:
    """arch-002: one auditor session judges every scope, so its cost is the execution's."""
    run_id, node_run_id = _run_with_node_run(db_path, store)
    record_audit_cost(store, run_id, node_run_id, "auditor-1", {"input": 10, "output": 5})
    record_audit_cost(store, run_id, node_run_id, "auditor-2", {"input": 99, "output": 99})

    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT audit_node_run_id, audit_input_tokens, audit_output_tokens, "
        "audit_cache_read_tokens FROM node_run_audit_costs WHERE node_run_id = ?",
        (node_run_id,),
    ).fetchall()
    conn.close()
    assert rows == [("auditor-1", 10, 5, None)]


def test_database_with_per_verdict_audit_tokens_moves_them_to_the_execution(
    db_path: Path, store: RunMonitorStore
) -> None:
    """An older store measured one session per scope; the execution's cost is their sum."""
    run_id, node_run_id = _run_with_node_run(db_path, store)
    conn = sqlite3.connect(db_path)
    conn.executescript(
        "DROP TABLE node_run_audit_costs;"
        + "".join(
            f"ALTER TABLE node_run_audit_verdicts ADD COLUMN {column} INTEGER;"
            for column in (
                "audit_input_tokens",
                "audit_output_tokens",
                "audit_cache_creation_tokens",
                "audit_cache_read_tokens",
                "audit_thinking_tokens",
            )
        )
    )
    conn.commit()
    conn.close()
    for scope, tokens in (("intent", 30), ("fit", 12)):
        verdict = insert_audit_verdict(
            store, run_id, node_run_id, scope, 1, "pass", audit_node_run_id=f"auditor-{scope}"
        )
        conn = sqlite3.connect(db_path)
        conn.execute(
            "UPDATE node_run_audit_verdicts SET audit_input_tokens = ? WHERE id = ?",
            (tokens, verdict["id"]),
        )
        conn.commit()
        conn.close()

    RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    assert "audit_input_tokens" not in _columns(db_path, "node_run_audit_verdicts")
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT audit_input_tokens, audit_output_tokens FROM node_run_audit_costs "
        "WHERE node_run_id = ?",
        (node_run_id,),
    ).fetchone()
    conn.close()
    assert row == (42, None)


def test_cache_entry_is_keyed_by_inputs_digest_too(db_path: Path, store: RunMonitorStore) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    verdict = insert_audit_verdict(
        store, run_id, node_run_id, "intent", 1, "pass", inputs_digest="d1"
    )
    upsert_audit_cache(store, "hash-1", "intent", 1, verdict["id"], 1, "d1")

    assert verdict["inputs_digest"] == "d1"
    assert get_audit_cache(store, "hash-1", "intent", 1, "d1")["inputs_digest"] == "d1"
    assert get_audit_cache(store, "hash-1", "intent", 1, "d2") is None
    assert get_audit_cache(store, "hash-1", "intent", 1) is None


def test_run_audit_upsert_keeps_unset_fields(db_path: Path, store: RunMonitorStore) -> None:
    run_id, _ = _run_with_node_run(db_path, store)
    assert get_run_audit(store, run_id) is None

    created = upsert_run_audit(
        store, run_id, "pending", scopes=["intent"], agent_sample=3, items_total=4, items_done=0
    )
    assert created["status"] == "pending"
    assert created["scopes"] == ["intent"]

    updated = upsert_run_audit(store, run_id, "running", items_done=2)
    assert updated["status"] == "running"
    assert updated["items_total"] == 4
    assert updated["items_done"] == 2
    assert updated["scopes"] == ["intent"]
    assert updated["created_at"] == created["created_at"]

    failed = upsert_run_audit(store, run_id, "unavailable", status_reason="no binding")
    assert failed["status_reason"] == "no binding"
    assert get_run_audit(store, run_id)["status"] == "unavailable"


def test_run_audit_rejects_an_unknown_status(db_path: Path, store: RunMonitorStore) -> None:
    run_id, _ = _run_with_node_run(db_path, store)
    with pytest.raises(sqlite3.IntegrityError):
        upsert_run_audit(store, run_id, "bogus")


def test_verdicts_are_stored_and_listed(db_path: Path, store: RunMonitorStore) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    finding = insert_audit_verdict(
        store,
        run_id,
        node_run_id,
        "efficiency",
        1,
        "finding",
        severity="warn",
        reason="reads the whole repo",
        origin="projection_or_topology",
        handbook_rule="context-mode",
        proposal="narrow the context",
        evidence=["turn:3", "offered_context:prefix"],
        audit_node_run_id="auditor-1",
    )
    insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")

    assert finding["evidence"] == ["turn:3", "offered_context:prefix"]
    assert finding["audit_node_run_id"] == "auditor-1"
    assert "audit_usage" not in finding  # the cost is the execution's, not a verdict's
    assert [v["scope"] for v in _verdicts(store, "audited_run_id", run_id)] == [
        "efficiency",
        "intent",
    ]
    assert [v["scope"] for v in _verdicts(store, "node_run_id", node_run_id)] == [
        "efficiency",
        "intent",
    ]
    assert _verdicts(store, "node_run_id", "missing") == []


def test_one_verdict_per_execution_and_scope(db_path: Path, store: RunMonitorStore) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")
    with pytest.raises(sqlite3.IntegrityError):
        insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")


@pytest.mark.parametrize(
    "overrides",
    [{"verdict": "bogus"}, {"severity": "bogus"}, {"origin": "bogus"}],
)
def test_verdict_vocabulary_is_enforced(
    db_path: Path, store: RunMonitorStore, overrides: dict
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    arguments = {"verdict": "finding", **overrides}
    verdict = arguments.pop("verdict")
    with pytest.raises(sqlite3.IntegrityError):
        insert_audit_verdict(store, run_id, node_run_id, "intent", 1, verdict, **arguments)


def test_cache_entry_is_keyed_by_hash_scope_and_version(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    verdict = insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")
    assert get_audit_cache(store, "hash-1", "intent", 1) is None

    upsert_audit_cache(store, "hash-1", "intent", 1, verdict["id"], 1)
    upsert_audit_cache(store, "hash-1", "intent", 1, verdict["id"], 3)

    entry = get_audit_cache(store, "hash-1", "intent", 1)
    assert entry["sample_count"] == 3
    assert entry["verdict"]["id"] == verdict["id"]
    assert get_audit_cache(store, "hash-1", "intent", 2) is None
    assert get_audit_cache(store, "hash-1", "fit", 1) is None


def test_pruning_an_execution_drops_its_verdicts_and_cache_entries(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    IdentityStore(db_path).transition_node_run(node_run_id, "completed")
    other_node_run = IdentityStore(db_path).create_node_run(run_id, node_id="m", node_type="agent")
    kept = insert_audit_verdict(store, run_id, other_node_run["id"], "intent", 1, "pass")
    dropped = insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")
    upsert_audit_cache(store, "hash-1", "intent", 1, dropped["id"], 1)
    upsert_audit_cache(store, "hash-2", "intent", 1, kept["id"], 1)

    assert prune_to_cap(db_path, cap_bytes=0) == 1

    assert _verdicts(store, "node_run_id", node_run_id) == []
    assert get_audit_cache(store, "hash-1", "intent", 1) is None
    # The still-running execution is never pruned, so its verdict and cache survive.
    assert len(_verdicts(store, "node_run_id", other_node_run["id"])) == 1
    assert get_audit_cache(store, "hash-2", "intent", 1) is not None


# --- REQ-PIPELINE-152: deep-audit storage -------------------------------------------------


def _standing(store: RunMonitorStore, definition_hash: str) -> dict[str, str]:
    """The standing deep verdict ids of a definition, with every scope at version 1."""
    with store.open_read_connection() as conn:
        return standing_deep_verdict_ids(conn, definition_hash, {scope: 1 for scope in SCOPES})


def _linked_executions(db_path: Path, verdict_id: str) -> list[str]:
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute(
            "SELECT node_run_id FROM deep_verdict_executions WHERE verdict_id = ? ORDER BY position",
            (verdict_id,),
        ).fetchall()
    return [node_run_id for (node_run_id,) in rows]


def _deep_plan(store: RunMonitorStore, **overrides: object) -> dict:
    arguments: dict = {
        "project_id": "proj-1",
        "pipeline_id": "pipe-A",
        "plan": {"items": [{"node": "n", "estimate_tokens": 100}], "already_judged": []},
        "cap_tokens": 500,
        "evidence_fingerprint": "fp-1",
    }
    arguments.update(overrides)
    return store.create_deep_audit_plan(**arguments)


def test_deep_audit_tables_and_verdict_column_exist(db_path: Path, store: RunMonitorStore) -> None:
    assert {"id", "status", "plan", "cap_tokens", "approved_cap_tokens", "not_covered"} <= _columns(
        db_path, "deep_audit_plans"
    )
    assert {"deep_audit_id", "node_identity", "model_tier"} <= _columns(db_path, "deep_audit_costs")
    assert "deep_audit_id" in _columns(db_path, "node_run_audit_verdicts")
    assert {"verdict_id", "node_run_id"} <= _columns(db_path, "deep_verdict_executions")


def test_legacy_database_gains_deep_audit_storage_idempotently(db_path: Path) -> None:
    RunMonitorStore(db_path)
    conn = sqlite3.connect(db_path)
    conn.executescript(
        "DROP TABLE deep_verdict_executions; DROP TABLE deep_audit_costs; DROP TABLE deep_audit_plans;"
        "DROP INDEX idx_audit_verdicts_per_run_scope; DROP INDEX idx_audit_verdicts_deep_scope;"
        "ALTER TABLE node_run_audit_verdicts DROP COLUMN deep_audit_id;"
    )
    conn.commit()
    conn.close()

    legacy_store = RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    assert "deep_audit_id" in _columns(db_path, "node_run_audit_verdicts")
    assert _deep_plan(legacy_store)["status"] == "proposed"


def test_deep_audit_plan_lifecycle(store: RunMonitorStore) -> None:
    plan = _deep_plan(store)
    assert plan["status"] == "proposed"
    assert plan["plan"]["items"][0]["node"] == "n"
    assert plan["approved_cap_tokens"] is None
    assert plan["not_covered"] == []

    updated = store.update_deep_audit_plan(
        plan["id"],
        status="approved",
        approved_cap_tokens=300,
        dropped_nodes=["m"],
    )
    assert updated["status"] == "approved"
    assert updated["approved_cap_tokens"] == 300
    assert updated["dropped_nodes"] == ["m"]

    finished = store.update_deep_audit_plan(
        plan["id"],
        status="completed",
        audit_run_id=None,
        not_covered=[{"node": "m", "reason": "spend cap"}],
        status_reason="done",
    )
    assert finished["not_covered"] == [{"node": "m", "reason": "spend cap"}]
    assert finished["approved_cap_tokens"] == 300
    assert store.get_deep_audit_plan(plan["id"])["status"] == "completed"
    assert store.get_deep_audit_plan("missing") is None


def test_deep_audit_plan_rejects_unknown_status_and_field(store: RunMonitorStore) -> None:
    plan = _deep_plan(store)
    with pytest.raises(sqlite3.IntegrityError):
        store.update_deep_audit_plan(plan["id"], status="bogus")
    with pytest.raises(ValueError):
        store.update_deep_audit_plan(plan["id"], not_a_field=1)


def test_deep_audit_plans_are_listed_by_pipeline_and_status(store: RunMonitorStore) -> None:
    first = _deep_plan(store)
    second = _deep_plan(store, pipeline_id="pipe-B")
    store.update_deep_audit_plan(first["id"], status="superseded", superseded_by=second["id"])

    assert [p["id"] for p in store.list_deep_audit_plans(pipeline_id="pipe-A")] == [first["id"]]
    assert [p["id"] for p in store.list_deep_audit_plans(status="proposed")] == [second["id"]]
    assert len(store.list_deep_audit_plans(project_id="proj-1")) == 2


def test_deep_audit_cost_is_keyed_by_the_deep_audit_and_leaves_run_costs_alone(
    db_path: Path, store: RunMonitorStore
) -> None:
    plan = _deep_plan(store)
    store.record_deep_audit_session(
        plan["id"],
        "node-identity-1",
        {"input": 10, "output": 5, "cache_creation": None, "cache_read": 3, "thinking": 1},
        audit_node_run_id="anr-1",
        definition_hash="hash-1",
        model_tier="sonnet",
    )
    costs = store.list_deep_audit_costs(plan["id"])
    assert len(costs) == 1
    assert costs[0]["node_identity"] == "node-identity-1"
    assert costs[0]["input_tokens"] == 10
    assert costs[0]["cache_creation_tokens"] is None
    conn = sqlite3.connect(db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM node_run_audit_costs").fetchone()[0] == 0
    finally:
        conn.close()


def test_deep_verdict_links_every_execution_and_is_found_by_definition_hash(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, first_node_run = _run_with_node_run(db_path, store)
    second = IdentityStore(db_path).create_node_run(run_id, node_id="n", node_type="agent")
    plan = _deep_plan(store)

    verdict = insert_deep_verdict(
        store,
        plan["id"],
        [first_node_run, second["id"]],
        "intent",
        "finding",
        definition_hash="hash-1",
        severity="warn",
        reason="drifts",
    )

    assert verdict["deep_audit_id"] == plan["id"]
    assert verdict["node_run_id"] == first_node_run
    assert verdict["audited_run_id"] == run_id
    assert _linked_executions(db_path, verdict["id"]) == [first_node_run, second["id"]]
    assert _standing(store, "hash-1") == {"intent": verdict["id"]}
    assert _standing(store, "hash-other") == {}
    # A per-run cache entry (non-empty digest) is not a deep verdict.
    assert get_audit_cache(store, "hash-1", "intent", 1, "digest") is None


def test_one_verdict_per_scope_holds_within_each_audit(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    plan = _deep_plan(store)
    insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")
    insert_deep_verdict(store, plan["id"], [node_run_id], "intent", definition_hash="h")

    with pytest.raises(sqlite3.IntegrityError):
        insert_audit_verdict(store, run_id, node_run_id, "intent", 1, "pass")
    with pytest.raises(sqlite3.IntegrityError):
        insert_deep_verdict(store, plan["id"], [node_run_id], "intent", definition_hash="h")


def test_database_with_one_verdict_per_execution_and_scope_is_rebuilt_keeping_its_rows(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    first_plan = _deep_plan(store)
    historic = insert_audit_verdict(store, run_id, node_run_id, "fit", 1, "pass", reason="old")
    deep = insert_deep_verdict(
        store, first_plan["id"], [node_run_id], "intent", definition_hash="hash-1"
    )
    _restore_unique_execution_and_scope(db_path)

    migrated = RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    kept = _verdicts(migrated, "node_run_id", node_run_id)
    assert kept == [historic, deep]
    assert _standing(migrated, "hash-1") == {"intent": deep["id"]}
    again = insert_deep_verdict(
        migrated, _deep_plan(migrated)["id"], [node_run_id], "intent", definition_hash="hash-1"
    )
    assert _standing(migrated, "hash-1") == {"intent": again["id"]}
    conn = sqlite3.connect(db_path)
    try:
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        conn.close()


def _restore_unique_execution_and_scope(db_path: Path) -> None:
    """Give the verdict table the table-level constraint it had before REQ-PIPELINE-152."""
    conn = sqlite3.connect(db_path)
    try:
        (table_sql,) = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'node_run_audit_verdicts'"
        ).fetchone()
        if "UNIQUE (node_run_id, scope)" not in table_sql:
            body = table_sql[table_sql.index("(") : table_sql.rindex(")")]
            conn.executescript(
                f"CREATE TABLE old_verdicts {body}, UNIQUE (node_run_id, scope));"
                "INSERT INTO old_verdicts SELECT * FROM node_run_audit_verdicts;"
                "DROP TABLE node_run_audit_verdicts;"
                "ALTER TABLE old_verdicts RENAME TO node_run_audit_verdicts;"
            )
    finally:
        conn.close()


def test_deep_verdict_needs_an_execution(store: RunMonitorStore) -> None:
    plan = _deep_plan(store)
    with pytest.raises(ValueError):
        insert_deep_verdict(store, plan["id"], [], "intent", definition_hash="h")


def test_pruning_an_execution_keeps_the_deep_verdicts_that_rest_on_it(
    db_path: Path, store: RunMonitorStore
) -> None:
    run_id, node_run_id = _run_with_node_run(db_path, store)
    IdentityStore(db_path).transition_node_run(node_run_id, "completed")
    plan = _deep_plan(store)
    verdict = insert_deep_verdict(
        store, plan["id"], [node_run_id], "intent", definition_hash="hash-1"
    )

    assert prune_to_cap(db_path, cap_bytes=0) == 1

    # A deep verdict belongs to the definition: it stands until that changes.
    assert _linked_executions(db_path, verdict["id"]) == [node_run_id]
    assert _standing(store, "hash-1") == {"intent": verdict["id"]}


def test_a_deep_verdict_of_an_outdated_scope_version_no_longer_stands(
    db_path: Path, store: RunMonitorStore
) -> None:
    _run_id, node_run_id = _run_with_node_run(db_path, store)
    plan = _deep_plan(store)
    for scope in ("intent", "fit"):
        insert_deep_verdict(store, plan["id"], [node_run_id], scope, definition_hash="h")

    with store.open_read_connection() as conn:
        standing = list_deep_verdicts_for_definition_hash(conn, "h", {"intent": 2, "fit": 1})

    assert [verdict["scope"] for verdict in standing] == ["fit"]


@pytest.mark.parametrize("status", ["pending", "running"])
def test_a_per_run_audit_left_unfinished_is_settled_when_the_database_is_opened(
    db_path: Path, store: RunMonitorStore, status: str
) -> None:
    run_id, _ = _run_with_node_run(db_path, store)
    finished_run_id, _ = _run_with_node_run(db_path, store)
    upsert_run_audit(store, run_id, status)
    upsert_run_audit(store, finished_run_id, "completed")

    reopened = RunMonitorStore(db_path)

    settled = get_run_audit(reopened, run_id)
    assert settled["status"] == "unavailable"
    assert "deep-audit" in settled["status_reason"]
    assert get_run_audit(reopened, finished_run_id)["status"] == "completed"
