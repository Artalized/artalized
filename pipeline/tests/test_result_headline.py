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

"""Tests for the ``result:`` node flag and the ``headline`` stream.

Covers parsing of the two new node fields, run-result resolution (declared
result nodes with traversed-sink fallback and subpipeline scoping), and
headline emission (declarative field at node start, runtime headline file),
all persisted on the existing node output chunk channel.
"""

import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import (
    HEADLINE_FILE_ENV_VAR,
    execute_script_node,
)

# ---------------------------------------------------------------------------
# Model defaults
# ---------------------------------------------------------------------------


def test_result_defaults_to_false() -> None:
    node = PipelineNode(id="x", type=NodeType.SCRIPT, script="echo hi")
    assert node.result is False


def test_headline_defaults_to_none() -> None:
    node = PipelineNode(id="x", type=NodeType.SCRIPT, script="echo hi")
    assert node.headline is None


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def _load(tmp_path: Path, nodes: dict):
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    return load_pipeline_config(pipeline_path)


def test_parses_result_true(tmp_path: Path) -> None:
    config = _load(
        tmp_path,
        {"a": {"type": "script", "script": "a.sh", "result": True}},
    )
    assert config.nodes[0].result is True


def test_result_absent_parses_false(tmp_path: Path) -> None:
    config = _load(tmp_path, {"a": {"type": "script", "script": "a.sh"}})
    assert config.nodes[0].result is False


def test_result_non_boolean_rejected(tmp_path: Path) -> None:
    with pytest.raises(PipelineStartupError) as exc_info:
        _load(
            tmp_path,
            {"a": {"type": "script", "script": "a.sh", "result": "yes"}},
        )
    assert "'result' must be a boolean" in str(exc_info.value)


def test_multiple_result_marks_are_legal(tmp_path: Path) -> None:
    config = _load(
        tmp_path,
        {
            "a": {"type": "script", "script": "a.sh", "result": True},
            "b": {
                "type": "script",
                "script": "b.sh",
                "result": True,
                "input": {"upstream": "${nodes.a.output}"},
            },
        },
    )
    assert all(n.result for n in config.nodes)


def test_parses_headline_string(tmp_path: Path) -> None:
    config = _load(
        tmp_path,
        {"a": {"type": "script", "script": "a.sh", "headline": "Building"}},
    )
    assert config.nodes[0].headline == "Building"


def test_headline_empty_string_rejected(tmp_path: Path) -> None:
    with pytest.raises(PipelineStartupError) as exc_info:
        _load(
            tmp_path,
            {"a": {"type": "script", "script": "a.sh", "headline": "  "}},
        )
    assert "'headline' must be a non-empty string" in str(exc_info.value)


def test_headline_non_string_rejected(tmp_path: Path) -> None:
    with pytest.raises(PipelineStartupError) as exc_info:
        _load(
            tmp_path,
            {"a": {"type": "script", "script": "a.sh", "headline": 7}},
        )
    assert "'headline' must be a non-empty string" in str(exc_info.value)


def test_headline_bad_scope_fails_startup_validation(tmp_path: Path) -> None:
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "a": {
                    "type": "script",
                    "script": "a.sh",
                    "headline": "processing ${bogus.thing}",
                }
            }
        ),
    )
    with pytest.raises(PipelineStartupError) as exc_info:
        validate_pipeline_startup(tmp_path, pipeline_path)
    assert "headline" in str(exc_info.value)
    assert "bogus" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Headline stream: schema and seq allocation
# ---------------------------------------------------------------------------


def _seed_run(identity_store: IdentityStore, pipeline_id: str = "p") -> dict:
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return run


def test_headline_stream_value_accepted(tmp_path: Path) -> None:
    store = h.make_identity_store(tmp_path)
    run = _seed_run(store)
    nr = store.create_node_run(run["id"], "a")
    chunk = store.append_output_chunk(nr["id"], run["id"], None, "Building", stream="headline")
    assert chunk["stream"] == "headline"
    assert chunk["seq"] == 0


def test_unknown_stream_value_still_rejected(tmp_path: Path) -> None:
    store = h.make_identity_store(tmp_path)
    run = _seed_run(store)
    nr = store.create_node_run(run["id"], "a")
    with pytest.raises(sqlite3.IntegrityError):
        store.append_output_chunk(nr["id"], run["id"], None, "x", stream="bogus")


def test_auto_seq_continues_after_explicit_seq(tmp_path: Path) -> None:
    store = h.make_identity_store(tmp_path)
    run = _seed_run(store)
    nr = store.create_node_run(run["id"], "a")
    store.append_output_chunk(nr["id"], run["id"], 0, "first", stream="stdout")
    store.append_output_chunk(nr["id"], run["id"], 1, "second", stream="stdout")
    chunk = store.append_output_chunk(nr["id"], run["id"], None, "third", stream="headline")
    assert chunk["seq"] == 2


def test_headline_migration_widens_check_on_existing_db(tmp_path: Path) -> None:
    """A DB created with the two-stream CHECK is rebuilt to accept 'headline'."""
    store = h.make_identity_store(tmp_path)
    run = _seed_run(store)
    nr = store.create_node_run(run["id"], "a")
    store.append_output_chunk(nr["id"], run["id"], 0, "keep me", stream="stdout")

    # Regress the table to its pre-headline shape, preserving the row.
    db_path = tmp_path / "identity.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        BEGIN;
        CREATE TABLE chunks_old (
            id           TEXT PRIMARY KEY,
            node_run_id  TEXT NOT NULL REFERENCES node_runs (id),
            run_id       TEXT NOT NULL REFERENCES runs (id),
            seq          INTEGER NOT NULL,
            stream       TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr')),
            content      TEXT NOT NULL,
            created_at   TEXT NOT NULL,
            UNIQUE (node_run_id, seq)
        );
        INSERT INTO chunks_old SELECT * FROM node_run_output_chunks;
        DROP TABLE node_run_output_chunks;
        ALTER TABLE chunks_old RENAME TO node_run_output_chunks;
        COMMIT;
        """
    )
    conn.close()

    migrated = IdentityStore(db_path)
    chunk = migrated.append_output_chunk(nr["id"], run["id"], None, "Building", stream="headline")
    assert chunk["stream"] == "headline"
    rows = migrated.list_output_chunks(nr["id"])
    assert [r["content"] for r in rows] == ["keep me", "Building"]


# ---------------------------------------------------------------------------
# Declarative headline emission (engine, node start)
# ---------------------------------------------------------------------------


def _run_with_engine(tmp_path: Path, nodes: dict, pipeline_id: str = "hl-pipe"):
    """Run a pipeline with a patched executor; return (identity_store, run_id)."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, id=pipeline_id))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store, pipeline_id)

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        return f"out:{node.id}", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return identity_store, run["id"]


def test_declarative_headline_persisted_at_node_start(tmp_path: Path) -> None:
    identity_store, run_id = _run_with_engine(
        tmp_path,
        {"a": {"type": "script", "script": "a.sh", "headline": "Compiling sources"}},
    )
    chunks = identity_store.list_output_chunks_for_run(run_id)
    headlines = [c for c in chunks if c["stream"] == "headline"]
    assert [c["content"] for c in headlines] == ["Compiling sources"]


def test_declarative_headline_interpolates_variables(tmp_path: Path) -> None:
    h.write_model_mapping(tmp_path)
    pipeline_id = "hl-vars"
    pipeline = h.minimal_pipeline(
        {
            "a": {
                "type": "script",
                "script": "a.sh",
                "headline": "Deploying ${pipeline.target}",
            }
        },
        id=pipeline_id,
    )
    pipeline["pipeline"]["variables"] = {"target": "staging"}
    pipeline_path = h.write_pipeline(tmp_path, pipeline)
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store, pipeline_id)

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        return "ok", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    chunks = identity_store.list_output_chunks_for_run(run["id"])
    headlines = [c["content"] for c in chunks if c["stream"] == "headline"]
    assert headlines == ["Deploying staging"]


def test_multiline_interpolated_headline_collapsed_to_single_line(
    tmp_path: Path,
) -> None:
    """bug-004: an interpolated multi-line value must persist as one line.

    Node outputs are commonly multi-line; a headline chunk must stay
    single-line so the CLI's one-line-per-node rendering holds and the
    declarative path stays wire-identical with the runtime tailer's
    per-line behavior.
    """
    h.write_model_mapping(tmp_path)
    pipeline_id = "hl-multiline"
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "gather": {
                    "type": "script",
                    "script": "a.sh",
                    "outputs": {"output": {"type": "string"}},
                },
                "report": {
                    "type": "script",
                    "script": "b.sh",
                    "headline": "done: ${nodes.gather.output}",
                    "input": {"upstream": "${nodes.gather.output}"},
                },
            },
            id=pipeline_id,
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store, pipeline_id)

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        if node.id == "gather":
            # REQ-PIPELINE-034 AC-010: "gather" is referenced downstream via
            # ".output", so it needs a declared typed schema; its captured
            # output is therefore the JSON payload a real script would write
            # to $ARTALIZED_OUTPUT_FILE.
            return json.dumps({"output": "line one\n\nline two\n"}), None
        return "ok", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    chunks = identity_store.list_output_chunks_for_run(run["id"])
    headlines = [c["content"] for c in chunks if c["stream"] == "headline"]
    # REQ-PIPELINE-034 AC-010: "gather" is referenced downstream via ".output",
    # so it needs a declared typed schema; the headline resolver reads the
    # VALIDATED per-key value (the bare multi-line text, unwrapped from the
    # JSON payload) exactly as it did for the pre-034 implicit channel, so
    # bug-004's collapse-to-single-line behaviour is unchanged.
    assert headlines == ["done: line one line two"]
    assert all("\n" not in content for content in headlines)


def test_node_without_headline_emits_no_headline_chunk(tmp_path: Path) -> None:
    identity_store, run_id = _run_with_engine(
        tmp_path,
        {"a": {"type": "script", "script": "a.sh"}},
    )
    chunks = identity_store.list_output_chunks_for_run(run_id)
    assert [c for c in chunks if c["stream"] == "headline"] == []


# ---------------------------------------------------------------------------
# Runtime headline file (ARTALIZED_HEADLINE_FILE)
# ---------------------------------------------------------------------------


def test_runtime_headline_file_lines_persisted(tmp_path: Path) -> None:
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store)
    nr = identity_store.create_node_run(run["id"], "worker")
    node = PipelineNode(
        id="worker",
        type=NodeType.SCRIPT,
        script=(
            'printf "step one\\n" >> "$ARTALIZED_HEADLINE_FILE"; '
            'printf "step two\\n" >> "$ARTALIZED_HEADLINE_FILE"; '
            "echo done"
        ),
    )
    output = execute_script_node(
        node,
        tmp_path,
        run_id=run["id"],
        node_run_id=nr["id"],
        db_path=tmp_path / "identity.db",
    )
    assert "done" in output
    chunks = identity_store.list_output_chunks(nr["id"])
    headlines = [c["content"] for c in chunks if c["stream"] == "headline"]
    assert headlines == ["step one", "step two"]


def test_runtime_and_declarative_rows_are_wire_identical(tmp_path: Path) -> None:
    """Both emission paths produce the same persisted row shape."""
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store)
    nr_runtime = identity_store.create_node_run(run["id"], "runtime")
    node = PipelineNode(
        id="runtime",
        type=NodeType.SCRIPT,
        script='printf "same line\\n" >> "$ARTALIZED_HEADLINE_FILE"',
    )
    execute_script_node(
        node,
        tmp_path,
        run_id=run["id"],
        node_run_id=nr_runtime["id"],
        db_path=tmp_path / "identity.db",
    )
    nr_decl = identity_store.create_node_run(run["id"], "decl")
    identity_store.append_output_chunk(
        nr_decl["id"], run["id"], None, "same line", stream="headline"
    )

    runtime_row = identity_store.list_output_chunks(nr_runtime["id"])[0]
    decl_row = identity_store.list_output_chunks(nr_decl["id"])[0]
    for field in ("seq", "stream", "content"):
        assert runtime_row[field] == decl_row[field]


def test_headline_env_var_absent_for_unpersisted_run(tmp_path: Path) -> None:
    """Without run persistence the headline file is not exposed."""
    marker = tmp_path / "env_seen.txt"
    node = PipelineNode(
        id="probe",
        type=NodeType.SCRIPT,
        script=f'printenv {HEADLINE_FILE_ENV_VAR} > "{marker}" 2>/dev/null || true',
    )
    execute_script_node(node, tmp_path)
    assert marker.read_text().strip() == ""


# ---------------------------------------------------------------------------
# Run result resolution (declared marks + traversed-sink fallback)
# ---------------------------------------------------------------------------


def _run_for_result(
    tmp_path: Path,
    nodes: dict,
    outputs: dict[str, str] | None = None,
    pipeline_id: str = "result-pipe",
    typed_nodes: "set[str] | None" = None,
):
    """Run a pipeline with a patched executor; return the persisted run row.

    ``typed_nodes`` names the nodes whose ``outputs:`` block declares a typed
    schema in ``nodes`` (REQ-PIPELINE-034 AC-010 requires one for every script
    node referenced downstream via ``.output``) -- their mocked return value
    is JSON-wrapped (``{"output": <text>}``) to satisfy schema validation,
    matching what a real script's ``$ARTALIZED_OUTPUT_FILE`` payload would be.
    """
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, id=pipeline_id))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store, pipeline_id)
    outputs = outputs or {}
    typed_nodes = typed_nodes or set()

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        text = outputs.get(node.id, f"{node.id}-output")
        if node.id in typed_nodes:
            return json.dumps({"output": text}), None
        return text, None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return identity_store.get_run(run["id"])


def test_run_result_from_marked_terminal_node(tmp_path: Path) -> None:
    run = _run_for_result(
        tmp_path,
        {
            "gather": {
                "type": "script",
                "script": "a.sh",
                "outputs": {"output": {"type": "string"}},
            },
            "summarize": {
                "type": "script",
                "script": "b.sh",
                "result": True,
                "input": {"upstream": "${nodes.gather.output}"},
            },
        },
        outputs={"summarize": "the summary"},
        typed_nodes={"gather"},
    )
    assert run["result"] == "the summary"


def test_run_result_from_marked_non_sink_node(tmp_path: Path) -> None:
    """A result mark wins even when the node has traversed downstream edges."""
    run = _run_for_result(
        tmp_path,
        {
            "produce": {
                "type": "script",
                "script": "a.sh",
                "result": True,
                "outputs": {"output": {"type": "string"}},
            },
            "notify": {
                "type": "script",
                "script": "b.sh",
                "input": {"upstream": "${nodes.produce.output}"},
            },
        },
        outputs={"produce": "declared result", "notify": "side effect"},
        typed_nodes={"produce"},
    )
    # "produce" is both result-marked and referenced downstream via ".output",
    # so its declared typed schema (AC-010) makes its raw completed-node
    # output the JSON payload a real script would write to
    # $ARTALIZED_OUTPUT_FILE, not the bare value -- the run result mirrors
    # this node's raw completed output verbatim (REQ-PIPELINE-034 AC-004).
    assert run["result"] == json.dumps({"output": "declared result"})


def test_run_result_fallback_to_single_sink(tmp_path: Path) -> None:
    run = _run_for_result(
        tmp_path,
        {
            "first": {
                "type": "script",
                "script": "a.sh",
                "outputs": {"output": {"type": "string"}},
            },
            "last": {
                "type": "script",
                "script": "b.sh",
                "input": {"upstream": "${nodes.first.output}"},
            },
        },
        outputs={"first": "intermediate", "last": "final output"},
        typed_nodes={"first"},
    )
    assert run["result"] == "final output"


def test_run_result_fallback_joins_parallel_sinks(tmp_path: Path) -> None:
    run = _run_for_result(
        tmp_path,
        {
            "seed": {
                "type": "script",
                "script": "a.sh",
                "outputs": {"output": {"type": "string"}},
            },
            "left": {
                "type": "script",
                "script": "b.sh",
                "input": {"upstream": "${nodes.seed.output}"},
            },
            "right": {
                "type": "script",
                "script": "c.sh",
                "input": {"upstream": "${nodes.seed.output}"},
            },
        },
        outputs={"left": "left out", "right": "right out"},
        typed_nodes={"seed"},
    )
    assert run["result"] is not None
    assert "left out" in run["result"]
    assert "right out" in run["result"]


def test_run_result_only_traversed_branch_counts(tmp_path: Path) -> None:
    """The untraversed side of a logic split never surfaces as the result."""
    run = _run_for_result(
        tmp_path,
        {
            "decide": {
                "type": "agent_router",
                "contract": "test-contract",
                "additional_context": "pick a side",
            },
            "yes_path": {
                "type": "script",
                "script": "y.sh",
                "result": True,
                "input": {"upstream": "${nodes.decide.yes}"},
            },
            "no_path": {
                "type": "script",
                "script": "n.sh",
                "result": True,
                "input": {"upstream": "${nodes.decide.no}"},
            },
        },
        outputs={"decide": "yes", "yes_path": "took yes", "no_path": "took no"},
    )
    assert run["result"] == "took yes"


def test_run_result_fallback_when_only_consumers_are_when_skipped(
    tmp_path: Path,
) -> None:
    """bug-001: an edge into a ``when``-skipped consumer is not traversed.

    A producer whose only downstream consumers are skipped by a falsy
    ``when`` gate remains a sink, so the traversed-sink fallback resolves
    the run result to its output instead of recording no result at all.
    """
    artalized_dir = tmp_path / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "config.json").write_text(json.dumps({"enabled": False}))
    run = _run_for_result(
        tmp_path,
        {
            "produce": {
                "type": "script",
                "script": "a.sh",
                "outputs": {"output": {"type": "string"}},
            },
            "gated": {
                "type": "script",
                "script": "b.sh",
                "when": "config.enabled",
                "input": {"upstream": "${nodes.produce.output}"},
            },
        },
        outputs={"produce": "the real output", "gated": "never runs"},
        typed_nodes={"produce"},
    )
    # "produce" becomes the traversed-sink fallback (its only consumer is
    # when-skipped) and is referenced via ".output", so its declared typed
    # schema makes its raw completed output the JSON payload, not the bare
    # value (REQ-PIPELINE-034 AC-004/AC-010).
    assert run["result"] == json.dumps({"output": "the real output"})


def test_run_result_none_when_no_output_produced(tmp_path: Path) -> None:
    run = _run_for_result(
        tmp_path,
        {"only": {"type": "script", "script": "a.sh"}},
        outputs={"only": ""},
    )
    assert run["result"] is None


def test_subpipeline_result_mark_scopes_to_subpipeline(tmp_path: Path) -> None:
    """A result: true inside a subpipeline never surfaces as the parent's result."""
    import yaml as _yaml

    h.write_model_mapping(tmp_path)
    pipeline_id = "parent-pipe"
    sub_dir = tmp_path / ".artalized" / "pipelines"
    sub_dir.mkdir(parents=True, exist_ok=True)
    (sub_dir / "child.yaml").write_text(
        _yaml.dump(
            {
                "pipeline": {
                    "id": "child",
                    "nodes": {
                        "inner": {
                            "type": "script",
                            "script": "i.sh",
                            "result": True,
                        }
                    },
                }
            }
        )
    )
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "call": {"type": "pipeline", "pipeline": "child"},
                "wrap": {
                    "type": "script",
                    "script": "w.sh",
                    "input": {"upstream": "${nodes.call.output}"},
                },
            },
            id=pipeline_id,
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    run = _seed_run(identity_store, pipeline_id)

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        if node.id == "inner":
            return "inner marked output", None
        return f"{node.id}-output", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    row = identity_store.get_run(run["id"])
    # The parent's own sink resolves the result; the subpipeline's marked
    # node stays scoped to the subpipeline invocation.
    assert row["result"] == "wrap-output"


# ---------------------------------------------------------------------------
# The headline file as a sandbox channel
#
# The ``script`` node's grant is covered behaviourally above: without the
# headline file enumerated as a writable channel, the confined subprocess
# cannot append to it and the persisted-lines tests come up empty.
# ---------------------------------------------------------------------------
