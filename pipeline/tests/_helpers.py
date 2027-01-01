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

"""Shared runtime test helpers for the pipeline test suite.

Single home for the workspace-/store-/binding-construction helpers that were
previously copy-pasted across ``test_engine.py``, ``test_review.py``, and
``test_cli.py``, plus the ordered HITL resolver that replaces per-file
raw-SQLite background-thread boilerplate. The ordered HITL resolver is the same
:class:`~tests.e2e.harness.ScriptedHitlResolver` used by the e2e harness,
re-exported here so unit tests can share it.
"""

import json
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import yaml

from artalized_pipeline.assistant_backends import (
    ClaudeCompatibleCliBackend,
    registered_backend,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.state import SQLiteStateStore
from tests.e2e.harness import ScriptedHitlResolver

__all__ = [
    "register_cli_double",
    "patched_agent_spawn",
    "ScriptedHitlResolver",
    "make_store",
    "make_identity_store",
    "register",
    "write_contract",
    "write_model_mapping",
    "write_pipeline",
    "write_binding",
    "write_default_binding",
    "minimal_pipeline",
    "write_yaml",
    "add_linked_worktree",
    "is_running",
]


def make_store(tmp_path: Path) -> SQLiteStateStore:
    """Return an :class:`SQLiteStateStore` rooted at ``tmp_path/state.db``."""
    return SQLiteStateStore(tmp_path / "state.db")


def make_identity_store(tmp_path: Path) -> IdentityStore:
    """Return an :class:`IdentityStore` rooted at ``tmp_path/identity.db``."""
    return IdentityStore(tmp_path / "identity.db")


def register(store: SQLiteStateStore, pipeline_id: str, project: str = "/proj/x") -> None:
    """Register a pipeline run in the state store."""
    store.register_pipeline(pipeline_id, project)


def write_contract(workspace: Path, node_name: str, data: dict | None = None) -> None:
    """Write ``.artalized/nodes/<node_name>/contract.json``."""
    node_dir = workspace / ".artalized" / "nodes" / node_name
    node_dir.mkdir(parents=True, exist_ok=True)
    (node_dir / "contract.json").write_text(json.dumps(data or {}))


def write_model_mapping(workspace: Path, data: dict | None = None) -> None:
    """Write ``.artalized/llm_model_mapping.json``."""
    artalized_dir = workspace / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    mapping = data or {
        "haiku": "claude-haiku-5-5",
        "sonnet": "claude-sonnet-5-5",
        "opus": "claude-opus-5-5",
    }
    (artalized_dir / "llm_model_mapping.json").write_text(json.dumps(mapping))


_REPO_ROOT = Path(__file__).resolve().parents[2]


def install_deployed_manifests(workspace: Path, pack_dir: Path) -> None:
    """Copy each deployed fragment manifest a pack's pipelines record into ``workspace``.

    A projected pipeline's provenance names the deployed manifest it was
    generated from and that manifest's build identity, and startup refuses the
    pipeline unless the workspace's manifest carries the same identity
    (REQ-EXTENSION-054 AC-003). A real workspace has the deploy's manifests;
    a scratch workspace gets this repository's own.
    """
    for pipeline_yaml in pack_dir.glob("pipelines/*.yaml"):
        document = yaml.safe_load(pipeline_yaml.read_text())
        provenance = (document or {}).get("pipeline", document or {}).get("provenance") or {}
        manifest = provenance.get("manifest") if isinstance(provenance, dict) else None
        if not manifest or not (_REPO_ROOT / manifest).is_file():
            continue
        target = workspace / manifest
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(_REPO_ROOT / manifest, target)


def stub_declared_instruction_files_for_pack(workspace: Path, pack_dir: Path) -> None:
    """Write a placeholder file for every instruction file a pack's pipelines declare.

    Startup refuses an isolated pipeline whose declared instruction file matches nothing in the
    workspace (REQ-PIPELINE-085), so a fixture workspace standing in for a deployment needs the
    PRD, the TRD and a coding rule a pipeline declares. A glob entry gets one file named
    ``stub.md`` inside its directory; content is a placeholder.
    """
    for pipeline_yaml in pack_dir.glob("pipelines/*.yaml"):
        document = yaml.safe_load(pipeline_yaml.read_text()) or {}
        pipeline = document.get("pipeline", document)
        declared = list(pipeline.get("instruction_files") or [])
        for node in (pipeline.get("nodes") or {}).values():
            declared.extend(node.get("instruction_files") or [])
        for entry in declared:
            target = workspace / entry.replace("*", "stub")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.touch()


def stub_resolved_fragments_for_pack(workspace: Path, pack_dir: Path) -> None:
    """Populate ``.acme/fragments/`` with a stub file per bundle reference.

    A projected agent node bundle's ``node.yaml`` names a ``fragment:``
    reference that pipeline startup validates against the workspace's
    ``.acme/fragments/`` tree (doc/fragment-contract.md, AC-006). A
    workspace fixture standing in for a real deployment -- one that already
    writes ``.artalized/llm_model_mapping.json`` and bindings a real deploy
    would produce -- needs a stand-in fragment tree too, or every agent node
    under *pack_dir* refuses pipeline startup for want of a fragment file
    this test has no reason to care about the content of. Content is a
    placeholder: callers asserting startup/resolution behavior, not fragment
    text, are the only consumers of this helper.

    A bundle that runs one segment of its fragment (``segment``/``excise_lines``,
    doc/fragment-contract.md section 8) is only startable when the host stub
    carries every boundary text exactly once, in order, plus every excised line,
    so the stub host is composed from those declarations rather than written as
    one placeholder line.
    """
    install_deployed_manifests(workspace, pack_dir)
    stub_declared_instruction_files_for_pack(workspace, pack_dir)
    fragments_root = workspace / ".acme" / "fragments"
    hosts: dict[str, list[tuple[str | None, str | None]]] = {}
    excised: dict[tuple[str, str | None], list[str]] = {}
    excised_fragments: dict[tuple[str, str | None], list[str]] = {}
    for node_yaml in pack_dir.glob("nodes/*/*/node.yaml"):
        data = yaml.safe_load(node_yaml.read_text())
        if isinstance(data, dict):
            for included in data.get("include_fragments") or []:
                _write_stub_fragment(
                    fragments_root / included, f"Stub included fragment {included}.\n"
                )
        fragment = data.get("fragment") if isinstance(data, dict) else None
        if fragment is None:
            continue
        segment = data.get("segment") or {}
        before = segment.get("before")
        if isinstance(before, list):
            before = before[0] if before else None
        hosts.setdefault(fragment, []).append((segment.get("after"), before))
        excised_fragments.setdefault((fragment, segment.get("after")), []).extend(
            data.get("excise_fragments") or []
        )
        excised.setdefault((fragment, segment.get("after")), []).extend(
            data.get("excise_lines") or []
        )
    for fragment, segments in hosts.items():
        boundaries = _ordered_boundaries(segments)
        for boundary in boundaries:
            _write_stub_fragment(fragments_root / boundary, f"Stub boundary {boundary}.\n")
        lines: list[str] = []
        for after in (None, *boundaries):
            if after is not None:
                lines.append(f"Stub boundary {after}.")
            lines.append("Stub resolved fragment text for test purposes only.")
            # A node and its non-interactive twin share one segment, so each excised
            # reference is listed once per bundle; the host carries it once.
            for excised_fragment in dict.fromkeys(excised_fragments.get((fragment, after), [])):
                _write_stub_fragment(
                    fragments_root / excised_fragment, f"Stub excised step {excised_fragment}.\n"
                )
                lines.append(f"Stub excised step {excised_fragment}.")
            lines += [
                f"- {marker} (stub hand-off line)"
                for marker in dict.fromkeys(excised.get((fragment, after), []))
            ]
        _write_stub_fragment(fragments_root / fragment, "\n".join(lines) + "\n")


def _ordered_boundaries(segments: list[tuple[str | None, str | None]]) -> list[str]:
    """Return a host's boundary references in text order, from its segments' ``(after, before)`` pairs."""
    following = {after: before for after, before in segments}
    ordered: list[str] = []
    current = following.get(None)
    while current is not None and current not in ordered:
        ordered.append(current)
        current = following.get(current)
    leftovers = sorted(
        {bound for pair in segments for bound in pair if bound is not None} - set(ordered)
    )
    return ordered + leftovers


def _write_stub_fragment(destination: Path, text: str) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.is_file():
        destination.write_text(text)


def write_pipeline(root: Path, config: dict) -> Path:
    """Write a pipeline YAML to *root* and auto-create a matching default binding.

    REQ-PIPELINE-039: tests that exercise ``validate_pipeline_startup`` /
    ``run_pipeline`` against pipelines with workflow/logic nodes require a
    binding file. To keep tests focused on parsing/runtime behaviour rather
    than binding boilerplate, this helper scans the pipeline body for
    workflow/logic nodes with ``contract:`` values and writes a default
    binding that maps each contract to a bare skill of the same name. Tests
    that need a non-default binding write one explicitly via
    :func:`write_default_binding` BEFORE calling this helper; it does not
    overwrite an existing binding file.
    """
    pipeline_path = root / "pipeline.yaml"
    pipeline_path.write_text(yaml.dump(config))

    pipeline_body = config.get("pipeline") if isinstance(config, dict) else None
    if not isinstance(pipeline_body, dict):
        return pipeline_path
    pipeline_id = pipeline_body.get("id")
    if not isinstance(pipeline_id, str) or not pipeline_id:
        return pipeline_path
    profile = pipeline_body.get("binding_profile", "default")
    if not isinstance(profile, str) or not profile.strip():
        profile = "default"
    binding_path = root / ".artalized" / "bindings" / (f"{pipeline_id}.{profile}.binding.yaml")
    if binding_path.exists():
        return pipeline_path
    nodes_map = pipeline_body.get("nodes") or {}
    if not isinstance(nodes_map, dict):
        return pipeline_path
    resolve: dict[str, str] = {}
    launches_ai_tool = False
    for node_def in nodes_map.values():
        if not isinstance(node_def, dict):
            continue
        if node_def.get("type") in ("agent", "agent_router"):
            launches_ai_tool = True
        if node_def.get("type") not in ("agent", "agent_router"):
            continue
        contract = node_def.get("contract")
        if isinstance(contract, str) and contract.strip():
            resolve[contract.strip()] = contract.strip()
    # An agent/logic node with no contract (inline `prompt:`) still needs an
    # `ai_tool`, which the engine refuses to start without (REQ-UI-107 AC-4).
    if resolve or launches_ai_tool:
        write_binding(root, pipeline_id, profile, resolve)
    return pipeline_path


def minimal_pipeline(nodes: dict, **kwargs) -> dict:
    """Build a minimal valid pipeline dict (REQ-PIPELINE-005 mapping form).

    REQ-PIPELINE-039: ``ai_tool`` is no longer accepted at the pipeline level;
    it comes from the active binding file. Tests that only exercise
    parsing/structural validation can omit binding setup since the engine
    only resolves bindings for pipelines that contain workflow/logic
    nodes.
    """
    cfg: dict = {"id": "test-pipeline", "nodes": nodes}
    cfg.update(kwargs)
    return {"pipeline": cfg}


def write_yaml(root: Path, data: dict) -> Path:
    """Write *data* as YAML to ``root/pipeline.yaml`` and return the path."""
    path = root / "pipeline.yaml"
    path.write_text(yaml.dump(data))
    return path


def write_default_binding(
    root: Path,
    contracts_to_skills: dict[str, str],
    pipeline_id: str = "test-pipeline",
    ai_tool: str = "claude",
) -> Path:
    """Convenience: write a ``default`` binding for the pipeline under test.

    REQ-PIPELINE-039: tests that exercise ``validate_pipeline_startup`` on
    pipelines with workflow/logic nodes need a binding file. Most tests only
    care that the resolution succeeds; this helper accepts a simple
    ``contract -> skill`` map.
    """
    return write_binding(root, pipeline_id, "default", contracts_to_skills, ai_tool=ai_tool)


def write_binding(
    root: Path,
    pipeline_id: str,
    profile: str,
    resolve: dict[str, str],
    ai_tool: str = "claude",
) -> Path:
    """Write a binding file at ``root/.artalized/bindings/`` and return its path.

    REQ-PIPELINE-039 helper: tests that exercise workflow/logic nodes need a
    binding to satisfy startup validation. The binding directory is created
    if absent.
    """
    bindings_dir = root / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    body = {
        "binding": {
            "pipeline": pipeline_id,
            "profile": profile,
            "ai_tool": ai_tool,
            "resolve": resolve,
        }
    }
    binding_path = bindings_dir / f"{pipeline_id}.{profile}.binding.yaml"
    binding_path.write_text(yaml.dump(body))
    return binding_path


@contextmanager
def register_cli_double(name: str) -> Iterator[ClaudeCompatibleCliBackend]:
    """Register a Claude-shaped CLI double as an assistant backend for a test.

    Startup validation refuses an ``ai_tool`` that names no registered backend,
    so a test that drives a stub executable through the engine registers it here.
    """
    with registered_backend(ClaudeCompatibleCliBackend(executable=name)) as backend:
        yield backend


@contextmanager
def patched_agent_spawn(
    stdout: str = "", returncode: int = 0, stderr: str = ""
) -> Iterator[AsyncMock]:
    """Replace the sandbox spawn that every agent invocation's stream parser uses.

    The one stream parser reads the tool's stdout line by line from a spawned
    process, so an agent test supplies ``stdout`` here instead of patching the
    blocking ``run_extension``. The yielded mock records the call exactly as
    ``run_extension`` did: ``call_args[0]`` is ``(argv, policy)``.
    """

    def _lines(text: str) -> list[bytes]:
        return [line.encode() for line in text.splitlines(keepends=True)] + [b""]

    stdout_lines = iter(_lines(stdout))
    stderr_lines = iter(_lines(stderr))

    async def _read_stdout() -> bytes:
        return next(stdout_lines, b"")

    async def _read_stderr() -> bytes:
        return next(stderr_lines, b"")

    proc = MagicMock(returncode=returncode, pid=None)
    proc.stdout.readline = _read_stdout
    proc.stderr.readline = _read_stderr
    proc.wait = AsyncMock(return_value=returncode)
    with patch(
        "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
    ) as spawn:
        yield spawn


def is_running(pid: int) -> bool:
    """Whether ``pid`` is a running process (a zombie awaiting reaping is not running)."""
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except (FileNotFoundError, ProcessLookupError):
        return False
    return state != "Z"


def add_linked_worktree(repository: Path, name: str = "feature") -> Path:
    """Return a linked git worktree at ``<repository>/.worktrees/<name>``.

    Initializes ``repository`` as a git repository when it is not one yet, so a
    workspace fixture can gain a worktree the way a run does mid-way.
    """
    environment = {
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.invalid",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.invalid",
        "HOME": str(repository),
        "PATH": "/usr/bin:/bin",
    }

    def git(*arguments: str) -> None:
        subprocess.run(
            ["git", "-c", "commit.gpgsign=false", "-C", str(repository), *arguments],
            check=True,
            capture_output=True,
            env=environment,
        )

    if not (repository / ".git").exists():
        git("init", "-q")
        git("commit", "-q", "--allow-empty", "-m", "initial")
    worktree = repository / ".worktrees" / name
    git("worktree", "add", "-q", str(worktree), "-b", name)
    return worktree
