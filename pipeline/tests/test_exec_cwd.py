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

"""exec_root threading: node subprocesses run in the caller's worktree.

These tests run real ``/bin/sh`` subprocesses (no mocking) so they assert the
actual working directory the node executes in, which is the whole point of the
definition-root / execution-root split (REQ-CLI-018 AC-004).
"""

from pathlib import Path

from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.runner import execute_node, execute_script_node


def _make_dirs(tmp_path: Path) -> tuple[Path, Path]:
    definition_root = tmp_path / "workspace"
    exec_root = tmp_path / "worktree"
    definition_root.mkdir()
    exec_root.mkdir()
    return definition_root, exec_root


def test_script_node_runs_in_exec_root_not_workspace(tmp_path) -> None:
    definition_root, exec_root = _make_dirs(tmp_path)
    node = PipelineNode(id="pwd", type=NodeType.SCRIPT, script="pwd")

    output = execute_script_node(node, definition_root, exec_root=exec_root)

    assert Path(output.strip()).resolve() == exec_root.resolve()


def test_script_node_defaults_cwd_to_workspace_when_no_exec_root(tmp_path) -> None:
    definition_root, _ = _make_dirs(tmp_path)
    node = PipelineNode(id="pwd", type=NodeType.SCRIPT, script="pwd")

    output = execute_script_node(node, definition_root)

    assert Path(output.strip()).resolve() == definition_root.resolve()


def test_execute_node_forwards_exec_root_for_script(tmp_path) -> None:
    definition_root, exec_root = _make_dirs(tmp_path)
    node = PipelineNode(id="pwd", type=NodeType.SCRIPT, script="pwd")
    config = PipelineConfig(id="p", nodes=[node])

    output, _ = execute_node(
        node,
        config,
        definition_root,
        model_mapping={},
        pipeline_id="p",
        exec_root=exec_root,
    )

    assert Path(output.strip()).resolve() == exec_root.resolve()


def _write_script(directory: Path, name: str, body: str) -> Path:
    script_path = directory / name
    script_path.write_text(body)
    script_path.chmod(0o755)
    return script_path


def test_file_reference_script_resolves_from_definition_root(tmp_path) -> None:
    """A relative file-reference ``script:`` is found under the definition root.

    This is the bug-002 topology: the pack/demo script lives under the owning
    registered workspace (``definition_root``) and is *absent* from the caller's
    worktree (``exec_root``). Before the fix the shell resolved the relative
    path against ``exec_root`` and failed with "No such file or directory"; the
    script must instead be located from the definition root while still running
    with its CWD in the worktree.
    """
    definition_root, exec_root = _make_dirs(tmp_path)
    scripts_dir = definition_root / "packs" / "scripts"
    scripts_dir.mkdir(parents=True)
    # Emit a marker so we can prove the script actually ran, plus its CWD so we
    # can prove where it executed.
    _write_script(
        scripts_dir,
        "check.sh",
        "#!/bin/sh\necho ran-from-definition-root\npwd\n",
    )
    node = PipelineNode(
        id="check",
        type=NodeType.SCRIPT,
        script="packs/scripts/check.sh",
    )

    output = execute_script_node(node, definition_root, exec_root=exec_root)

    lines = output.splitlines()
    # The script was located (from the definition root) and executed.
    assert "ran-from-definition-root" in lines
    # ...yet it ran with its working directory set to the caller's worktree,
    # not the definition root (AC-004 definition-root / execution-root split).
    assert Path(lines[-1].strip()).resolve() == exec_root.resolve()
    assert not (exec_root / "packs" / "scripts" / "check.sh").exists()


def test_inline_script_body_still_runs_relative_to_exec_root(tmp_path) -> None:
    """An inline shell body (no matching file) is unchanged by the fix.

    ``echo``/``pwd`` are not files under the definition root, so they must keep
    running verbatim with CWD = ``exec_root``.
    """
    definition_root, exec_root = _make_dirs(tmp_path)
    node = PipelineNode(
        id="inline",
        type=NodeType.SCRIPT,
        script="echo marker && pwd",
    )

    output = execute_script_node(node, definition_root, exec_root=exec_root)

    lines = output.splitlines()
    assert "marker" in lines
    assert Path(lines[-1].strip()).resolve() == exec_root.resolve()


def test_inline_script_body_with_overlong_path_component_does_not_raise(tmp_path) -> None:
    """A long inline body must not trip ``OSError`` (ENAMETOOLONG) (bug-003).

    An inline ``script:`` body that embeds a JSON blob (e.g. ``content_blocks``)
    can contain a path-like component longer than the filesystem's ``NAME_MAX``
    (255 bytes on Linux) before its first ``/``. Probing such a candidate with
    ``Path.is_file()`` raises ``OSError: [Errno 36] File name too long`` instead
    of returning ``False``. The node must still execute, treating the body as
    an inline script rather than propagating the filesystem error.
    """
    definition_root, exec_root = _make_dirs(tmp_path)
    overlong_component = "A" * 400
    node = PipelineNode(
        id="overlong-inline",
        type=NodeType.SCRIPT,
        script=f"echo marker-{overlong_component}/should/not/be/a/path\n",
    )

    output = execute_script_node(node, definition_root, exec_root=exec_root)

    assert f"marker-{overlong_component}/should/not/be/a/path" in output
