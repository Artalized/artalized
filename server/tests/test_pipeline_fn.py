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

"""Tests for the production subprocess pipeline_fn (REQ-SERVER-016 T4)."""

import ast
import json
import sys
import textwrap
from pathlib import Path

import pytest

import artalized_server
from artalized_server import pack_resolution as server_resolution
from artalized_server.dev_config import SANDBOX_MODE_ENV_VAR
from artalized_server.pipeline_fn import (
    ExecutableResolutionError,
    PipelineSubprocessError,
    resolve_executable,
    subprocess_pipeline_fn,
)
from artalized_server.runner import PipelineConfigError


def _make_fake_cli(tmp_path: Path, exit_code: int = 0, stderr: str = "") -> Path:
    """Build a tiny shell script that prints its args and exits with the chosen code."""
    script = tmp_path / "fake_artalized"
    args_log = tmp_path / "args.log"
    body = textwrap.dedent(f"""\
        #!{sys.executable}
        import sys, json
        from pathlib import Path
        Path("{args_log}").write_text(json.dumps(sys.argv[1:]))
        if "{stderr}":
            sys.stderr.write("{stderr}")
        sys.exit({exit_code})
    """)
    script.write_text(body)
    script.chmod(0o755)
    return script


def test_subprocess_pipeline_fn_invokes_artalized_run_with_run_id(tmp_path):
    cli = _make_fake_cli(tmp_path)
    args_log = tmp_path / "args.log"

    subprocess_pipeline_fn(
        pipeline_id="pipe-x",
        workspace_path=str(tmp_path / "ws"),
        pipeline_config="pipeline.yaml",
        run_id="run-abc",
        db_path=tmp_path / "state.db",
        executable=str(cli),
    )

    import json

    args = json.loads(args_log.read_text())
    assert args[0] == "run"
    assert args[1].endswith("pipeline.yaml")
    assert "--workspace" in args
    assert args[args.index("--workspace") + 1] == str(tmp_path / "ws")
    assert "--db" in args
    assert "--run-id" in args
    assert args[args.index("--run-id") + 1] == "run-abc"


def test_subprocess_pipeline_fn_omits_run_id_when_none(tmp_path):
    cli = _make_fake_cli(tmp_path)
    args_log = tmp_path / "args.log"

    subprocess_pipeline_fn(
        pipeline_id="pipe-x",
        workspace_path=str(tmp_path / "ws"),
        pipeline_config="pipeline.yaml",
        run_id=None,
        executable=str(cli),
    )

    import json

    args = json.loads(args_log.read_text())
    assert "--run-id" not in args


def test_subprocess_pipeline_fn_forwards_exec_cwd(tmp_path):
    cli = _make_fake_cli(tmp_path)
    args_log = tmp_path / "args.log"

    subprocess_pipeline_fn(
        pipeline_id="pipe-x",
        workspace_path=str(tmp_path / "ws"),
        pipeline_config="pipeline.yaml",
        run_id="run-abc",
        executable=str(cli),
        exec_cwd=str(tmp_path / "worktree"),
    )

    import json

    args = json.loads(args_log.read_text())
    assert "--exec-cwd" in args
    assert args[args.index("--exec-cwd") + 1] == str(tmp_path / "worktree")
    # --workspace stays the definition root, distinct from --exec-cwd.
    assert args[args.index("--workspace") + 1] == str(tmp_path / "ws")


def test_subprocess_pipeline_fn_omits_exec_cwd_when_none(tmp_path):
    cli = _make_fake_cli(tmp_path)
    args_log = tmp_path / "args.log"

    subprocess_pipeline_fn(
        pipeline_id="pipe-x",
        workspace_path=str(tmp_path / "ws"),
        pipeline_config="pipeline.yaml",
        executable=str(cli),
    )

    import json

    args = json.loads(args_log.read_text())
    assert "--exec-cwd" not in args


def test_subprocess_pipeline_fn_raises_on_nonzero_exit(tmp_path):
    cli = _make_fake_cli(tmp_path, exit_code=2, stderr="boom")

    with pytest.raises(PipelineSubprocessError) as exc_info:
        subprocess_pipeline_fn(
            pipeline_id="pipe-x",
            workspace_path=str(tmp_path / "ws"),
            pipeline_config="pipeline.yaml",
            executable=str(cli),
        )

    assert exc_info.value.exit_code == 2
    assert "boom" in exc_info.value.stderr


def test_subprocess_pipeline_fn_resolves_a_first_party_pack_address(tmp_path, monkeypatch):
    """A pack-address `pipeline_config` resolves through the platform layer.

    A first-party pack's pipeline is never installed into the workspace, so a
    registration row for one carries a `<pack>:<relative>` address rather than
    a workspace-relative path (see `pipeline_yaml_path`). Before this test, the
    naive `Path(workspace_path) / pipeline_config` join here never matched that
    address shape, so a first-party pipeline could never actually run once its
    workspace had nothing installed under `.artalized/packs/` -- exactly the
    steady state `_reconcile_pack_pipelines` and the `pipeline.read` handler
    already resolve correctly, but this callable did not.
    """
    source = tmp_path / "platform" / "packs"
    (source / "atlas" / "pipelines").mkdir(parents=True)
    platform_pipeline = source / "atlas" / "pipelines" / "team-bootstrap.yaml"
    platform_pipeline.write_text("pipeline: {}\n")
    monkeypatch.setenv(server_resolution.PACK_SOURCE_ENV_VAR, str(source))

    workspace = tmp_path / "ws"
    workspace.mkdir()
    cli = _make_fake_cli(tmp_path)
    args_log = tmp_path / "args.log"

    subprocess_pipeline_fn(
        pipeline_id="pipe-x",
        workspace_path=str(workspace),
        pipeline_config="atlas:pipelines/team-bootstrap.yaml",
        executable=str(cli),
    )

    import json

    args = json.loads(args_log.read_text())
    assert args[1] == str(platform_pipeline)


# ---------------------------------------------------------------------------
# REQ-SERVER-025: executable resolution (AC-001, AC-002, AC-004)
# ---------------------------------------------------------------------------


def test_resolve_executable_prefers_explicit_existing_path(tmp_path):
    """AC-001: an explicit existing path is used directly (caller-configured)."""
    cli = _make_fake_cli(tmp_path)

    assert resolve_executable(str(cli)) == str(cli)


def test_resolve_executable_uses_env_var_before_path(tmp_path, monkeypatch):
    """AC-001: the ARTALIZED_CLI configured source wins over a PATH lookup."""
    cli = _make_fake_cli(tmp_path)
    monkeypatch.setenv("ARTALIZED_CLI", str(cli))
    # Even if PATH would find a different binary, the env var takes precedence.
    monkeypatch.setattr("artalized_server.pipeline_fn.shutil.which", lambda name: "/usr/bin/other")

    assert resolve_executable("artalized") == str(cli)


def test_resolve_executable_falls_back_to_path(tmp_path, monkeypatch):
    """AC-001: a bare name with no configured source resolves via PATH last."""
    monkeypatch.delenv("ARTALIZED_CLI", raising=False)
    cli = _make_fake_cli(tmp_path)
    # Use a unique name so neither the colocated venv nor the interpreter
    # sibling can accidentally resolve it.
    monkeypatch.setattr(
        "artalized_server.pipeline_fn.shutil.which",
        lambda name: str(cli) if name == "artalized-req025-xyz" else None,
    )

    assert resolve_executable("artalized-req025-xyz") == str(cli)


def test_resolve_executable_missing_raises_actionable_error(monkeypatch):
    """AC-002: an unresolvable executable raises an actionable error, not [Errno 2]."""
    monkeypatch.delenv("ARTALIZED_CLI", raising=False)
    monkeypatch.setattr("artalized_server.pipeline_fn.shutil.which", lambda name: None)

    with pytest.raises(ExecutableResolutionError) as exc_info:
        resolve_executable("artalized-req025-missing")

    message = str(exc_info.value)
    # Names the missing executable and the remediation; not a bare errno string.
    assert "artalized-req025-missing" in message
    assert "ARTALIZED_CLI" in message
    assert "Remediation" in message
    assert "[Errno 2]" not in message
    # It is a config error so the runner skips retry and stamps a distinct reason.
    assert isinstance(exc_info.value, PipelineConfigError)


def test_resolve_executable_env_var_set_but_missing_is_not_silently_ignored(monkeypatch):
    """AC-002: a set-but-missing ARTALIZED_CLI override surfaces in the error."""
    monkeypatch.setenv("ARTALIZED_CLI", "/nonexistent/artalized")
    monkeypatch.setattr("artalized_server.pipeline_fn.shutil.which", lambda name: None)

    with pytest.raises(ExecutableResolutionError) as exc_info:
        resolve_executable("artalized-req025-missing")

    assert "/nonexistent/artalized" in str(exc_info.value)


def test_subprocess_pipeline_fn_resolves_from_env(tmp_path, monkeypatch):
    """AC-001: subprocess_pipeline_fn invokes the env-configured CLI."""
    cli = _make_fake_cli(tmp_path)
    args_log = tmp_path / "args.log"
    monkeypatch.setenv("ARTALIZED_CLI", str(cli))

    # Default executable="artalized" (bare) -> resolved via ARTALIZED_CLI.
    subprocess_pipeline_fn(
        pipeline_id="pipe-x",
        workspace_path=str(tmp_path / "ws"),
        pipeline_config="pipeline.yaml",
        run_id="run-env",
    )

    import json

    args = json.loads(args_log.read_text())
    assert args[0] == "run"
    assert "--run-id" in args


def test_subprocess_pipeline_fn_unresolvable_raises_actionable_error(tmp_path, monkeypatch):
    """AC-002: an unresolvable CLI fails before subprocess.run with a clear error."""
    monkeypatch.delenv("ARTALIZED_CLI", raising=False)
    monkeypatch.setattr("artalized_server.pipeline_fn.shutil.which", lambda name: None)

    with pytest.raises(ExecutableResolutionError) as exc_info:
        subprocess_pipeline_fn(
            pipeline_id="pipe-x",
            workspace_path=str(tmp_path / "ws"),
            pipeline_config="pipeline.yaml",
            executable="artalized-req025-missing",
        )

    assert "artalized-req025-missing" in str(exc_info.value)


def _make_env_logging_cli(tmp_path: Path) -> Path:
    """Build a fake CLI that records the environment variable it was spawned with."""
    script = tmp_path / "fake_artalized_env"
    env_log = tmp_path / "env.log"
    body = textwrap.dedent(f"""\
        #!{sys.executable}
        import json, os
        from pathlib import Path
        Path("{env_log}").write_text(
            json.dumps(os.environ.get("ARTALIZED_SANDBOX", "<unset>"))
        )
    """)
    script.write_text(body)
    script.chmod(0o755)
    return script


class TestSandboxModeReachesTheEngineSubprocess:
    """The resolved sandbox mode is part of the spawn contract, not ambient state.

    It used to reach the engine only because `__main__` mutated process-global
    `os.environ` and this function happened to pass no `env=`. These tests
    observe the variable inside the spawned child, so they fail if the mode
    stops reaching it -- whether because the argument is dropped, the explicit
    environment stops carrying it, or an `env=` added for some other reason
    overwrites it.
    """

    def test_the_resolved_mode_is_visible_inside_the_child(self, tmp_path, monkeypatch):
        monkeypatch.delenv(SANDBOX_MODE_ENV_VAR, raising=False)
        cli = _make_env_logging_cli(tmp_path)

        subprocess_pipeline_fn(
            pipeline_id="pipe-x",
            workspace_path=str(tmp_path / "ws"),
            pipeline_config="pipeline.yaml",
            executable=str(cli),
            sandbox_mode="enforced",
        )

        assert json.loads((tmp_path / "env.log").read_text()) == "enforced"

    def test_the_resolved_mode_wins_over_an_ambient_one(self, tmp_path, monkeypatch):
        """`resolve_dev_config` already reconciled the two; its answer is final."""
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "disabled")
        cli = _make_env_logging_cli(tmp_path)

        subprocess_pipeline_fn(
            pipeline_id="pipe-x",
            workspace_path=str(tmp_path / "ws"),
            pipeline_config="pipeline.yaml",
            executable=str(cli),
            sandbox_mode="enforced",
        )

        assert json.loads((tmp_path / "env.log").read_text()) == "enforced"

    def test_no_resolved_mode_leaves_the_ambient_environment_intact(self, tmp_path, monkeypatch):
        """Absent a decision, the child inherits -- the engine then applies its own default."""
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, "disabled")
        cli = _make_env_logging_cli(tmp_path)

        subprocess_pipeline_fn(
            pipeline_id="pipe-x",
            workspace_path=str(tmp_path / "ws"),
            pipeline_config="pipeline.yaml",
            executable=str(cli),
            sandbox_mode=None,
        )

        assert json.loads((tmp_path / "env.log").read_text()) == "disabled"

    def test_the_production_pipeline_fn_is_bound_to_the_resolved_mode(self) -> None:
        """`__main__` must keep threading it; a dropped kwarg fails here, not at run time."""
        source = (Path(artalized_server.__file__).resolve().parent / "__main__.py").read_text()
        tree = ast.parse(source)
        bindings = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "partial"
            and any(
                isinstance(arg, ast.Name) and arg.id == "subprocess_pipeline_fn"
                for arg in node.args
            )
        ]

        assert len(bindings) == 1
        assert "sandbox_mode" in {kw.arg for kw in bindings[0].keywords}
