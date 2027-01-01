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

"""The commands that upgrade a server and put a version back, run with the real uv and pipx.

Small stand-in distributions come from a loopback index, so only the installers are real. pipx itself
comes from PyPI when the host has none. All tool directories, homes and caches are temporary.
"""

import functools
import http.server
import os
import shutil
import subprocess
import sys
import threading
import zipfile
from collections.abc import Iterator
from importlib.metadata import distributions
from pathlib import Path

import pytest

from artalized_pipeline.update_index import resolve_package_indexes
from artalized_pipeline.update_install import (
    InstallCommand,
    InstallMethod,
    build_install_commands,
    detect_installation,
)

pytestmark = pytest.mark.skipif(
    os.name == "nt" or shutil.which("uv") is None, reason="needs uv on a POSIX system"
)

#: Rather the system's interpreter: pipx refuses one in a home that others can write to, and uv
#: prefers its own, so an upgrade that forgets the recorded interpreter shows.
_PYTHON = shutil.which("python3", path="/usr/bin") or sys.executable
_DEPENDENCY, _EXTRA = "artalized-stand-in-dependency", "artalized-stand-in-extra"


# --- the index ------------------------------------------------------------------------------


class _Handler(http.server.SimpleHTTPRequestHandler):
    def end_headers(self) -> None:
        # As PyPI does: an installer may keep a page for ten minutes, also from before a release.
        self.send_header("Cache-Control", "max-age=600, public")
        super().end_headers()

    def log_message(self, format: str, *args: object) -> None:
        """Keep the test output free of access lines."""


class _Index:
    def __init__(self, root: Path, url: str) -> None:
        self._root = root
        self.url = url

    def publish(self, name: str, version: str) -> None:
        project = self._root / name
        project.mkdir(exist_ok=True)
        _write_wheel(project, name, version)
        links = [f'<a href="{path.name}">{path.name}</a>' for path in sorted(project.glob("*.whl"))]
        (project / "index.html").write_text(
            f"<!DOCTYPE html><html><body>{''.join(links)}</body></html>"
        )


def _write_wheel(directory: Path, name: str, version: str) -> None:
    module = name.replace("-", "_")
    info = f"{module}-{version}.dist-info"
    metadata = f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n"
    files = {
        f"{module}.py": "def main():\n    pass\n",
        f"{info}/WHEEL": "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    if name == "artalized":
        metadata += f"Requires-Dist: {_DEPENDENCY}\n"
        files[f"{info}/entry_points.txt"] = "[console_scripts]\nartalized = artalized:main\n"
    files[f"{info}/METADATA"] = metadata
    record = "".join(f"{path},,\n" for path in (*files, f"{info}/RECORD"))
    with zipfile.ZipFile(directory / f"{module}-{version}-py3-none-any.whl", "w") as wheel:
        for path, content in (*files.items(), (f"{info}/RECORD", record)):
            wheel.writestr(path, content)


@pytest.fixture
def index(tmp_path: Path) -> Iterator[_Index]:
    root = tmp_path / "index"
    root.mkdir()
    handler = functools.partial(_Handler, directory=str(root))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    served = _Index(root, f"http://127.0.0.1:{server.server_address[1]}/")
    for name, version in ((_DEPENDENCY, "1.0"), (_DEPENDENCY, "2.0rc1"), (_EXTRA, "1.0")):
        served.publish(name, version)
    yield served
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


# --- the installation -----------------------------------------------------------------------


@pytest.fixture(scope="session")
def pipx_directory(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The directory of the host's pipx, or of one that uv installs for this session."""
    found = shutil.which("pipx")
    if found is not None:
        return Path(found).parent
    root = tmp_path_factory.mktemp("pipx")
    environment = {"UV_TOOL_DIR": str(root / "tools"), "UV_TOOL_BIN_DIR": str(root / "bin")}
    subprocess.run(
        ["uv", "tool", "install", "--python", sys.executable, "pipx"],
        env={**os.environ, **environment},
        check=True,
        capture_output=True,
        timeout=300,
    )
    return root / "bin"


class _Tool:
    """A pinned installation with an extra package, made by uv or by pipx."""

    def __init__(self, root: Path, index: _Index) -> None:
        self._root = root
        self._index = index
        self.environ = {
            "PATH": os.environ["PATH"],
            "HOME": str(root / "home"),
            "UV_CACHE_DIR": str(root / "uv-cache"),
            "UV_PYTHON_DOWNLOADS": "never",
        }

    def install(self, version: str) -> None:
        raise NotImplementedError

    @property
    def prefix(self) -> Path:
        raise NotImplementedError

    def run(self, command: list[str], **environment: str) -> None:
        done = subprocess.run(
            command,
            env={**self.environ, **environment},
            cwd=self._root,
            capture_output=True,
            text=True,
            timeout=300,
        )
        assert done.returncode == 0, f"{command}\n{done.stdout}\n{done.stderr}"

    def run_built(self, command: InstallCommand) -> None:
        assert command.installer_found
        self.run(list(command.arguments), **command.environment)

    def installed(self) -> dict[str, str]:
        site = [str(path) for path in self.prefix.glob("lib/python*/site-packages")]
        found = {item.name: item.version for item in distributions(path=site)}
        return {name: version for name, version in found.items() if name.startswith("artalized")}

    def kept(self) -> tuple[object, ...]:
        """What every command must leave as it was: the index, the Python version and the extras."""
        installation = detect_installation(self.prefix)
        plan = resolve_package_indexes(self.prefix, self.environ)
        recorded = [index.url for index in plan.indexes if index.recorded]
        assert recorded == [self._index.url]
        python = [self.prefix / "bin" / "python", "-c", "import sys; print(sys.version)"]
        version = subprocess.run(python, capture_output=True, text=True, check=True).stdout
        return installation, version


class _UvTool(_Tool):
    method = InstallMethod.UV_TOOL

    def __init__(self, root: Path, index: _Index) -> None:
        super().__init__(root, index)
        # The service does not have these variables: the built commands must bring them.
        self._directories = {
            "UV_TOOL_DIR": str(root / "tools"),
            "UV_TOOL_BIN_DIR": str(root / "bin"),
        }

    @property
    def prefix(self) -> Path:
        return self._root / "tools" / "artalized"

    def install(self, version: str) -> None:
        options = ["--python", _PYTHON, "--with", _EXTRA]
        options += ["--index", f"artalized={self._index.url}"]
        self.run(["uv", "tool", "install", f"artalized=={version}", *options], **self._directories)


class _Pipx(_Tool):
    method = InstallMethod.PIPX

    def __init__(self, root: Path, index: _Index, pipx_directory: Path) -> None:
        super().__init__(root, index)
        self.environ["PATH"] = f"{pipx_directory}{os.pathsep}{self.environ['PATH']}"
        self.environ["PIPX_BIN_DIR"] = str(root / "bin")
        self._home = {"PIPX_HOME": str(root / "pipx")}

    @property
    def prefix(self) -> Path:
        return self._root / "pipx" / "venvs" / "artalized"

    def install(self, version: str) -> None:
        options = ["--python", _PYTHON, "--index-url", self._index.url]
        self.run(["pipx", "install", f"artalized=={version}", *options], **self._home)
        inject = ["pipx", "inject", "artalized", _EXTRA, "--index-url", self._index.url]
        self.run(inject, **self._home)


@pytest.fixture(params=["uv", "pipx"])
def tool(request: pytest.FixtureRequest, tmp_path: Path, index: _Index) -> Iterator[_Tool]:
    root = tmp_path / "host"
    # pipx refuses a home in a directory that others can write to.
    root.mkdir(mode=0o700)
    if request.param == "uv":
        yield _UvTool(root, index)
    else:
        yield _Pipx(root, index, request.getfixturevalue("pipx_directory"))
    shutil.rmtree(root)


# --- the test -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("previous", "target"),
    [("0.1.0", "0.2.0"), ("0.2.0rc1", "0.3.0rc1")],
    ids=["final", "pre-release"],
)
def test_a_pinned_installation_is_upgraded_put_back_and_upgraded_again(
    tool: _Tool, index: _Index, previous: str, target: str
) -> None:
    def expected(version: str) -> dict[str, str]:
        # The dependency stays on its final release, although a pre-release is on the index.
        return {"artalized": version, _DEPENDENCY: "1.0", _EXTRA: "1.0"}

    def commands():
        """Built from what the last command recorded, as each new attempt does."""
        installation = detect_installation(tool.prefix)
        assert installation.method is tool.method, installation.problem
        return build_install_commands(installation, previous, target, environ=tool.environ)

    index.publish("artalized", previous)
    tool.install(previous)
    assert tool.installed() == expected(previous)
    kept = tool.kept()
    # Released only now, so an index page that an installer kept does not name it. A server on a
    # final release must not get the pre-release that is there too.
    index.publish("artalized", target)
    index.publish("artalized", "0.4.0rc1" if target == "0.2.0" else "0.2.0")

    built = commands()
    for command, version in ((built.upgrade, target), (built.rollback, previous)):
        tool.run_built(command)
        assert tool.installed() == expected(version)
        assert tool.kept() == kept
    tool.run_built(commands().upgrade)
    assert tool.installed() == expected(target)
    assert tool.kept() == kept
