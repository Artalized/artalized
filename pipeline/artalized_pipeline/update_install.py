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

"""How this server was installed, and the commands that upgrade it and put a version back.

The upgrade supervisor runs the commands built here and the manual steps show them, so both come
from `build_install_commands`. A command names again what the installing tool recorded: the package
index, the Python version and the extra packages. Credentials of an index travel in the command's
environment, never in its arguments or in the text that is shown.
"""

import json
import os
import re
import shlex
import shutil
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from importlib.metadata import Distribution, distributions
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

from artalized_pipeline.platform_version import PLATFORM_DISTRIBUTION
from artalized_pipeline.update_http import redact_index_url
from artalized_pipeline.update_index import PackageIndex, resolve_package_indexes

__all__ = [
    "InstallCommand",
    "InstallCommands",
    "InstallMethod",
    "Installation",
    "build_install_commands",
    "detect_installation",
]

_UV_RECEIPT = "uv-receipt.toml"
_PIPX_METADATA = "pipx_metadata.json"
#: This package's own distribution in a development checkout, where `artalized` is not installed.
_DEVELOPMENT_DISTRIBUTION = "artalized-pipeline"
_PIP_INDEX_OPTIONS = ("-i", "--index-url", "--pypi-url", "--extra-index-url")
#: Old pipx releases record the first one themselves; `--pre` would open every dependency to
#: pre-releases, while the requirement of a pre-release target opens only the platform.
_PIP_FLAGS_NOT_REPEATED = ("--force-reinstall", "--pre")
_PLAIN_ON_WINDOWS = re.compile(r"[A-Za-z0-9_@+=:./\\-]+")


class InstallMethod(StrEnum):
    UV_TOOL = "uv-tool"
    PIPX = "pipx"
    CHECKOUT = "checkout"
    LOCAL_PATH = "local-path"
    UNKNOWN = "unknown"

    @property
    def installs_from_index(self) -> bool:
        return self in (InstallMethod.UV_TOOL, InstallMethod.PIPX)


@dataclass(frozen=True)
class Installation:
    """Where and how the platform is installed.

    `source_path` is the recorded path of a checkout or local-path installation, `problem` why the
    method is unknown. The other fields repeat what uv or pipx recorded.
    """

    method: InstallMethod
    prefix: Path
    source_path: str | None = None
    problem: str | None = None
    python: str | None = None
    extra_arguments: tuple[str, ...] = ()
    bin_directory: Path | None = None
    pip_arguments: tuple[str, ...] = ()
    suffix: str = ""


@dataclass(frozen=True)
class InstallCommand:
    """One command: `arguments` and `environment` to run it, `shown` to print it.

    `arguments[0]` is the absolute path of uv or pipx, or its bare name when `installer_found` is
    false. `environment` goes on top of the caller's own and may hold credentials, so the
    representation leaves it out.
    """

    arguments: tuple[str, ...]
    environment: Mapping[str, str] = field(repr=False)
    shown: str
    installer_found: bool
    credentials_left_out: bool


@dataclass(frozen=True)
class InstallCommands:
    upgrade: InstallCommand
    rollback: InstallCommand


# --- detection ------------------------------------------------------------------------------


def detect_installation(prefix: Path | None = None) -> Installation:
    """How the environment at `prefix` (default: this process's own) got the platform."""
    environment = Path(sys.prefix) if prefix is None else prefix
    try:
        found = _from_direct_url(environment, _platform_distribution(prefix))
        if found is None and (environment / _UV_RECEIPT).is_file():
            found = _from_uv_receipt(environment)
        elif found is None and (environment / _PIPX_METADATA).is_file():
            found = _from_pipx_metadata(environment)
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError):
        # The error text could quote a recorded URL, so it is not repeated.
        found = _unknown(environment, f"the installation record in {environment} cannot be read")
    return found or _unknown(environment, "neither uv nor pipx installed this server")


def _unknown(prefix: Path, problem: str) -> Installation:
    return Installation(InstallMethod.UNKNOWN, prefix, problem=problem)


def _platform_distribution(prefix: Path | None) -> Distribution | None:
    search = sys.path
    if prefix is not None:
        search = [str(path) for path in prefix.glob("lib/python*/site-packages")]
        search.append(str(prefix / "Lib" / "site-packages"))
    for name in (PLATFORM_DISTRIBUTION, _DEVELOPMENT_DISTRIBUTION):
        for distribution in distributions(name=name, path=search):
            return distribution
    return None


def _from_direct_url(prefix: Path, distribution: Distribution | None) -> Installation | None:
    """The installation when the package came from a path or URL instead of an index (PEP 610)."""
    text = distribution.read_text("direct_url.json") if distribution is not None else None
    if text is None:
        return None
    record = json.loads(text)
    parts = urlsplit(record["url"])
    if parts.scheme != "file":
        source = redact_index_url(record["url"])
        found = _unknown(prefix, f"this server was installed from {source}, not from an index")
    else:
        editable = bool(record.get("dir_info", {}).get("editable"))
        method = InstallMethod.CHECKOUT if editable else InstallMethod.LOCAL_PATH
        found = Installation(method, prefix, source_path=url2pathname(parts.path))
    return found


def _from_uv_receipt(prefix: Path) -> Installation:
    tool = tomllib.loads((prefix / _UV_RECEIPT).read_text(encoding="utf-8"))["tool"]
    main, *extras = tool["requirements"]
    if canonicalize_name(main["name"]) != PLATFORM_DISTRIBUTION:
        return _unknown(prefix, f"this server runs inside the uv tool {main['name']}")
    entry_points = tool.get("entrypoints", [])
    own = [entry for entry in entry_points if entry.get("from", main["name"]) == main["name"]]
    exposing = {entry.get("from") for entry in entry_points}
    arguments: list[str] = []
    for extra in extras:
        repeated = _uv_extra_arguments(extra, extra["name"] in exposing)
        if repeated is None:
            problem = f"an upgrade cannot repeat the source of the extra package {extra['name']}"
            return _unknown(prefix, problem)
        arguments += repeated
    return Installation(
        InstallMethod.UV_TOOL,
        prefix,
        python=tool.get("python"),
        extra_arguments=tuple(arguments),
        bin_directory=Path(own[0]["install-path"]).parent if own else None,
    )


def _uv_extra_arguments(extra: dict, exposes_commands: bool) -> list[str] | None:
    """The options that add `extra` again, or None for a source they cannot name safely."""
    option = "--with-executables-from" if exposes_commands else "--with"
    extras = f"[{','.join(extra['extras'])}]" if extra.get("extras") else ""
    marker = f" ; {extra['marker']}" if extra.get("marker") else ""
    url = extra.get("url")
    if "editable" in extra:
        arguments = ["--with-editable", extra["editable"]]
    elif "directory" in extra or "path" in extra:
        arguments = [option, extra.get("directory") or extra["path"]]
    elif url is not None and url == redact_index_url(url):
        arguments = [option, f"{extra['name']}{extras} @ {url}{marker}"]
    elif url is not None or "git" in extra:
        arguments = None
    else:
        arguments = [option, f"{extra['name']}{extras}{extra.get('specifier', '')}{marker}"]
    return arguments


def _from_pipx_metadata(prefix: Path) -> Installation:
    metadata = json.loads((prefix / _PIPX_METADATA).read_text(encoding="utf-8"))
    main = metadata["main_package"]
    if canonicalize_name(main["package"]) != PLATFORM_DISTRIBUTION:
        return _unknown(prefix, f"this server runs inside the pipx package {main['package']}")
    return Installation(
        InstallMethod.PIPX,
        prefix,
        python=_pipx_interpreter(metadata),
        pip_arguments=tuple(_repeatable_pip_arguments(main.get("pip_args") or [])),
        suffix=main.get("suffix") or "",
    )


def _pipx_interpreter(metadata: dict) -> str | None:
    """The interpreter pipx recorded, unless it is gone: pipx refuses a path that does not exist."""
    recorded = metadata.get("source_interpreter")
    path = recorded.get("__Path__") if isinstance(recorded, dict) else None
    return path if path is not None and Path(path).is_file() else None


def _repeatable_pip_arguments(recorded: list[str]) -> list[str]:
    """The recorded pip arguments with every URL redacted."""
    repeated = []
    for argument in recorded:
        name, separator, value = argument.partition("=")
        if argument in _PIP_FLAGS_NOT_REPEATED:
            continue
        if separator and name.startswith("--") and "://" in value:
            repeated.append(f"{name}={redact_index_url(value)}")
        else:
            repeated.append(redact_index_url(argument) if "://" in argument else argument)
    return repeated


# --- commands -------------------------------------------------------------------------------


def build_install_commands(
    installation: Installation,
    running_version: str,
    target_version: str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    windows: bool | None = None,
) -> InstallCommands:
    """The commands that install the newest version and that put `running_version` back.

    Without a known target the upgrade command still installs the newest version. Raises
    IndexConfigurationError when the package index cannot be told, and ValueError for an
    installation that did not come from an index.
    """
    if not installation.method.installs_from_index:
        raise ValueError(f"no install command for the method {installation.method}")
    variables = os.environ if environ is None else environ
    on_windows = os.name == "nt" if windows is None else windows
    plan = resolve_package_indexes(installation.prefix, variables)
    newest = _requirement_of_newest(target_version or running_version)
    previous = f"{PLATFORM_DISTRIBUTION}=={running_version}"
    if installation.method is InstallMethod.UV_TOOL:
        parts = _uv_parts(installation, plan.indexes)
        # --force replaces commands that a half-finished upgrade left behind.
        upgrade, rollback = ["--upgrade", newest], ["--force", previous]
    else:
        parts = _pipx_parts(installation, plan.indexes)
        upgrade, rollback = [newest], [previous]
    prefix_text = _shown_variables(installation, variables, on_windows)
    executable = shutil.which(parts.installer, path=variables.get("PATH", ""))
    return InstallCommands(
        upgrade=parts.command(upgrade, executable, prefix_text, on_windows),
        rollback=parts.command(rollback, executable, prefix_text, on_windows),
    )


def _requirement_of_newest(version: str) -> str:
    """No version for a final release, which also clears an old pin. A lower bound that names a
    pre-release lets the tool choose pre-releases of the platform, and of nothing else."""
    try:
        pre_release = Version(version).is_prerelease
    except InvalidVersion:
        pre_release = False
    return f"{PLATFORM_DISTRIBUTION}>={version}" if pre_release else PLATFORM_DISTRIBUTION


@dataclass(frozen=True)
class _CommandParts:
    """What the upgrade and the rollback have in common.

    `shown_only` are the index options that the environment replaces when the command runs.
    """

    installer: str
    leading: tuple[str, ...]
    trailing: tuple[str, ...]
    shown_only: tuple[str, ...]
    environment: Mapping[str, str] = field(repr=False)
    credentials_left_out: bool

    def command(
        self, requirement: list[str], executable: str | None, prefix_text: str, windows: bool
    ) -> InstallCommand:
        common = (*self.leading, *requirement, *self.trailing)
        shown = (self.installer, *common, *self.shown_only)
        return InstallCommand(
            arguments=(os.path.abspath(executable) if executable else self.installer, *common),
            environment=self.environment,
            shown=prefix_text + " ".join(_quoted(argument, windows) for argument in shown),
            installer_found=executable is not None,
            credentials_left_out=self.credentials_left_out,
        )


def _uv_parts(installation: Installation, indexes: tuple[PackageIndex, ...]) -> _CommandParts:
    recorded = [index for index in indexes if index.recorded]
    with_credentials = any(index.carries_credentials for index in recorded)
    options = []
    for index in recorded:
        options.append("--default-index" if index.default else "--index")
        options.append(_uv_index_value(index, index.shown_url))
    environment = {"UV_TOOL_DIR": str(installation.prefix.parent)}
    if installation.bin_directory is not None:
        environment["UV_TOOL_BIN_DIR"] = str(installation.bin_directory)
    if with_credentials:
        # uv ignores these variables beside the matching option, so the options only are shown.
        searched = [_uv_index_value(index, index.url) for index in recorded if not index.default]
        defaults = [_uv_index_value(index, index.url) for index in recorded if index.default]
        environment |= {"UV_INDEX": " ".join(searched)} if searched else {}
        environment |= {"UV_DEFAULT_INDEX": defaults[0]} if defaults else {}
    python = ("--python", installation.python) if installation.python else ()
    return _CommandParts(
        installer="uv",
        leading=("tool", "install"),
        trailing=(*python, *installation.extra_arguments, *(() if with_credentials else options)),
        shown_only=tuple(options) if with_credentials else (),
        environment=environment,
        credentials_left_out=with_credentials,
    )


def _uv_index_value(index: PackageIndex, url: str) -> str:
    return f"{index.name}={url}" if index.name else url


def _pipx_parts(installation: Installation, indexes: tuple[PackageIndex, ...]) -> _CommandParts:
    """pipx keeps the injected packages. It keeps the Python version only when `--python` is there:
    without it, a forced install moves the environment to the interpreter that runs pipx.

    The recorded index options stay in the arguments, without credentials, because pipx records
    the arguments of the last install. The same indexes with their credentials are searched beside
    them: pip reads one variable, the uv that newer pipx releases install with reads the other.
    """
    secret = [index for index in indexes if index.recorded and index.carries_credentials]
    environment = {"PIPX_HOME": str(installation.prefix.parent.parent)}
    if secret:
        configured = [index for index in indexes if not index.recorded and not index.default]
        searched = " ".join(index.url for index in (*secret, *configured))
        environment |= {"PIP_EXTRA_INDEX_URL": searched, "UV_EXTRA_INDEX_URL": searched}
        environment["PIP_NO_INPUT"] = "1"
    python = ("--python", installation.python) if installation.python else ()
    suffix = (f"--suffix={installation.suffix}",) if installation.suffix else ()
    pip_arguments = shlex.join(installation.pip_arguments)
    return _CommandParts(
        installer="pipx",
        leading=("install", "--force", *python),
        # One argument: argparse takes a separate value that starts with a dash for an option.
        trailing=(*suffix, *((f"--pip-args={pip_arguments}",) if pip_arguments else ())),
        shown_only=(),
        environment=environment,
        credentials_left_out=bool(secret),
    )


# --- shown text -----------------------------------------------------------------------------


def _shown_variables(installation: Installation, environ: Mapping[str, str], windows: bool) -> str:
    """The assignments a user's shell needs when the tool directory is not the default one."""
    home = Path(environ.get("USERPROFILE" if windows else "HOME") or Path.home())
    variables = {}
    if installation.method is InstallMethod.UV_TOOL:
        tool_directory, bin_directory = installation.prefix.parent, installation.bin_directory
        if tool_directory not in _default_uv_tool_directories(home, environ, windows):
            variables["UV_TOOL_DIR"] = str(tool_directory)
        if bin_directory not in (None, *_default_uv_bin_directories(home, environ)):
            variables["UV_TOOL_BIN_DIR"] = str(bin_directory)
    else:
        pipx_home = installation.prefix.parent.parent
        defaults = [".local/share/pipx", ".local/pipx", "pipx", "AppData/Local/pipx/pipx"]
        if pipx_home not in [home / default for default in defaults]:
            variables["PIPX_HOME"] = str(pipx_home)
    if windows:
        text = "".join(f'$env:{name} = "{value}"; ' for name, value in variables.items())
    else:
        text = "".join(f"{name}={shlex.quote(value)} " for name, value in variables.items())
    return text


def _default_uv_tool_directories(
    home: Path, environ: Mapping[str, str], windows: bool
) -> list[Path]:
    if windows:
        data = Path(environ.get("APPDATA") or home / "AppData" / "Roaming") / "uv"
        directories = [data / "data" / "tools", data / "tools"]
    else:
        data = Path(environ.get("XDG_DATA_HOME") or home / ".local" / "share")
        directories = [data / "uv" / "tools"]
    return directories


def _default_uv_bin_directories(home: Path, environ: Mapping[str, str]) -> list[Path]:
    directory = home / ".local" / "bin"
    if environ.get("XDG_BIN_HOME"):
        directory = Path(environ["XDG_BIN_HOME"])
    elif environ.get("XDG_DATA_HOME"):
        directory = Path(environ["XDG_DATA_HOME"]).parent / "bin"
    return [directory]


def _quoted(argument: str, windows: bool) -> str:
    if not windows:
        return shlex.quote(argument)
    return argument if _PLAIN_ON_WINDOWS.fullmatch(argument) else f'"{argument}"'
