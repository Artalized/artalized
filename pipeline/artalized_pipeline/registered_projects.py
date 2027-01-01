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

"""Read-only view of the projects registered in the server's state database."""

import sqlite3
from pathlib import Path
from typing import NamedTuple

from artalized_pipeline.config_root import default_config_root


class RegisteredProject(NamedTuple):
    name: str
    workspace_path: str
    ignore_mode: str
    config_root: str


def list_registered_projects(db_path: Path | None) -> list[RegisteredProject] | None:
    """Return every registered project, or None when the database is unreadable.

    A database without the `ignore_mode` column predates anonymous registration,
    so every row reads as `tracked`.
    """
    if db_path is None:
        return None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    except sqlite3.Error:
        return None
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(projects)").fetchall()}
        if not columns:
            return None
        mode_select = "ignore_mode" if "ignore_mode" in columns else "'tracked'"
        root_select = "config_root" if "config_root" in columns else "NULL"
        rows = conn.execute(
            f"SELECT name, workspace_path, {mode_select}, {root_select} FROM projects ORDER BY name"
        ).fetchall()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return [
        RegisteredProject(name, path, mode, root or str(default_config_root(path)))
        for name, path, mode, root in rows
    ]


def find_registered_project(db_path: Path | None, path: Path) -> RegisteredProject | None:
    """Return the registration whose workspace is `path` or its nearest ancestor."""
    projects = list_registered_projects(db_path)
    if projects is None:
        return None
    target = Path(path).resolve()
    best: RegisteredProject | None = None
    best_depth = -1
    for project in projects:
        workspace = Path(project.workspace_path).resolve()
        if (workspace == target or workspace in target.parents) and len(
            workspace.parts
        ) > best_depth:
            best, best_depth = project, len(workspace.parts)
    return best
