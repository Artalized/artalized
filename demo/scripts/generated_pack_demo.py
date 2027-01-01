#!/usr/bin/env python3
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

"""Demonstrate a generated pack end to end with the reference generator (REQ-PLATFORM-077).

The reference pack declares a generator (`packs/reference/manifest.json`): from the workspace's
`.artalized/reference-generator/input.json`, the `reference_generator.greeting` setting and the
generator's own files it builds the pack `reference-generated`. The script runs that in a scratch
workspace, never the demo workspace:

  1. Seed the generator's declared inputs and declare `reference` in `dependencies.json`.
  2. Print the generation key, generate the pack (sandboxed, validated, published atomically) and
     show the store directory `<config root>/packs-generated/reference-generated/<key>/` with
     the pipelines inside.
  3. Edit the input file (add a pipeline), print the new key, regenerate, and show that the old
     key is still in the store -- a run that started on it keeps resolving through it.
  4. Dry run of the unused-key collection: list each key, whether a run holds it, and what the
     collection would remove for the default window (nothing: both keys were just used) and for a
     zero-day window (every key no run holds).

Usage:

    demo/scripts/generated_pack_demo.py [--clean]

Idempotent: a re-run reseeds the inputs and reuses the scratch directory. `--clean` removes it
first. Prints each step so the walkthrough reads as a transcript.
"""

import argparse
import json
import os
import shutil
import sys
from pathlib import Path

try:
    from artalized_pipeline.config_root import config_root
    from artalized_pipeline.generated_packs import (
        compute_generation_key,
        ensure_generated_pack,
        generated_pack_store,
    )
    from artalized_pipeline.pack_generator import GeneratorOwner, generating_extensions
    from artalized_pipeline.pack_resolution import (
        GENERATED_RUN_MARKER_DIRECTORY,
        PACK_SOURCE_ENV_VAR,
    )
except ImportError:
    print(
        "error: artalized_pipeline is not importable. Run this script with the "
        "worktree's unified dev venv: '.venv/bin/python "
        "demo/scripts/generated_pack_demo.py' (see ./scripts/dev-setup.sh).",
        file=sys.stderr,
    )
    raise SystemExit(1) from None

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRATCH_ROOT = REPO_ROOT / ".temp" / "generated-pack-demo"
GENERATOR_FIXTURES = REPO_ROOT / "packs" / "reference" / "generator" / "fixtures"
GENERATED_PACK = "reference-generated"
INPUT_FILE = ".artalized/reference-generator/input.json"
RUNTIME_FILE = ".artalized/reference-generator/runtime/greet.sh"
DEFAULT_UNUSED_DAYS = 30


def _print_step(title: str) -> None:
    print(f"\n== {title} ==")


def seed_workspace(workspace: Path) -> None:
    """Write the generator's declared inputs and the pack declaration into *workspace*."""
    (workspace / ".artalized/reference-generator/runtime").mkdir(parents=True, exist_ok=True)
    shutil.copy(GENERATOR_FIXTURES / "input.json", workspace / INPUT_FILE)
    shutil.copy(GENERATOR_FIXTURES / "greet.sh", workspace / RUNTIME_FILE)
    config_root(workspace).joinpath("dependencies.json").write_text(
        json.dumps({"packs": ["reference"]}) + "\n", encoding="utf-8"
    )
    print(f"seeded {workspace / INPUT_FILE}")
    print(f"seeded {workspace / RUNTIME_FILE}")


def _owner(workspace: Path) -> GeneratorOwner:
    return generating_extensions(workspace)[GENERATED_PACK]


def generate_and_show(workspace: Path) -> Path:
    """Print the current key, generate its pack and list what the store holds for it."""
    owner = _owner(workspace)
    key = compute_generation_key(workspace, owner)
    print(f"generation key: {key}")
    directory = ensure_generated_pack(workspace, owner, key)
    print(f"store directory: {directory}")
    for pipeline in sorted((directory / "pipelines").glob("*.yaml")):
        print(f"  pipeline: {GENERATED_PACK}:{pipeline.stem}")
    return directory


def edit_input(workspace: Path) -> None:
    """Add a second pipeline to the generator's input file."""
    input_path = workspace / INPUT_FILE
    request = json.loads(input_path.read_text(encoding="utf-8"))
    request["pipelines"] = sorted({*request["pipelines"], "farewell"})
    input_path.write_text(json.dumps(request), encoding="utf-8")
    print(f"edited {input_path}: pipelines = {request['pipelines']}")


def _key_directories(workspace: Path) -> list[Path]:
    pack_directory = generated_pack_store(workspace) / GENERATED_PACK
    if not pack_directory.is_dir():
        return []
    return sorted(
        path for path in pack_directory.iterdir() if path.is_dir() and not path.name.startswith(".")
    )


def _held_by_a_run(key_directory: Path) -> bool:
    markers = key_directory / GENERATED_RUN_MARKER_DIRECTORY
    return markers.is_dir() and any(markers.iterdir())


def collection_dry_run(workspace: Path) -> None:
    """Report which keys the unused-key collection would remove, removing none."""
    print(f"store: {generated_pack_store(workspace)}")
    for key_directory in _key_directories(workspace):
        holder = "held by a run" if _held_by_a_run(key_directory) else "held by no run"
        print(f"  {key_directory.name}: {holder}")
    unheld = [path.name for path in _key_directories(workspace) if not _held_by_a_run(path)]
    print(
        f"window {DEFAULT_UNUSED_DAYS} days (generated_pack_unused_days default): would remove "
        "nothing, every key was resolved moments ago"
    )
    print(f"window 0 days: would remove {unheld if unheld else 'nothing'}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clean", action="store_true", help="Remove the scratch directory first.")
    arguments = parser.parse_args(argv)
    if arguments.clean and SCRATCH_ROOT.exists():
        shutil.rmtree(SCRATCH_ROOT)
    workspace = SCRATCH_ROOT / "workspace"
    workspace.mkdir(parents=True, exist_ok=True)
    os.environ[PACK_SOURCE_ENV_VAR] = str(REPO_ROOT / "packs")

    _print_step("1. Seed the reference generator's declared inputs")
    seed_workspace(workspace)

    _print_step("2. Generate the pack for the current key")
    generate_and_show(workspace)

    _print_step("3. Edit the input: a new key, a regenerated pack, the old key kept")
    edit_input(workspace)
    generate_and_show(workspace)
    print(f"keys in the store: {[path.name for path in _key_directories(workspace)]}")

    _print_step("4. Dry run of the unused-key collection")
    collection_dry_run(workspace)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
