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

"""Stand-in pack generator of the throwaway owning repository (REQ-PIPELINE-109).

Copies the projection sources into `--output` and renders the pipeline with the amounts that the
workspace named by `ARTALIZED_GENERATOR_WORKSPACE` declares, so the pack depends on both the
repository's sources and the workspace's inputs, as a real generated pack does.
"""

import argparse
import json
import os
import shutil
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]
GENERATOR_INPUT = Path(".acme") / "fragments" / "audit-patch-target.json"
PIPELINE = "audit-patch-target.yaml"
AMOUNTS_PLACEHOLDER = "@AMOUNTS@"


def generate(workspace: Path, output: Path) -> None:
    amounts = json.loads((workspace / GENERATOR_INPUT).read_text(encoding="utf-8"))["amounts"]
    projection = REPOSITORY / "projection"
    shutil.copytree(projection / "scripts", output / "scripts", dirs_exist_ok=True)
    template = (projection / "pipelines" / f"{PIPELINE}.in").read_text(encoding="utf-8")
    documents = {
        Path("pipelines") / PIPELINE: template.replace(AMOUNTS_PLACEHOLDER, amounts),
        Path("manifest.json"): json.dumps(
            {
                "name": "acme",
                "description": "Generated fixture pack.",
                "version": "0.1.0",
                "supported_artalized_version": ">=0.1.0, <0.2.0",
                "ai_tool": "claude",
            }
        ),
        # No prompt is embedded in this pack, so no line of it comes from an upstream template.
        Path("fragments") / "provenance.json": "{}",
    }
    for relative, text in documents.items():
        (output / relative).parent.mkdir(parents=True, exist_ok=True)
        (output / relative).write_text(text, encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path, required=True)
    generate(Path(os.environ["ARTALIZED_GENERATOR_WORKSPACE"]), parser.parse_args().output)
