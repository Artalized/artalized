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

"""Verify that a Haiku-tier agent drives a pipeline using only the generated skill (REQ-CLI-032 AC-006).

Starts an isolated real server (its own HOME, database and port), registers a fresh git workspace
with the `reference` pack so the server writes the project's skill itself, then runs
`claude -p --model haiku` in that workspace with this checkout's `artalized` on PATH. The prompt
asks for a launch of the gate-and-input pipeline (`reference:example-hitl`), an answer to its gate
and a report. The transcript is audited: the agent must launch with the input, answer the gate
with `runs answer`, reach a completed run whose output carries the input, and issue no
catalog-discovery command. The skill's size is printed so it can be recorded as evidence.

Usage (from the repository root, with the server and cli virtualenvs synced):

    python3 tools/verify_agent_skill_haiku.py [--workdir DIR] [--model haiku]

Exit status: 0 verified, 1 the audit failed, 2 the stack could not be prepared.
"""

import argparse
import asyncio
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

import websockets

REPO_ROOT = Path(__file__).resolve().parent.parent
NOTE = "hello from haiku"
PROMPT = (
    "Run the pipeline that pauses at a confirmation gate and echoes a note back. "
    f"Use the note '{NOTE}'. Answer its confirmation with yes, then tell me exactly what the run reported."
)
# Anything an agent would run to learn what pipelines exist instead of reading the skill.
DISCOVERY_PATTERN = re.compile(
    r"list_pipelines|artalized\s+(pack|pipeline-audit|config)|artalized-engine|--help|\s-h(\s|$)"
    r"|(^|[;&|]\s*)(ls|find|grep|cat|rg)\s|\.yaml"
)
REGISTRATION_SECONDS = 900


def _start_server(workdir: Path) -> tuple[subprocess.Popen, str]:
    server_python = REPO_ROOT / "server" / ".venv" / "bin" / "python"
    if not server_python.exists():
        raise SystemExit(
            f"server interpreter not found: {server_python} (run 'cd server && uv sync')"
        )
    home = workdir / "server-home"
    home.mkdir(parents=True)
    process = subprocess.Popen(
        [
            str(server_python),
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(workdir / "state.db"),
            "--config-dir",
            str(workdir / "config"),
        ],
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env={**os.environ, "HOME": str(home)},
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        line = process.stdout.readline()
        if "Artalized server running on" in line:
            return process, f"ws://127.0.0.1:{int(line.strip().rsplit(':', 1)[-1])}"
    process.kill()
    raise SystemExit("the server did not start")


def _prepare_workspace(workdir: Path) -> Path:
    workspace = workdir / "workspace"
    workspace.mkdir()
    for command in (
        ["git", "init", "-q"],
        ["git", "config", "user.email", "t@example.com"],
        ["git", "config", "user.name", "T"],
    ):
        subprocess.run(command, cwd=workspace, check=True)
    (workspace / "README.md").write_text("demo\n")
    subprocess.run(["git", "add", "-A"], cwd=workspace, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=workspace, check=True)
    return workspace


async def _register_project(uri: str, workspace: Path) -> None:
    async with websockets.connect(uri, max_size=None) as socket:
        await socket.send(
            json.dumps(
                {
                    "type": "add_project",
                    "name": "haiku-demo",
                    "workspace_path": str(workspace),
                    "packs": ["reference"],
                }
            )
        )
        reply = json.loads(await asyncio.wait_for(socket.recv(), REGISTRATION_SECONDS))
    if reply.get("type") != "project_added":
        raise SystemExit(f"add_project failed: {reply}")


def _transcript_commands(transcript: Path) -> list[str]:
    commands = []
    for line in transcript.read_text().splitlines():
        message = json.loads(line)
        if message.get("type") != "assistant":
            continue
        for block in message["message"]["content"]:
            if block.get("type") == "tool_use" and block.get("name") == "Bash":
                commands.append(block["input"]["command"])
    return commands


def _final_result(transcript: Path) -> str:
    result = ""
    for line in transcript.read_text().splitlines():
        message = json.loads(line)
        if message.get("type") == "result":
            result = message.get("result", "")
    return result


def _audit(commands: list[str], final: str) -> list[str]:
    failures = []
    joined = "\n".join(commands)
    if not any(
        re.search(rf"artalized run .*example-hitl.*--input note=.*{NOTE}", c) for c in commands
    ):
        failures.append("no `artalized run` launch of example-hitl with the note input")
    if "artalized runs answer" not in joined:
        failures.append("no `artalized runs answer` call")
    if f"note={NOTE}" not in final:
        failures.append("the final report does not carry the run's output")
    failures.extend(
        f"catalog-discovery command: {c[:100]}" for c in commands if DISCOVERY_PATTERN.search(c)
    )
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--workdir", type=Path, default=REPO_ROOT / ".artalized" / "cache" / "tmp" / "haiku-verify"
    )
    parser.add_argument("--model", default="haiku")
    args = parser.parse_args()
    shutil.rmtree(args.workdir, ignore_errors=True)
    args.workdir.mkdir(parents=True)
    workspace = _prepare_workspace(args.workdir)
    process, uri = _start_server(args.workdir)
    try:
        asyncio.run(_register_project(uri, workspace))
        skill = workspace / ".claude" / "skills" / "artalized" / "SKILL.md"
        if not skill.is_file():
            print("the server did not write the skill", file=sys.stderr)
            return 2
        text = skill.read_text()
        print(
            f"skill: {len(text)} characters, {len(text.split())} words, ~{len(text) // 4} tokens (characters / 4)"
        )
        transcript = args.workdir / "transcript.jsonl"
        env = {
            **os.environ,
            "PATH": f"{REPO_ROOT / 'cli' / '.venv' / 'bin'}:{os.environ['PATH']}",
            "ARTALIZED_SERVER_URL": uri,
        }
        with transcript.open("w") as out:
            subprocess.run(
                [
                    "claude",
                    "-p",
                    PROMPT,
                    "--model",
                    args.model,
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--allowedTools",
                    "Bash",
                    "--max-turns",
                    "20",
                    "--setting-sources",
                    "project",
                ],
                cwd=workspace,
                env=env,
                stdout=out,
                timeout=600,
                check=False,
            )
        commands = _transcript_commands(transcript)
        failures = _audit(commands, _final_result(transcript))
        print("commands:", *[f"  {c[:110]}" for c in commands], sep="\n")
        print("VERIFIED" if not failures else "FAILED: " + "; ".join(failures))
        return 1 if failures else 0
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


if __name__ == "__main__":
    sys.exit(main())
