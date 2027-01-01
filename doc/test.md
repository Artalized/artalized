# Testing

This document maps the test setups used to validate Artalized end to end, how each one is wired,
and how they relate. It complements [demo.md](demo.md) (the per-pipeline reference) and
[design.md](design.md) (the system architecture).

The end-to-end suite described here (setup 1) exercises the demo scenarios against a running
server in the `mock` binding profile (no real LLM calls) and drives the server API directly. The
scenario YAMLs it reads are the single source of truth for every layer that replays them.

The Flutter client lives in its own repository and is tested there: its widget tests, its
`integration_test` suite (which replays the same scenario YAMLs through the UI against a server
installed from the published `artalized` package), and its MCP-driven runtime verification are
documented in that repository's `doc/test.md`. Nothing in this repository builds or tests the
client.

**GitHub runs the `ci.yml` workflow in the public repository**, on every pull request and on every
push to `master`. Every gate below also runs locally, so you can find a failure before you push. Each runner exits with a status code that CI can use. The same applies to the
`repository-hygiene` job (the conflict-marker check): run it locally with
`python3 scripts/check-conflict-markers.py`, and its own pytest coverage with `cd tests/scripts && uv run pytest -q`. The coverage gate
(REQ-CI-003) runs locally with `python3 scripts/coverage_gate.py`.

The DCO sign-off check (REQ-CI-006) verifies that every commit on your branch carries a
`Signed-off-by:` trailer whose email is the commit author's. Run it before pushing with
`python3 scripts/check-dco.py origin/master..HEAD`; fix failures with `git rebase --signoff
origin/master` (see [CONTRIBUTING.md](../CONTRIBUTING.md)). Its tests are in
`tests/scripts/test_check_dco.py`.

A test that invokes a real AI model costs money per run and depends on model behavior and on
the operator's login and quota, so it is opt-in: it carries the `real_model_e2e` marker (the
server suite registers it in `server/tests/conftest.py`, and the gate lives in
`server/tests/real_model_opt_in.py`) and is skipped unless `ARTALIZED_RUN_REAL_MODEL_E2E=1` is
set. Automatic checks never set it. Today that is `server/tests/integration/test_mcp_e2e.py`
only; a test that drives the mock agent (`artalized-mock-agent`) or a scripted fake is not a
real-model test and carries no marker. To run the real-model tests deliberately:

```bash
cd server && ARTALIZED_RUN_REAL_MODEL_E2E=1 uv run pytest tests/integration/test_mcp_e2e.py
```

Give `--basetemp` a short path such as `/dev/shm/<name>`; a long one breaks
the Unix-socket tests. Two runs must not share a base temporary directory, because pytest empties
it at start.

A test that starts a long-lived child must not leave its output on an unread pipe: start it with
`artalized_pipeline.drained_process.DrainedProcess` or redirect its output. The guard
`tests/scripts/test_unread_pipe_guard.py` (REQ-CI-008) flags every piped `Popen`; a bounded or
fully drained one is exempted with `# unread-pipe-ok: <reason>`.

---

## Test layers at a glance

```text
   fast / isolated ──────────────────────────────────► slow / integrated

  ┌─────────────┐  ┌─────────────┐  ┌──────────────────┐
  │ server unit │  │ engine e2e  │  │ 1. API e2e       │
  │ pytest      │  │ harness     │  │ run_tests.py     │
  │             │  │ (in-process)│  │ (server+engine)  │
  ├─────────────┤  ├─────────────┤  │                  │
  │ cli unit    │  │ pipeline    │  │                  │
  │ pytest      │  │ unit pytest │  │  REQ-PIPELINE-044│
  │             │  │REQ-PIPELINE-│  │                  │
  │             │  │        052  │  │                  │
  └─────────────┘  └─────────────┘  └──────────────────┘
   per-component, no live server     live server, mock LLM
```

- **Static analysis** (ruff, mypy) sits beside the test layers rather than on
  this axis; see [Static analysis gate](#static-analysis-gate-req-ci-002).
- **Unit tests** run per component in isolation (server `pytest`, pipeline `pytest`,
  CLI `pytest`). They require no live server.
- **The headless engine-runtime e2e harness** (REQ-PIPELINE-052)
  runs a whole pipeline start-to-completion through the real engine, runner and binding path
  in-process — no server, no UI. It owns the engine layer; setup 1 owns the server-API layer.
- **End-to-end tests** run against a live server with the pipeline engine in the `mock` binding
  profile, so the full trigger → HITL → assert flow is exercised without a real LLM.
- **Stubbed runs** (REQ-PIPELINE-071) sit off this axis too, on the pipeline side: they are not a
  test suite but a rig that drives every declared branch of a pipeline through the engine's real
  dispatch with node bodies stubbed, run implicitly on open/save/pack-install and enforced in CI
  by enumeration over every shipped pipeline. See [stub-run.md](stub-run.md).

---

## Coverage gate (REQ-CI-003)

One local command runs the whole flow and exits non-zero when coverage is below the floor:

```bash
python3 scripts/coverage_gate.py
```

It runs each product component's suite under `coverage` (`pipeline`, `server`, `cli`, `mock`),
combines the data files and reports line coverage as a combined total plus a per-component
breakdown. The server's live-LLM MCP e2e suite (`server/tests/integration/test_mcp_e2e.py`) is
excluded (it is also skipped unless `ARTALIZED_RUN_REAL_MODEL_E2E=1`), and the test-only target (`tests/scripts`)
is not counted.

The floor lives in [coverage-threshold.json](../coverage-threshold.json) (`fail_under`), alongside
the measured baseline it was derived from. In CI, the matrix legs upload their coverage data and
the downstream `coverage-gate` job combines it, writes the same Markdown summary to the job
summary and fails below the floor.

### Ratchet-up policy

- `fail_under` may be raised freely, and should be raised when coverage rises.
- Lowering it is an explicit change to `coverage-threshold.json`: it must be called out in the
  PR description with a justification and approved in review.
- It is never lowered as a side effect of another change.

## Static analysis gate (REQ-CI-002)

Every pull request runs a lint, format and type-check gate in addition to the tests. Each
check is one command, run from the component directory after `uv sync`; the CI steps in
`.github/workflows/ci.yml` (`python-lint`) are byte-for-byte these commands, so a
local pass predicts the CI result.

| Component | Lint | Format check | Type check |
| --- | --- | --- | --- |
| `server/` | `uv run ruff check .` | `uv run ruff format --check .` | `uv run mypy artalized_server` |
| `pipeline/` | `uv run ruff check .` | `uv run ruff format --check .` | `uv run mypy artalized_pipeline` |
| `cli/` | `uv run ruff check .` | `uv run ruff format --check .` | `uv run mypy artalized_cli` |
| `mock/` | `uv run ruff check .` | `uv run ruff format --check .` | `uv run mypy artalized_mock` |

- **Fix locally**: `uv run ruff check --fix . && uv run ruff format .`.
- **Configuration** lives in one place per tool: root `ruff.toml` and `mypy.ini` (shared by the
  four Python components). The tool versions are pinned in each
  component's `dev` dependency group, so `uv sync` gives you the same ruff and mypy as CI.
- **mypy baseline is lenient on purpose.** Modules that failed at adoption carry a per-module
  `ignore_errors = True` override in `mypy.ini`, with the error count at adoption in the comment
  above it. The policy is to tighten over time: when you clean a module, delete its override.
  New modules are checked from day one.

---

## Setup 1: Server-API e2e runner (REQ-PIPELINE-044)

A headless runner that discovers the scenario YAMLs, drives a running server over its WebSocket
API, and asserts the observed pipeline state. It requires no UI and no manual interaction, making
it suitable for CI. See [demo/README.md](../demo/README.md#autonomous-e2e-test-runner) for usage.

```text
                  ┌──────────────────────────────────────────────┐
                  │  ./demo/run-tests.sh  →  demo/run_tests.py    │
                  │  (Python, websockets lib)                     │
                  └───────────────────────┬──────────────────────┘
   reads scenario YAMLs                    │  WebSocket protocol msgs
   demo/pipelines/development/tests/       │  trigger / hitl_send /
     happy_path.yaml                       │  hitl_accept / hitl_choice
     review_reject.yaml                    │  + wait_state / assert_state
     validation_fail.yaml                  ▼
   ─────────────────────────►   ┌────────────────────────┐
                                │   Artalized Server     │  ws://127.0.0.1:<port>
                                │   (no-auth or token)   │
                                └───────────┬────────────┘
                                            │
                                ┌───────────▼────────────┐
                                │   Pipeline Engine      │  binding_profile: mock
                                │   (mock workflows,     │  (no real LLM)
                                │    SQLite state)       │
                                └────────────────────────┘

   Assertions: observed node/run STATE over the API.   Flutter UI: NOT involved.
   Exit 0 / non-zero → CI-ready.    "3/3 scenarios passed."
```

- **Validates:** the pipeline engine and server, headlessly.
- **Blind to:** anything rendered in the Flutter UI.
- **Auth:** runs against a token-authenticated server, or token-free against a `--no-auth` server
  (loopback only, never for production).

---


## Enforced-sandbox proof of the editor fix helper (REQ-SECURITY-010)

The `editor-fix-helper` pipeline's `apply` node is the one node that holds a capability grant
(`executables: [artalized-engine]`). Two tests in `pipeline/tests/test_editor_fix_helper_e2e.py`
prove that it completes under `ARTALIZED_SANDBOX=enforced`, with the run's write footprint confined
to the approved target file:

- `test_helper_completes_under_enforced_sandbox` spawns the engine worker directly (the same argv the
  server builds) and checks the apply node's outputs (`applied`, `file`, `revalidation`), that the
  target holds the approved change, that no other workspace file changed and that a sentinel file
  beside the workspace is byte-identical.
- `test_server_launched_run_completes_its_apply_node` starts a real server with
  `ARTALIZED_SANDBOX=enforced`, triggers the helper over the WebSocket API with the `mock` binding
  profile, approves the review gate with `hitl.review.decide` and checks the same outputs.

**Prerequisites.** A usable bubblewrap sandbox: install `bubblewrap` and allow unprivileged user
namespaces. On Ubuntu 24.04 and later AppArmor blocks them by default, so run
`sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0` (CI applies the same remediation in
its `Python tests (pipeline)` job). Both tests skip only when the host has no usable bubblewrap.
`uv` must be on `PATH`: the tests build a throwaway venv with it and error, never skip, when `uv` is
missing or the build fails, with uv's stderr in the message.

**The throwaway venv.** The session fixture `non_editable_engine_bin` (in `pipeline/tests/conftest.py`)
calls `build_non_editable_engine_venv` from `pipeline/tests/_engine_venv.py`. It runs
`uv pip install --no-sources` of this checkout's `packs-dist/` and `pipeline/` without `-e` and
returns the venv's `bin/` directory. The tests put that directory first on the worker's (or the
server's) `PATH`; the worker itself keeps running from the editable dev install.

```bash
cd pipeline && uv sync && timeout 900 uv run pytest tests/test_editor_fix_helper_e2e.py -k 'enforced or server_launched' -rs
cd pipeline && timeout 900 uv run pytest tests/test_non_editable_engine_venv.py   # the venv builder itself
```

**Why an editable install cannot satisfy the check.** The sandbox resolves a granted executable with
`shutil.which` against the worker's `PATH`, then inspects the virtual environment that executable
lives in. An editable install runs code from the source tree, which the sandbox does not bind, so
`SandboxUnsupportedExecutableError` refuses the grant and the `apply` node fails safe, leaving the
target unchanged (`_editable_dist_info_for_command` in `pipeline/artalized_pipeline/sandbox.py`).
Every `uv sync` dev worktree installs `artalized-engine` editable, which is why the test must put a
regular install first on `PATH` instead of relying on the interpreter that runs pytest.

---


## Related documentation

- [../.github/workflows/ci.yml](../.github/workflows/ci.yml) — the CI workflow that runs the Python
  test matrix described above on every pull request and every push to `master`.
  `server/tests/integration/test_mcp_e2e.py` (a live-LLM suite) never runs there on its own: start it
  by hand with `run_llm_e2e`, or set the repository variable `RUN_NIGHTLY_LLM_E2E` to `true` for a
  nightly run. Both need the secret `ANTHROPIC_API_KEY`. The standalone `repository-hygiene` job (the
  conflict-marker scan) is independent of the test matrix, so it still reports a failure when the
  test jobs are skipped or fail
- [troubleshoot.md](troubleshoot.md) — environment/tooling problems
- [demo/README.md](../demo/README.md) — demo project layout and the e2e runner usage
- [demo.md](demo.md) — per-pipeline reference (purpose, topology, nodes)
- [stub-run.md](stub-run.md) — stubbed runs and the coverage artifact (REQ-PIPELINE-071)
- [design.md](design.md) — full system architecture
