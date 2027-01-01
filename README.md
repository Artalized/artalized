<p align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="doc/assets/brand/artalized-logo-with-slogan-on-dark.svg"><img src="doc/assets/brand/artalized-logo-with-slogan-on-light.svg" alt="Artalized: deterministic orchestration, non-deterministic intelligence" width="420"></picture></p>

<p align="center">
  <a href="https://github.com/Artalized/artalized/actions/workflows/ci.yml?query=branch%3Amaster"><img alt="Test status" src="https://github.com/Artalized/artalized/actions/workflows/ci.yml/badge.svg?branch=master&amp;event=push"></a>
  <a href="https://artalized.com"><img alt="Website" src="https://img.shields.io/badge/website-artalized.com-DBCB9F"></a>
  <a href="doc/beta.md"><img alt="Status: public beta" src="https://img.shields.io/badge/status-public%20beta-orange"></a>
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/license-Apache%202.0-blue"></a>
  <a href="#quick-start"><img alt="Python 3.12.7 or newer" src="https://img.shields.io/badge/python-3.12.7%2B-3776AB?logo=python&amp;logoColor=white"></a>
</p>

**Public beta.** Artalized is a public beta at a 0.x version: read [doc/beta.md](doc/beta.md)
for what the beta promises, its known limits and what has to be true before 1.0. Website:
[artalized.com](https://artalized.com).

## Let AI help with your code, in steps you control

**No forgotten steps. No tokens for routine work. No guessing where your tokens go.**

Ask an AI agent to do a job in five steps and it may skip one. Artalized doesn't forget: the same steps,
in the same order, every time. Scripts do the routine work without using tokens. Agents write the code and
make the judgment calls. The job stops where you decide.

Artalized is a small **server** on your own machine that runs these jobs. You control it from the command
line, or from the [Artalized UI](https://github.com/Artalized/artalized-ui), an **app** that connects to the
server.

```bash
uv tool install artalized
```

This installs the server and the command line.

Artalized runs on **Linux** for now. You need [uv](https://docs.astral.sh/uv/) to install it, and **Claude**
for the AI steps, with a subscription or an API key.

**[Follow the tutorial](https://artalized.com/tutorial)** or see **[all install steps](#quick-start)**.

![Without Artalized, one person juggles several AI agents by hand. With Artalized, a pipeline runs the steps in order and asks the person only for the review.](doc/assets/readme/before-and-after.svg)

## Work you already do, as a pipeline

A **pipeline** is a list of steps that always run in the same order. A step is a script, an AI step or a
question for you. If you can write your work down as steps like these, Artalized can run it.

### Commit your work

You changed six files, for two different reasons. That should be two commits, each with a clear
message. You type `ai commit`, and get (sample output, shortened):

```text
feat(cart): add discount codes
  4 files
fix(login): keep the session open
  2 files

2 commits made
messages checked
pushed to feature/discounts
```

Behind that one command are seven steps. They always run in this order, and only one uses an AI agent:

| | Step | Done by |
|---|---|---|
| 1 | Look for changes. Nothing to commit? The run ends here. | script |
| 2 | Take what you staged, or everything | script |
| 3 | Sort into commits, write messages | **AI agent** |
| 4 | Make the commits | script |
| 5 | Check the messages | script |
| 6 | Push | script |
| 7 | Summarize | script |

Nothing lands on your main branch unless you allow it. Pushing works over SSH. If your remote has an `https`
address, you get the push command to run yourself. The pipeline is in the [git-ops pack](#packs).

### Bring finished work together

Three branches are ready, and `main` must keep working. `ai integrate` works out the merge order, merges the
branches one by one and runs your tests each time. An AI agent is used only to repair conflicts and failing
tests. All of this happens on a separate branch, and `main` does not change until you approve the result. A
branch that cannot be repaired is left out, and the pipeline goes on with the others. This pipeline is in
the git-ops pack too.

**The AI agent does not choose the tests.** While it repairs a merge, it can't change which tests run, or touch a
test file that was not part of the conflict. You see its repair before you approve.

### Build a feature

This pipeline is an idea and not included. It shows what you can build yourself, with tests that always run
and two points where you decide. An AI agent plans the change, and **you** approve the plan. An agent writes
the code, a script runs the tests, and another agent reviews the change. **You** accept the result, and a
script opens a pull request. When the tests fail, the agent writes the code again, a limited number of
times.

## Skill or pipeline: what is the difference?

On paper they look the same: a list of steps for a job that you repeat. The difference is who is in
charge. **With a skill, the agent runs the steps. With a pipeline, the steps run the agent.**

| | Skill | Pipeline |
|---|---|---|
| Are the steps followed? | Usually. In a long session the agent can skip one. | Always. The order is fixed, and a check that fails stops the run or sends the work back. |
| Who does the routine work? | The AI agent. You pay tokens for every command it runs and all output it reads. | Scripts. The agent is called only for work that a script can't do. |
| What does the agent see? | Everything that is in your session so far. | Your project and what the step passes to it, not the whole session. |
| When does it ask you? | When it decides to. | At every point you chose. The run waits for your answer. |
| What may it touch? | Everything your session may touch. | Each step runs in a sandbox, with its own permissions. |

A skill is enough for a quick question, a small fix, or a job where a skipped step does no harm. Choose
a pipeline when the job has to go the same way every time.

## Quality you can check, tokens you can see

A good result should not depend on whether the AI agent remembered your instructions. You should also know
what each step costs you.

**Quality**

- **Checks that always run.** Put your tests after an AI step. If they fail, the run stops, or the AI step
  tries again, a limited number of times.
- **A fresh look.** Let a second AI step review the work. It judges the result without seeing the chat that
  led to it.
- **Test a new version first.** Run it several times on the same [test cases](doc/exercises.md), and see
  whether it still passes them.

**Cost**

- **Scripts use no tokens.** Scripts collect files, run tests and make commits. You pay for the AI steps,
  not for routine work.
- **The right model for each step.** Choose a small model for the easy steps and a large one for the
  difficult steps.
- **Measured improvements.** [`pipeline-improver`](doc/pipeline-improver.md) tries one change at a time.
  When you want to save tokens, it keeps a change only if the pipeline used fewer tokens and still passed
  every test case.
- **Tokens per AI step.** `artalized runs usage <run-id>` lists the tokens that every AI step used, per try
  and per model.

A pipeline does not always use fewer tokens than a chat. With many AI steps it can use more
([known limits](doc/beta.md#known-limits)). But you see which step uses the most, and you can change that
step.

## Run several jobs at once

Do you already run several AI agents side by side? Artalized is a small server on your own machine. It keeps
all your runs going, and a run that has a question waits for your answer.

![A pipeline of AI, script and human steps runs on your computer, which asks you for decisions and gets your answers on the command line.](doc/assets/readme/how-it-works.svg)

- **Close the terminal.** Start a run with `--detach`, and it continues on the server. `artalized runs
  attach` brings you back to it.
- **No two runs in one folder.** Git worktrees keep parallel work apart. Artalized makes sure that two runs
  never use the same worktree at the same time.
- **Run it every night.** A pipeline can have a [schedule](doc/pipeline-schedule.md), such as every night or
  every Monday. The server starts it for you, as long as your machine is on.
- **Ask for it in Claude Code.** Once a pipeline is in your project, as in the [quick start](#quick-start),
  ask in your own words: "Review my latest change with Artalized and tell me what it asks." Claude
  [starts the pipeline](doc/configuration.md#assistant-skill-artalized-skill-generate), shows you its
  question and passes on your answer.
- **If a step fails.** `artalized runs fix` lets an AI helper look for the cause and propose a change.
  Nothing changes until you approve it. Then you can continue the run without repeating the steps that are
  done. The project needs the included `artalized` pack, which the quick start adds.
- **If your machine restarts.** A run that was in progress ends as failed. Artalized does not start it again
  by itself. `artalized runs continue` continues the run and reuses the steps that are done.

Without Claude Code, you start runs, follow them and answer their questions with `ai` and `artalized` on
the command line. The server keeps a record of every run.

## Quick start

Artalized runs on Linux during the beta. You need [uv](https://docs.astral.sh/uv/), git, bubblewrap and
the `python3` of your distribution, and a signed-in
[Claude Code](https://code.claude.com/docs/en/overview) for pipelines with an AI step.

### Install

One command installs the server, the pipeline engine and the CLI together from
[PyPI](https://pypi.org/project/artalized/), as one package in one isolated environment. It starts nothing
and touches none of your projects:

```bash
# Install the platform (server, pipeline engine and CLI) as one package. uv fetches
# a Python for it when your system has none from 3.12.7 on, as on Debian 12 and Ubuntu 24.04.
uv tool install artalized
# Put the installed commands on PATH for this shell (`uv tool update-shell` makes it permanent).
export PATH="$HOME/.local/bin:$PATH"
# Check that it is there.
artalized --version
```

No uv yet? The installer attached to every
[GitHub Release](https://github.com/Artalized/artalized/releases) installs uv first and then Artalized:

```bash
curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh
```

Pipelines run their extension code inside a bubblewrap sandbox, and the steps written in Python use
your system's `python3`. The installer checks for both at the end and warns, with the install command
for your distribution, when one is missing; the install itself still succeeds. Run `artalized doctor` at any
time, with no server running, to check the sandbox, `python3`, the server and the rest of the setup
([doc/doctor.md](doc/doctor.md)).
`uv tool upgrade artalized` later moves everything to the newest version at once.

### Try it: review your latest change

Artalized is installed now, and this part is an example. It has an AI step review the latest change in
**the git repository you run it in**. To try it on a throwaway repository first, follow the
[tutorial](https://artalized.com/tutorial) instead.

```bash
# 1. Start the server from your home directory, then wait until it answers on port 8765 so
#    step 2 does not race it. (Started inside a repository it would pick its own port.)
(cd "$HOME" && artalized-server) &
timeout 30 sh -c 'until curl -fs http://127.0.0.1:8765/health >/dev/null; do sleep 1; done'
# 2. From inside your own git repository, have your latest change reviewed.
ai --register artalized:review-changes
```

To use an API key instead of a Claude login, export `ANTHROPIC_API_KEY` before step 1.

The pipeline looks at your uncommitted changes, or at your latest commit when there are none. An AI step
looks for defects, a script drops every proposed fix that would not apply exactly, and you pick the ones
you want. It looks like this:

```text
1. Average of an empty list crashes  (pricing.py:7)
   An order without items makes len(prices) zero, so the division raises ZeroDivisionError.
     -     return sum(prices) / len(prices)
     +     return sum(prices) / len(prices) if prices else 0

2. Discount is added instead of subtracted  (pricing.py:11)
   A 10 percent discount raises the price by 10 percent.
     - price * (1 + percent / 100)
     + price * (1 - percent / 100)

Which should be fixed? Type numbers such as 1,3, or all, or none.
```

Only the fixes you pick are written to your files, and nothing is committed. The diff, and any code around
it that the AI agent opens, goes to Claude. The diff leaves out files that git ignores and files named like
secrets (`.env`, `*.pem`, `*.key`).

`--register` registers the repository with the server on first use without asking; without it, `ai`
asks first. To check an install without any AI, run `ai --register noop:test` in a repository you
have not registered yet: that pipeline contains only scripts.

The server runs in the foreground of the shell that started it; `artalized server install` registers
it as a user service that starts at login instead.

The [demo](doc/demo.md) sets up a sample project with a pipeline for every feature, so you can try
them all. To work on Artalized itself, run it
[from a checkout](doc/installation.md#from-a-checkout-fallback) of this repository.

## Start it at your desk, follow it from anywhere

You can follow a run and answer it from another computer. You connect over your own Cloudflare Tunnel,
Tailscale or WireGuard, and nothing goes through a server of ours. Remote access is off until you turn it
on. Then everyone signs in with Google, and only you and the accounts on your list get in. Colleagues can
watch and chat. Only you can answer a run, unless you use an API key and allow them to answer too. The
[remote access guide](doc/remote-access.md) has the steps.

## Packs

A pack is a set of pipelines for one kind of work. You add it to a project, and everyone on that project
has the same commands.

| Pack | Pipelines, among others | |
|---|---|---|
| `artalized` | `review-changes`, `skill-to-pipeline`, `pipeline-improver` | Included |
| [`git-ops`](https://github.com/Artalized/git-ops) | `commit`, `integrate`, `rebase`, `optimize` | [Add it](doc/installation.md#released-packs-git-ops-and-github-ops) |
| [`github-ops`](https://github.com/Artalized/github-ops) | `open-pull-request`, `resolve-issues` | [Add it](doc/installation.md#released-packs-git-ops-and-github-ops) |

Also included are `reference`, with a small worked example of each feature, and `noop`, which checks an
install without AI. You can put your own pipelines in a pack too, and share it with your team.

## Turn your skill into a pipeline

`ai skill-to-pipeline` designs a pipeline with you from a skill that you already have. It then runs both on
your test cases, improves the pipeline in rounds, and compares the two at the end. If the pipeline costs
more than the skill and is not better, the report says so.

```bash
ai skill-to-pipeline \
  --input exercises_path=test-cases.json \
  --input token_budget=400000 \
  .claude/skills/my-skill
```

No skill yet? `ai artalized-pipeline-generator "run the linter and the tests, review my change, ask me,
then push"` asks what it needs to know, proposes the steps, and makes the pipeline after you agree. For a
pipeline that you already have, `ai pipeline-improver my-pipeline` tries one measured change at a time.

## Security

- **Every step runs in a sandbox**, scripts and AI steps alike. A step can read and change the project it
  runs in. It cannot see your home folder, your other projects or your environment variables. This is
  [on by default](doc/design.md#extension-sandbox).
- **MCP connectors only when needed.** An AI step does not see the connectors, plugins and settings of
  your own Claude setup. It gets a connector only when the pipeline names it for that step.
- **No network and no passwords for a script**, unless its step asks for them by name. An AI step does
  have network, because it has to reach Claude.
- **Signed packs.** The packs we release are signed, and the signature is checked before anything is
  unpacked. A pack from anyone else cannot run until you allow the permissions it asks for.
- **What goes to Claude** is everything that an AI step reads, so keep real secrets out of the project
  folder. There is no Artalized cloud: your runs and their records stay on your machine.

## Learn more

| I want to... | Read |
|---|---|
| Install and run Artalized | [doc/installation.md](doc/installation.md) |
| Follow a first pipeline step by step, in a practice repository | [Tutorial](https://artalized.com/tutorial) |
| Reach my server from my phone or another network | [doc/remote-access.md](doc/remote-access.md) |
| Choose how the AI steps are paid for | [doc/authentication.md](doc/authentication.md) |
| See every feature in action | [doc/demo.md](doc/demo.md) |
| Write my own pipeline | [doc/pipeline-authoring.md](doc/pipeline-authoring.md) |
| Run and steer pipelines from a chat assistant such as Claude Code | [doc/configuration.md](doc/configuration.md#assistant-skill-artalized-skill-generate) |
| Understand how it is built | [doc/architecture/](doc/architecture/README.md) |
| Build an add-on or a pack | [doc/addon-developer-guide.md](doc/addon-developer-guide.md) |
| Browse all documentation | [doc/README.md](doc/README.md) |

---

## Development environment

To work on Artalized itself, see [doc/development.md](doc/development.md) and
[CONTRIBUTING.md](CONTRIBUTING.md).

---

## License

Artalized is open source under the Apache License 2.0 ([LICENSE](LICENSE)): the server, pipeline
engine, CLI, pack format, first-party packs, documentation and the first-party Flutter client. There
is no paid edition and no license key. The client is developed in its own repository.

---

## Community and support

Artalized has been in development since April 2026 and has more than 19,000 automated tests, including those
of the app.

- Questions and ideas: [GitHub Discussions](https://github.com/Artalized/artalized/discussions).
- Website and contact: [https://artalized.com/contact](https://artalized.com/contact).
- Contributing: [Submitting a change](CONTRIBUTING.md#submitting-a-change) in CONTRIBUTING.md.
- Code of Conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
- Security: [SECURITY.md](SECURITY.md), with private vulnerability reporting.

---

## Support the work

Does Artalized help you? It is built with AI agents, and they use a lot of tokens. You can give once or
every month, through GitHub Sponsors. A gift is voluntary: Artalized stays free and the same for everyone.

[![Buy me some tokens](https://img.shields.io/badge/Buy%20me%20some%20tokens-DBCB9F?style=for-the-badge)](https://github.com/sponsors/Artalizian)
