# Artalized

**Let AI help with your code, in steps you control.**

Ask an AI agent to do a job in five steps and it may skip one. Artalized doesn't forget: the same steps,
in the same order, every time. Scripts do the routine work without using tokens. Agents write the code and
make the judgment calls. The job stops where you decide. Such a list of steps is a *pipeline*.

Artalized is a small **server** on your own machine that runs these jobs. You control it from the command
line, or from the [Artalized UI](https://github.com/Artalized/artalized-ui), an **app** that connects to the
server. This package holds the server, the pipeline engine and the command line.

**Public beta.** Artalized runs on Linux for now, and its AI steps need Claude: your subscription or an API
key. The [beta page](https://github.com/Artalized/artalized/blob/master/doc/beta.md) lists the known limits.

## Install

You need [uv](https://docs.astral.sh/uv/), git, bubblewrap and the `python3` of your distribution, and a
signed-in [Claude Code](https://code.claude.com/docs/en/overview) for pipelines with an AI step.

```bash
uv tool install artalized
export PATH="$HOME/.local/bin:$PATH"
artalized --version
```

`artalized doctor` checks the setup at any time.

## First steps

- [Tutorial](https://artalized.com/tutorial): a first pipeline in a practice repository. An AI step reviews
  a small change, and you pick the fixes you want.
- [Quick start](https://github.com/Artalized/artalized#quick-start): the same review, on your own latest change.
- [Installation guide](https://github.com/Artalized/artalized/blob/master/doc/installation.md): other ways to
  install, and how to add packs of pipelines, such as `ai commit` from
  [git-ops](https://github.com/Artalized/git-ops).

## Links

- [Website](https://artalized.com)
- [Source code and documentation](https://github.com/Artalized/artalized)
- [Questions and ideas](https://github.com/Artalized/artalized/discussions)
- [Reporting a security problem](https://github.com/Artalized/artalized/blob/master/SECURITY.md)

Artalized is open source under the Apache License 2.0.
