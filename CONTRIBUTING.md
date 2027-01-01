# Contributing to Artalized

Questions and ideas belong in [GitHub Discussions](https://github.com/Artalized/artalized/discussions),
reproducible bugs and concrete feature requests in issues. Report a vulnerability privately, as
[SECURITY.md](SECURITY.md) describes, never in an issue. Everyone taking part follows the
[Code of Conduct](CODE_OF_CONDUCT.md).

## Submitting a change

1. Fork the repository.
2. Create a branch in your fork.
3. Make your change, with tests, and [run the tests](#building-and-testing).
4. Commit with `git commit -s`.
5. Open a pull request against `master`, with a title of the form `<type>(<scope>): <description>`.

Keep a pull request to one change: it is merged as one commit that carries its title, and the
type in that title (`feat`, `fix`) decides the next version.

The `-s` adds a `Signed-off-by` line with your name and email, which certifies the
[Developer Certificate of Origin](https://developercertificate.org): you wrote the change or may
submit it under the [Apache License 2.0](LICENSE). Every commit needs it; to add it afterwards, run
`git rebase --signoff origin/master`.

## Building and testing

You need Python 3.12.7+, [uv](https://docs.astral.sh/uv/) and bubblewrap (`bwrap`). Each component
has its own environment, which `uv run` sets up. Run the tests of every component you change:

```bash
(cd server && uv run pytest)
(cd pipeline && uv run pytest)
(cd cli && uv run pytest)
(cd mock && uv run pytest)
(cd tests/scripts && uv run pytest)
```

Tests that call a real AI model cost money and are skipped by default. See
[doc/development.md](doc/development.md) for the development environment and
[doc/test.md](doc/test.md) for all checks.
