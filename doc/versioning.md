# Versioning policy

Artalized follows [Semantic Versioning 2.0.0](https://semver.org/) with the pre-1.0 convention
described below. This document says what each kind of version bump promises to the three
surfaces that users and pack authors depend on, and how the platform version relates to the
separately versioned public add-on API. The release mechanics are in
[release.md](release.md).

The first public release is **v0.1.0**.

## One version, one source

The root [`VERSION`](../VERSION) file holds the platform version as plain `X.Y.Z`. It is the only
place a version is chosen. Everything else is derived from it by
`scripts/release.py --version X.Y.Z`:

| Derived from `VERSION` | Form |
|---|---|
| `server/`, `cli/`, `pipeline/`, `packs-dist/`, `platform-dist/` `pyproject.toml` | `X.Y.Z` |
| every first-party `packs/*/manifest.json` `version` | `X.Y.Z` |
| every first-party pack's `supported_artalized_version` | the range for that version (see below) |

`python3 scripts/release.py --check` exits non-zero and names every file whose declared version
disagrees with `VERSION`. The release workflow runs it before anything is built.

## Before 1.0

While the major version is `0`, the project is still settling its contracts:

- A **minor** bump (`0.1.x` to `0.2.0`) may contain breaking changes.
- A **patch** bump (`0.1.0` to `0.1.1`) never does. It carries fixes and compatible additions only.
- Every breaking change is called out in `CHANGELOG.md` under a `Breaking Changes` heading with a
  `Manual:` note describing what to do about it.

From `1.0.0` on, the usual rule applies: a **major** bump is the only one that may break.

## What a bump means per surface

| Surface | Major (from 1.0) | Minor | Patch |
|---|---|---|---|
| Server API (WebSocket and HTTP messages, `server.info`) | Removes or changes the meaning of a message, field or status code | Adds messages or optional fields; before 1.0 may also change or remove them | Bug fixes; no wire-format change |
| Pack format (manifest, node contracts, pipeline schema, `.artalized/` layout) | Changes what an existing valid pack means, or stops accepting one | Adds optional manifest keys, node types or contract fields; before 1.0 may also tighten or remove | Bug fixes; every pack that installed before still installs |
| Client | Drops a platform or an interaction path users rely on | Adds screens, settings or platforms | Bug fixes and visual polish |

The client lives in its own repository and carries its **own** Semantic Version, independent of
the platform version; its release mechanics are documented there. What ties the two together is
the public add-on API major (below): the client declares the major it pins, and a client release
works with every platform release that serves that major. Its build number `+B` increments for each
build and never goes backwards (Android requires it); it carries no compatibility meaning.

## Pack compatibility ranges

A pack declares the platform versions it supports in `supported_artalized_version`. Installing a
pack whose range excludes the running platform fails, and the message names both the declared range
and the running version. This holds on the engine's `install-packs` path and on the server's
pack-install path, which reaches the engine.

First-party packs declare the range their platform version implies. Before 1.0 that is the current
minor line only, because a minor bump may break:

| Platform version | First-party pack range |
|---|---|
| `0.1.x` | `>=0.1.0, <0.2.0` |
| `0.4.x` | `>=0.4.0, <0.5.0` |
| `1.x.y` | `>=1.0.0, <2.0.0` |

`scripts/release.py` writes the range when it bumps, and `--check` fails when a manifest disagrees.
Third-party packs choose their own range; a pack that declares `<1.0.0` keeps installing on any
`0.x` platform, at the author's risk.

## The platform version and the public add-on API version

The server publishes a separate, independently versioned **public add-on API**
(`PUBLIC_API_VERSION` in [`server/artalized_server/public_api.py`](../server/artalized_server/public_api.py);
the client pins its major in its own repository). Add-on applications build against that
contract, and its major component is the compatibility boundary for them.

The two axes move independently:

- A platform minor or major bump does not imply an API major bump. The platform can gain features,
  or break pack authors, without touching the add-on contract.
- An API major bump does not imply a platform major bump. Before 1.0 it still ships in whatever
  platform release carries it, and is called out in the changelog.
- `artalized-server --version` reports the platform version and the public API major, so an operator can read each axis directly.

## Releasing

The commits since the last release choose the next version; see
[release.md](release.md#starting-a-release). Pushing a `vX.Y.Z` tag produces the release. `vX.Y.Z` is the only release tag.
