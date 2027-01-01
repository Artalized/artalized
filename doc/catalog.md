# Marketplace catalog

The catalog is a discovery layer for packs and add-ons, and nothing more. It exists because a
workspace declaration only serves someone who already knows a pack's origin and digest, and the
only listing the project could otherwise offer is a curated file in this repository, which makes
the maintainer the gatekeeper of the ecosystem — the exact thing Extensions Ship
Independently exists to avoid. See
[addon-deployment.md](addon-deployment.md#discovery-exists-resolution-still-does-not-go-through-it)
for how this fits next to the origin-and-digest install path, which the catalog never touches.

Source: `catalog/`, an independent component built and tested exactly like `server/` or
`pipeline/` (`uv sync && uv run pytest` from `catalog/`). It ships its own console script,
`artalized-catalog`, and is never started by, imported by, or required by `artalized-server` or
`artalized-engine` — nothing on the install path calls it, by construction (see
[Decoupled from install](#decoupled-from-install) below).

Publishing without review creates obligations the moment it opens: a typosquatted name, a
malicious entry, a compromised publisher account, and no route for a person who finds one of
those to do anything about it. The sections below — [Typosquat
protection](#typosquat-protection), [Abuse reporting](#abuse-reporting),
[Moderation](#moderation-suspend-and-remove), and [Publisher account
recovery](#publisher-account-recovery) — are what make that trade acceptable. A vulnerability in
the catalog's own code, rather than something to act on through these mechanisms, is reported
per [SECURITY.md](../SECURITY.md).

## What it stores, and what it deliberately does not

A catalog entry carries the minimum a consumer needs to decide whether to look closer, plus the
trust signals the catalog itself can vouch for:

| Field | Carries |
|---|---|
| `kind` | `pack` or `addon` |
| `name`, `description` | what it is |
| `publisher` | who registered it (`id`, `name`) |
| `origin` | where the artifact is fetched from — the exact `{"origin", "sha256"}` / `{"git", "ref"}` shape a workspace's own `.artalized/dependencies.json` declares, validated by the same parser the install path uses |
| `supported_artalized_version` | the platform compatibility range, in the same grammar a pack manifest declares it in |
| `version` | the pack's manifest version this record publishes, or `null` for a record submitted without one |
| `trust_signals.digest` | the origin's own identity (`sha256:<...>` or `git:<ref>`) |
| `trust_signals.publisher` | publisher identity |
| `trust_signals.source_link` | the same URL the artifact is fetched from — the catalog declares no second, unverified "homepage" field |
| `trust_signals.last_updated` | when the entry was last (re)submitted |
| `trust_signals.download_count` | a voluntary signal, see below |
| `trust_signals.signature` | `{"declared": true, "publisher": "<id>", "verified_by_catalog": false}` when the submitted `origin` carried a `publisher`/`signature` pair (REQ-SECURITY-005), or `{"declared": false}` |
| `status` | `active`, `suspended`, or `removed` — see [Moderation](#moderation-suspend-and-remove) |
| `disclosure` | the constant self-submitted disclosure, present on every entry unconditionally |

A submission's `origin` may optionally carry `publisher` and `signature`, the exact pair a pack
declaration's own origin block carries (REQ-SECURITY-005) — both or neither, a half-declared pair
is refused with the parser's own message. The catalog's own `publisher` field (`id`/`name`) is a
*catalog account*: whoever registered and authenticated to submit the entry, distinct from the
signature's `publisher`, which is the id a consuming workspace's own `trusted-publishers.json`
would look up. The catalog stores the pair and round-trips it in `origin` unchanged, so a consumer
can copy that block straight into their own `.artalized/dependencies.json` `packs` entry and get a
signed declaration back — but it never verifies the signature itself, since it holds no trust
policy and must stay off the install path (see [Decoupled from install](#decoupled-from-install)
below). `trust_signals.signature.verified_by_catalog` is always `false` for exactly that reason:
a declared signature here is asserted, not checked, and is verified only by the consuming
workspace at install time, against its own trust file.

What it never stores or serves: the artifact itself. There is no route in `catalog/artalized_catalog/api.py`
capable of reading pack or add-on bytes — every response is JSON metadata, so "the catalog never
serves the artifact bytes" is true because no code path exists that could, not because of a policy
a future change could quietly violate.

A submission may carry the pack's manifest `version` (a plain `MAJOR[.MINOR[.PATCH]]`). The catalog keeps one
record per `(publisher, kind, name, version)`: publishing a new version adds a record, and resubmitting an
existing version replaces that version's record in place. Each record is its own entry in the wire form, with
its own `id` and a `version` field (`null` for a record submitted without one), so a consumer can pin a version
or pick the newest one whose `supported_artalized_version` range includes its platform. This is still metadata
only: the catalog stores an origin and digest per version, never the artifact, and is not a second registry.
`artalized pack add <name>[@<version>]` is the consumer of this: see
[Adding a published pack](configuration.md#adding-a-published-pack-artalized-pack-add).

## Self-service, no core-repo change

A publisher registers and submits entirely through the catalog's own HTTP surface:

```bash
# 1. Register a publisher account (once). The token is shown exactly once.
curl -s -X POST http://127.0.0.1:8790/v1/publishers \
  -d '{"name": "Acme Packs", "email": "packs@acme.example"}'
# => {"publisher_id": "...", "token": "..."}

# 2. Submit (or republish) an entry, authenticated as that publisher.
curl -s -X POST http://127.0.0.1:8790/v1/entries \
  -H "Authorization: Bearer <token>" \
  -d '{
    "kind": "pack",
    "name": "branch-ops",
    "description": "Branch automation pack.",
    "origin": {"origin": "https://packs.example.com/branch-ops-1.0.0.tar.gz", "sha256": "<64 hex>"},
    "supported_artalized_version": ">=0.1.0, <1.0.0",
    "version": "1.0.0"
  }'
```

Neither step touches this repository. No pull request, no review, no maintainer in the loop — which
is also why every entry carries the disclosure: the catalog performs no review, no security audit,
and gives no endorsement of what it lists.

## Typosquat protection

Submitting a new `(kind, name)` — one that does not already belong to the submitting publisher —
is checked against every *other* publisher's entries, regardless of kind, for a confusably similar
name (`catalog/artalized_catalog/similarity.py`) — a pack and an addon sharing a confusable name is
the same impersonation risk AC-003 targets, so the check draws no kind distinction. Two names are
confusable when, after lowercasing,
stripping separators (`-`, `_`, `.`, spaces) and folding a handful of lookalike characters
(`0`→`o`, `1`→`l`, `3`→`e`, `5`→`s`, `8`→`b`, `$`→`s`, `@`→`a`), they are identical or within a
small edit-distance budget (1 for a normalized name of 6 characters or fewer, 2 otherwise). A
collision is refused outright — there is no moderation queue to act on a "flagged" state, so
refusing keeps this fully automatic:

```bash
curl -s -X POST http://127.0.0.1:8790/v1/entries \
  -H "Authorization: Bearer <token>" \
  -d '{"kind": "pack", "name": "branch0ps", ...}'
# => 409 Conflict
# {"error": {"code": "confusable_name", "field": "name",
#            "message": "'branch0ps' is confusably similar to the existing entry
#                        'branch-ops' (id=..., publisher='Acme Packs'); choose a
#                        more distinct name"}}
```

A publisher republishing under their own existing name is unaffected — that request updates the
existing entry in place (see above) and never reaches this check. Two entries of a *different*
publisher's own choosing (e.g. `branch-ops` and `branch-ops-cli`, both from the same publisher) are
likewise unaffected, since the check only compares against other publishers' entries.

## Abuse reporting

Anyone can report a catalog entry for abuse — no publisher account required:

```bash
curl -s -X POST http://127.0.0.1:8790/v1/entries/<entry-id>/reports \
  -d '{"reporter": "someone@example.com", "reason": "This is a typosquat of branch-ops."}'
# => 201 {"id": "...", "entry_id": "...", "reporter": "...", "reason": "...", "created_at": "..."}
```

`reporter` and `reason` are free text — no authentication, matching "any consumer... without
needing a publisher account". A deployment's moderator reviews filed reports and, if warranted,
acts via [suspend or remove](#moderation-suspend-and-remove):

```bash
curl -s http://127.0.0.1:8790/v1/reports \
  -H "Authorization: Bearer <moderator-token>"
# => {"reports": [{"id": "...", "entry_id": "...", "reporter": "...", ...}, ...]}

curl -s 'http://127.0.0.1:8790/v1/reports?entry_id=<entry-id>' \
  -H "Authorization: Bearer <moderator-token>"
```

## Moderation (suspend and remove)

Moderation authority is delegated to whoever operates a given catalog deployment — there is no
centralized, platform-run moderator account. An operator supplies a shared secret when starting
their own instance:

```bash
artalized-catalog serve --moderator-token <a-secret-you-choose>
# or: ARTALIZED_CATALOG_MODERATOR_TOKEN=<a-secret-you-choose> artalized-catalog serve
```

Every moderation-gated route below requires that exact token as a bearer credential, and fails
closed (`503`, `moderation_not_configured`) when the operator has not set one — no bearer is ever
treated as a moderator by default.

**Suspend** keeps an entry visible in search, marked `status: "suspended"` — the deliberate default
is transparency (a consumer sees the caveat) over silently disappearing (which an attacker defeats
anyway by republishing under a near-identical name; see [Typosquat
protection](#typosquat-protection)):

```bash
curl -s -X POST http://127.0.0.1:8790/v1/entries/<entry-id>/suspend \
  -H "Authorization: Bearer <moderator-token>"
```

**Remove** excludes an entry from search and from direct lookup (`GET /v1/entries/<id>` then
returns `404`), as if it never existed on the discovery surface. The row itself is retained (not
deleted) for the operator's own audit trail:

```bash
curl -s -X POST http://127.0.0.1:8790/v1/entries/<entry-id>/remove \
  -H "Authorization: Bearer <moderator-token>"
```

**Neither action touches an install already made or in flight.** A workspace's own
`.artalized/dependencies.json` carries the origin and digest an install needs; nothing on the
install path ever calls the catalog (see [Decoupled from install](#decoupled-from-install)), so a
suspended or removed entry's prior consumers keep installing exactly as before. Only future
*discovery* of the entry is affected — a new consumer searching the catalog either sees the
suspended flag or does not see the entry at all.

There is no reinstate endpoint: AC-002 asks only for suspend and remove, so no reversal path is
invented here. An operator can update the row directly against their own database if a suspension
proves mistaken.

## Publisher account recovery

A publisher whose token is lost or compromised does not need that token, or any cooperation from
whoever now holds it, to recover. The account's deployment operator verifies the request
out-of-band (for example, against the email the account was registered with) and then resets the
token — this invalidates the old one immediately, before issuing a new one:

```bash
curl -s -X POST http://127.0.0.1:8790/v1/publishers/<publisher-id>/reset-token \
  -H "Authorization: Bearer <moderator-token>"
# => {"publisher_id": "...", "token": "...", "note": "the token is shown once ..."}
```

The old token stops authenticating the moment this call returns. See
[SECURITY.md](../SECURITY.md#compromised-publisher-account-recovery) for the reporting path a
publisher uses to reach an operator in the first place.

## Search

```bash
curl -s 'http://127.0.0.1:8790/v1/entries?q=branch&kind=pack'
curl -s http://127.0.0.1:8790/v1/entries/<entry-id>
```

A search with no `q` lists everything; `kind` narrows to `pack` or `addon`.

## Decoupled from install

Installing a cataloged pack never consults the catalog. A workspace's `.artalized/dependencies.json`
already carries the origin and digest an install needs (`artalized_pipeline.pack_sources`), and
nothing in `pipeline/` or `server/` imports, calls, or depends on `catalog/` — not for a first
install, not for an update check, not for anything. An entry's `origin` field is only ever a
*copy* a publisher submitted and a consumer may paste into their own declaration; installing from
it never round-trips through the catalog to fetch, verify, or confirm anything.

The practical consequence: the catalog being unreachable, withdrawn, or permanently shut down
leaves every existing and every new install working exactly as before. `catalog/tests/test_api.py`
proves the metadata-only surface; the decoupling itself is proven the same way the platform proves
any other structural absence — by there being no import, no call, and no code path to remove.

## Download count is a voluntary signal, not an observed one

Because the catalog never sits on the install path, it cannot observe an actual install the way a
package registry that serves bytes can. `POST /v1/entries/<id>/downloads` lets any client that
chooses to report a fetch increment the counter — no authentication required, since an installer
following a workspace's own declaration never touches the catalog and therefore never holds a
publisher credential to report with. This keeps the trust signal honestly optional rather than
implying an accuracy the metadata-only design cannot back.

## Storage

`catalog/artalized_catalog/store.py` — SQLite, default `~/.artalized/catalog.db`, overridable via
`artalized-catalog serve --db <path>`. A store of its own: this is not pipeline run state and does
not share `~/.artalized/state.db`.

## Superseded

[doc/ecosystem.md](ecosystem.md) was the interim, pull-request-gated listing this catalog replaces.
It now points here instead of carrying its own table.
