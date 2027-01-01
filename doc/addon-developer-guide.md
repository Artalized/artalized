# Add-on developer guide

This guide walks the whole path of building an Artalized add-on: build against the published
contract, obtain a credential and register, declare a manifest, be granted, test against a server
you stand up on demand, and release a version that pins a compatible API major.

The contract itself — version line, compatibility policy, discovery, handshake, manifest schema,
and the verb stability table — is the [public add-on API reference](public-addon-api.md). This
guide is the how-to; the reference is the what.

The public add-on API is licensed under the Apache License, Version 2.0, like the rest of
Artalized -- see the root [`LICENSE`](../LICENSE). You may build against it freely, under the same
terms.

The worked example throughout is **Branch Atlas**, the first add-on: a Flutter application that
renders a git branch graph from a server-side pack and triggers integration pipelines. **Branch
Atlas is in development and not yet released: no manifest or download of it is published.** Its
identifiers, commands and file names below are worked examples — replace them with your own
add-on's, and write your own manifest as [step 2](#2-declare-a-manifest) shows. The platform
carries no Branch Atlas code; an add-on ships in its own repository, built only against this
contract.

Every envelope and command below is executed, not narrated: the automated guide-path test
(`server/tests/integration/test_addon_developer_guide_path.py`) drives exactly these steps against
a real server and fails when the guide and the server disagree.

## 1. Build against the published contract

An add-on is a client of the server's WebSocket API. It executes no code on the platform host and
is bounded by the authenticated, capability-scoped API surface — so "building an add-on" means
building a WebSocket client, in any language, against the verbs the
[verb stability table](public-addon-api.md#verb-stability-classification) marks **public**.

Ground rules that keep your add-on compatible within a major:

- **Pin one constant.** Hold the API major you target in a single place. Branch Atlas compiles
  `kArtalizedApiMajor = 1` into its transport layer; everything else derives from it.
- **Discover before you connect.** `GET /api` on the server's host and port, compare
  `public_api_major` against your pinned major, and fail closed on a mismatch without
  authenticating. Never retry a major mismatch as if it were a transport error.
- **Ignore what you do not know.** New fields and new event types arrive additively within a
  major. A client that rejects unknown fields breaks on every additive release.
- **Expect denial per request.** Your credential proves identity, not permission. Any verb can
  answer `error` / `not_authorized` when the grant behind it is missing or has just been revoked;
  surface that as a permission problem, not a bug.

## 2. Declare a manifest

Write the manifest that declares what your add-on needs — its identity, metadata, the API major it
targets, and the capabilities it requires in exactly the grant store's vocabulary
(`read` / `trigger` / `write` on a project id or `*`). Branch Atlas reads the branch graph and
triggers integration pipelines, so it declares:

```json
{
  "manifest_version": 1,
  "addon": "branch-atlas",
  "name": "Branch Atlas",
  "version": "0.1.0",
  "description": "Git branch overview and integration control",
  "api_major": 1,
  "capabilities": [
    { "capability": "read", "scope": "*" },
    { "capability": "trigger", "scope": "*" }
  ]
}
```

Declare what you need, not everything: the manifest is the record an operator reads when deciding
what to grant, and a request for `*` scope on every capability reads exactly like what it is. The
schema is specified in [the reference](public-addon-api.md#the-add-on-manifest); a malformed
manifest, or one targeting a major the server does not serve, is rejected at registration with a
structured error naming the offending field.

If your add-on calls a **pack-provided** capability over `pack.query` / `pack.subscribe`, declare it
too — in the separate `pack_dependencies` array, which names pack capabilities rather than grant
verbs. Branch Atlas is inert without a pack serving `branch-graph`, so it adds:

```json
  "pack_dependencies": [
    { "capability": "branch-graph", "kind": "query" }
  ]
```

Declaring it grants you nothing and asks the operator for nothing. What it does is let the platform
tell the operator, at registration and again on demand
(`artalized addon pack-dependencies <identity>`), whether an installed pack in each workspace you
are scoped to actually serves what you call — so a missing prerequisite surfaces while they can
still act on it, rather than as your first failed `pack.query`.

### Sign the manifest, optionally

Signing lets an operator's server verify who published your manifest before it stores it, instead
of taking the `addon` field on faith. Generate a keypair once, keep the private key, and hand out
the public one:

```bash
artalized-engine publisher-keygen --out my-publisher.key
# Wrote private key to my-publisher.key (mode 0600).
# Public key: ed25519:M9OuviRzIL6hhwNDqibJCs5czub2Z1xpKPDTHNmgkz0=
```

Sign each release of the manifest with the private key. `branch-atlas.manifest.json` stands for
your own manifest, written as in [step 2](#2-declare-a-manifest):

```bash
artalized-engine sign-addon --key my-publisher.key --publisher my-publisher \
  --manifest branch-atlas.manifest.json --out branch-atlas.manifest.signed.json
```

This adds a top-level `publisher_signature` covering the manifest's every field by canonical-JSON
digest — editing anything, including a capability, after signing invalidates it. Give operators
your public key alongside the manifest; they add it to their own trust file once
(`.artalized/trusted-publishers.json` in the server's anchor workspace) and every signed release
you publish after that registers as verified with no further trust decision from them. An
unsigned manifest still registers in a workspace that does not require one — signing is additive,
never a prerequisite for `addon install` to work at all. The full trust-file format and refusal
reasons are documented in [Step 2 of the deployment guide](addon-deployment.md#step-2--admit-the-add-on-and-get-a-pairing-profile).

## 3. Stand up a server you can test against

Develop against a local server you control. From the platform repository:

```bash
cd server && uv sync
uv run python -m artalized_server --dev-identities ../demo/addon-identities.json
```

`--dev-identities` starts the server with authentication on, verifying against a local fixture
instead of Google, so an owner identity and your add-on can both be presented without real
accounts. It is refused on a non-loopback bind — it is a development fixture, and
`GET /api` reports `"connection": "dev-identities"` so nothing observed against it is mistaken
for production evidence. Do not use `--no-auth` for add-on work: no-auth mode binds one shared
anonymous session that can never be classified as an add-on, so every gate you are building
against stays silently disengaged.

The server prints the address it bound (`Artalized server running on ws://127.0.0.1:<port>`).
Confirm it and check the contract version you are speaking:

```bash
curl -s http://127.0.0.1:<port>/api
```

## 4. Register and obtain your credential

Registration is an operator action (on your dev server, you are the operator — a loopback
connection is the owner). The `artalized` CLI authenticates with the session token in
`~/.artalized/config.toml`; on the dev-identities server from step 3, obtain one by
authenticating once with the fixture owner token (`{"type": "auth", "id_token":
"demo-owner-token"}` answers with a `session_token`) and configure it:

```toml
[server]
url = "ws://127.0.0.1:<port>"

[auth]
session_token = "<owner-session-token>"
```

Then register the add-on with its manifest, asking for a connection profile — the pairing artifact
that carries the credential together with the endpoint and contract version it belongs to:

```bash
uv run --project cli artalized addon register branch-atlas \
    --label "Branch Atlas" --manifest manifest.json --json > branch-atlas.profile.json
```

```json
{
  "profile_version": 1,
  "addon": "branch-atlas",
  "label": "Branch Atlas",
  "credential": "<opaque-token>",
  "endpoint": "ws://127.0.0.1:<port>",
  "public_api_version": "1.21.0-alpha",
  "public_api_major": 1
}
```

That file is the whole handoff from operator to add-on: your add-on reads it as its connection
configuration rather than being separately told a URL and a secret.

```python
import json

# The one pinned constant from step 1.
ARTALIZED_API_MAJOR = 1

with open("branch-atlas.profile.json", encoding="utf-8") as handle:
    profile = json.load(handle)

if profile["profile_version"] != 1:
    raise SystemExit(f"unsupported profile version {profile['profile_version']}")
if profile.get("public_api_major") != ARTALIZED_API_MAJOR:
    raise SystemExit(f"server serves major {profile.get('public_api_major')}")

endpoint, credential = profile["endpoint"], profile["credential"]
```

Pinning both versions in that order is the point of having two: `profile_version` says whether you
can read the document at all, `public_api_major` says whether you should connect to the server it
describes. Every field is specified in [the public add-on API reference](public-addon-api.md).

Treat the profile exactly as you would a bare credential — an injected secret, never committed,
never logged. It is a *rendering* of the once-only registration reply, not a way to read the
credential back: the server keeps only a digest, so a lost profile is replaced by re-registering
(which issues a fresh credential and invalidates the old one — re-registration is the rotation
path), never recovered. Revoking the credential
(`artalized addon credential-revoke branch-atlas`) cuts authentication without touching the
registration, its manifest, or its grants.

Dropping `--json` prints the same registration as human-readable lines instead, with the
credential on a line of its own and no other artifact:

```text
registered add-on branch-atlas (Branch Atlas) with no capabilities; grant one with `artalized addon grant`
credential (shown once, store it now): <opaque-token>
```

The equivalent raw envelope, if you drive the registration from your own tooling, is
`{"type": "addon_register", "identity": "branch-atlas", "label": "...", "manifest": {...}}` on an
owner-authenticated connection; its `addon_registered` reply carries the same credential,
`public_api_version` and `public_api_major` the profile is assembled from.

## 5. Connect, and observe deny-by-default

Authenticate with the credential — no interactive login, no human account standing in:

```json
{ "type": "auth", "addon_token": "<opaque-token>" }
```

```json
{ "type": "auth_ok", "session_token": "...", "user_id": "addon:branch-atlas", "principal": "addon" }
```

Registering declared a request; it granted nothing. Until an operator grants a capability, every
grantable verb is denied:

```json
{ "type": "list_projects" }
```

```json
{
  "type": "error",
  "code": "not_authorized",
  "reason": "capability_not_granted",
  "message": "'list_projects' requires the 'read' capability on '*', which this add-on has not been granted"
}
```

This is the state to build your permission-denied UX against — Branch Atlas renders it as its
"awaiting grant" screen rather than an error toast.

## 6. Be granted

The operator reviews what you asked for next to what you hold, then grants explicitly:

```bash
uv run --project cli artalized addon grants branch-atlas
# declared but not granted: read on *, trigger on *
uv run --project cli artalized addon grant branch-atlas --capability read --scope "*"
```

With `read` granted you can also see which git worktrees are held by a run: send
`{"type": "worktrees.list", "project_id": "<id>"}` and, on a project-scoped `runs.subscribe`,
react to the `worktree_lock_changed` frame (`acquired`, `released`, `reclaimed`). See
[Worktree occupancy](server-websocket-api.md#worktree-occupancy-worktreeslist).

With `read` granted you can also group a project's runs into lines of work: send
`{"type": "lines.list", "project_id": "<id>"}` and, on a project-scoped `runs.subscribe`, react to
the `line_of_work_changed` frame. See
[Lines of work](server-websocket-api.md#lines-of-work-lineslist).

Grants are read live on every request: the grant admits your very next request on the same open
connection, and a revocation denies it just as immediately. Re-run your denied verb from step 5 —
it now answers. Verbs whose capability you were not granted (for Branch Atlas: any `write` verb)
stay denied, which is worth an explicit test in your suite.

## 7. Test your add-on

Test against the real server, standing it up on demand in your harness the same way step 3 does —
the platform's own guide-path test does exactly this in-process. Cover at least:

- **Discovery gate** — your client accepts a matching `public_api_major` and fails closed
  (without authenticating) on a mismatched one.
- **Credential paths** — a valid credential reaches `auth_ok` with `principal: "addon"`; an
  invalid or revoked one surfaces your terminal auth-error state, and your client does not retry
  it.
- **Grant transitions** — denied before the grant, admitted after it, denied again after
  revocation, on one connection.
- **Reconnect recovery**, if your add-on consumes a broadcast — that a signal raised while you
  were disconnected is still acted on once. The
  [incident escalation contract](public-addon-api.md#incident-escalation-contract) is the worked
  example: it pairs the `incident_created` broadcast with an `incidents.list` catch-up query and
  a content-derived `incident_key`, so an incident seen on both paths escalates once. Any
  broadcast consumer needs the same shape — a catch-up query and a stable key to deduplicate on.

Branch Atlas additionally keeps an in-process fake socket for UI development; its fixtures are
captured from the real server's envelopes, and the real-server suite above is what keeps those
fixtures honest.

## 8. Release with a pinned major

Release your add-on as a versioned artifact in its own repository, on its own cadence. The
compatibility rules:

- Your add-on's own version (`version` in the manifest) is yours; move it as you like.
- Pin the public API major you build against (`api_major` in the manifest, one constant in your
  code). Within that major the server only changes additively, so a server upgrade never requires
  an add-on release.
- When the platform publishes a new major, port deliberately: update the pinned constant and the
  manifest's `api_major`, and re-register the manifest. A published major bump is the only event
  that can require this.

Publishing means releasing that versioned artifact; where add-ons are listed or discovered is out
of this contract's scope. Registration of your released add-on on a production server is its
operator's action, with the same workflow you performed in step 4 — ship your manifest with your
release artifact so the operator can register exactly what you declared.

## 9. Match the Artalized look

An add-on that sits beside the Artalized client reads best when it looks like it. The client's
colors, type and spacing are published as the **house-style tokens**, so you can use them without
copying a value. Using them is optional for a third-party add-on. First-party add-ons are expected
to use them.

The files hold the surface, text and accent colors for the dark and the light theme, the hues of
run states and node kinds, the type scale, and spacing, radii and icon sizes. They come as
`tokens.json`, as a CSS file with custom properties and as a Flutter package. All are licensed under
Apache-2.0. The type faces are not included; IBM Plex Sans and JetBrains Mono are available under
the SIL Open Font License 1.1.

Every version has its own directory, which never changes once it is published. Pin one version in
one place, and check what you downloaded:

```bash
version=0.1.0
base="https://artalized.com/downloads/house-style/v${version}"
curl -fsSO "${base}/artalized-house-style.css" -fsSO "${base}/README.md" -fsSO "${base}/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
```

The `README.md` you just downloaded names every token and shows its use in CSS and Flutter.

Upgrade deliberately: raise the pinned version, read its `CHANGELOG.md` for the tokens that changed,
and look at your screens in both themes before you release. Before 1.0.0 a minor version may remove
or rename a token.

Keep the meaning of the colors too. A status hue always states what a run is doing, and the accent
marks selection, focus and the primary action. Used as decoration, they tell a reader something that
is not true.
