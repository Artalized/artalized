# Public add-on API

This document is the published contract for building an Artalized add-on: a third-party client
that connects to the server's WebSocket endpoint as its own governed identity. It defines the
version line and compatibility policy, pre-authentication discovery, the authentication handshake,
the add-on manifest, the registration workflow, and the stability classification of every verb the
server dispatches.

The full envelope-by-envelope reference for each verb lives in
[server-websocket-api.md](server-websocket-api.md). That document describes the whole server
surface, including internal verbs; this one defines which parts of it are contract, and the
add-on-specific surfaces (discovery, credential, manifest) that make the contract usable. The
step-by-step path from empty directory to released add-on is the
[add-on developer guide](addon-developer-guide.md).

This contract surface is licensed under the Apache License, Version 2.0, like the rest of
Artalized -- see the root [`LICENSE`](../LICENSE). An add-on may depend on it freely, under the
same terms.

## Version and compatibility policy

<!-- generated:public-api-version:begin (regenerate with tools/generate_public_api_reference.py) -->
The current public add-on API version is **`1.21.0-alpha`** (major `1`).
<!-- generated:public-api-version:end -->

The public API version is its own semantic-version line. It is distinct from the platform release
version and from the platform range a pack declares (`supported_artalized_version`): a platform
release that does not change the contract does not move this version, and a client pins
compatibility on this line only.

The version is held in exactly one machine-readable place in the server
(`artalized_server/public_api.py`); the discovery document, `server.info`, and this reference all
derive from it. The statement above is regenerated from that constant and verified by an automated
test, so this document cannot restate a stale literal.

**The MAJOR component is the compatibility boundary.** A client whose pinned major equals the
server's advertised major may connect; any other major must fail closed without authenticating.

Within one major, changes are **additive** and non-breaking:

- adding a new verb, a new server-pushed event type, or a new capability value,
- adding a new optional field to an existing request, reply, or event,
- reclassifying a verb from internal to public,
- richer grant vocabulary (absorbed additively when the enforcement layer grows it).

A client must therefore ignore fields and event types it does not know.

The following are **breaking** and require a new major:

- removing or renaming a public verb, or reclassifying it from public to internal,
- removing, renaming, or retyping a field in a public request, reply, or event,
- changing the authentication handshake or the meaning of an existing error code,
- changing the manifest schema incompatibly (`manifest_version` moves with it).

While the version carries a pre-release identifier (`-alpha`), the contract is published but not
yet frozen; the policy above already governs how it will move. The pre-release identifier is
dropped when the stability promise can be kept.

## Discovery (before authentication)

A connecting client can read the server's advertised version and authentication mode before
presenting any credential, over plain HTTP on the same host and port as the WebSocket endpoint:

```text
GET /api
```

```json
{
  "service": "artalized",
  "public_api_version": "1.21.0-alpha",
  "public_api_major": 1,
  "authentication": {
    "connection": "google-oauth",
    "addon": "registration-token"
  }
}
```

- `public_api_version` / `public_api_major` — the advertised contract version. A client whose
  pinned major differs fails closed here, without ever opening the WebSocket or presenting a
  credential.

A client therefore runs `GET /api` before it opens the WebSocket and applies its major-match rule
there; on a major mismatch it never authenticates. The handshake reply is not a version channel:
`auth_ok` carries no version, so a client that waits for the handshake to learn the version has
already presented its credential to a server it may not be compatible with.
- `authentication.connection` — how the server establishes a caller's identity: `google-oauth`
  (production), `dev-identities` (a local development fixture; nothing observed is evidence about a
  production deployment), or `none` (no-auth mode; no connection can be classified as an add-on).
- `authentication.addon` — how a registered add-on authenticates; always `registration-token`.

The discovery document's shape is **frozen across majors**: fields are never removed or renamed,
only their values change. This is deliberate — discovery must not depend on the part of the
contract a future major may break, so an incompatible client can always learn why it is
incompatible. Discovery is not part of the WebSocket envelope contract, and it costs no
speculative authentication round trip.

An authenticated client can also read `public_api_version` from the `server.info` verb.
The same reply carries the additive `tunnel_status` (`disabled|starting|up|down|stopped`) and
`tunnel_url` (`wss://...` or `null`) fields of the server-managed tunnel; see
[`server.info`](server-websocket-api.md#server-info-serverinfo).

## Authentication

The handshake verbs are `auth` and `resume`, answered by `auth_ok` or `auth_error` (see
[server-websocket-api.md](server-websocket-api.md#connection-and-authentication) for the full
envelopes). There is no `connect` / `connect.ok` verb: a client with a connect state machine of its
own maps it onto `auth` → `auth_ok` / `auth_error`, treating `auth_error` as its terminal
unauthorized outcome. An add-on authenticates non-interactively with the credential its
registration issued:

```json
{ "type": "auth", "addon_token": "<registration-issued-credential>" }
```

```json
{ "type": "auth_ok", "session_token": "<token>", "user_id": "addon:<identity>", "principal": "addon" }
```

An unknown or revoked credential is refused with `auth_error` / `invalid_addon_credential`. An
envelope carrying both `id_token` and `addon_token` is refused. On a server whose connection
authentication is `none` (no-auth mode), presenting `addon_token` is refused with `auth_error` /
`addon_auth_unavailable` before the credential is even resolved — no-auth mode never classifies a
connection as an add-on, exactly as the discovery document advertises. The same refusal applies to
`resume` with a session token that an add-on credential established during an earlier auth-enabled
run: persisted sessions cannot re-open the add-on path on a no-auth instance.

**The credential is an identity carrier only.** It encodes no capability, no verb, and no
workspace scope; the server never derives authorization from it. Every request an add-on makes is
evaluated live against the capability grants its identity holds in the grant store — an add-on
holding a credential and no grants can connect and do nothing else. There is deliberately no
scoped bearer token in this contract, and no such token will be added: authorization lives in the
grant store and nowhere else. A client presents the registration-issued credential unchanged and
expects denial per request (`error` / `not_authorized` on any verb whose grant is missing or was
just revoked) rather than scope enforcement at connect time; its declared capabilities become real
only when an operator grants them.

The credential is issued at registration, shown exactly once in the `addon_registered` reply, and
stored server-side only as a digest. It is revocable independently of the add-on's registration
(`addon_credential_revoke`), and revocation takes effect on the add-on's very next request.
Re-registering the add-on rotates the credential: the previous one stops authenticating
immediately.

## The add-on manifest

An add-on declares the capabilities it requires in a manifest submitted at registration. The
manifest is a **request, never a grant**: the server validates and stores it so the operator can
read what the add-on asked for next to what it actually holds, and grants remain an explicit
operator action. No code path derives a grant from a manifest.

The example below is the manifest of Branch Atlas, the first add-on. Branch Atlas is in development
and not yet released: no manifest or download of it is published. Its identifiers and file names
in this document are worked examples — replace them with your own add-on's, and write your own
manifest as described here and in the developer guide's
[Declare a manifest](addon-developer-guide.md#2-declare-a-manifest) step.

```json
{
  "manifest_version": 1,
  "addon": "branch-atlas",
  "name": "Branch Atlas",
  "version": "0.1.0",
  "description": "Git branch overview and integration control",
  "homepage": "https://example.com/branch-atlas",
  "api_major": 1,
  "capabilities": [
    { "capability": "read", "scope": "*" },
    { "capability": "trigger", "scope": "proj-a", "pack": "artalized/branch-atlas" }
  ],
  "pack_dependencies": [
    { "capability": "branch-graph", "kind": "query" },
    { "capability": "branch-graph-live", "kind": "subscribe" }
  ]
}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `manifest_version` | yes | Manifest schema revision; currently `1`. |
| `addon` | yes | The add-on's identity — the string it is registered and granted under. |
| `name` | yes | Human-readable display name. |
| `version` | yes | The add-on's own release version. |
| `description` | no | Human-readable description. |
| `homepage` | no | Project or documentation URL. |
| `api_major` | yes | The public API major the add-on targets. |
| `capabilities` | yes | The declared capability requests (may be empty). |
| `pack_dependencies` | no | The pack capabilities the add-on calls, reported on but never granted. |

`capabilities` uses **exactly the vocabulary the grant store enforces**: each entry is
`{"capability": "read" | "trigger" | "write", "scope": "<project-id>" | "*", "pack"?:
"<pack-name>"}` — nothing finer, nothing else. Approving a manifest is therefore a mechanical
operator action, not a translation exercise, and the manifest can never express a declaration the
enforcement path cannot honor.

`pack` is optional and, when present, is the same qualifier a grant can carry: it narrows the
declared request to a target carrying that pack's provenance (currently meaningful for `trigger` on
a pipeline, and for the `pack.query` / `pack.subscribe` / `pack.unsubscribe` capability family).
Omitting it declares an unqualified request, exactly as before the qualifier existed.

`pack_dependencies` is the **second, separate** vocabulary: the names of the *pack-provided*
capabilities the add-on calls over `pack.query` / `pack.subscribe`. Each entry is
`{"capability": "<pack-capability-name>", "kind": "query" | "subscribe"}`, where `kind` is optional
— declare it and the check is exact, omit it and any kind serving the name satisfies the
dependency. An add-on is inert without a pack providing what it calls, and this field is how it
says so.

**A declared dependency is a prerequisite the platform reports on — never a request it fulfills.**
No authorization path reads `pack_dependencies`: it creates no grant, implies none and widens none,
so an add-on that declares a dependency and holds no grant is refused exactly as one that declared
nothing. The two arrays are kept apart in the manifest, in the stored wire form and in every reply
precisely so a prerequisite can never be mistaken for an approval. What the platform does with it
is resolve it against the packs actually installed in the workspaces the add-on is scoped to, and
report the outcome — at registration, and again on demand.

Omitting the field entirely is normal and changes nothing: the manifest parses, registers and lists
exactly as it did before the field existed, with no empty array defaulted into the stored form.

A malformed manifest — missing field, wrong type, unknown field, unknown capability value — is
rejected at registration with a structured error naming the offending field
(`error` / `invalid_manifest`), and nothing is stored. The capability shape is part of that check:
`capabilities` is a flat list of `{capability, scope}` entries (with the optional `pack`
qualifier) next to an integer `api_major`, so a domain-keyed object (`{"read": [...], "runs":
[...]}`), a string version baseline, named pipelines or a pack-provided capability name in
`capabilities` is rejected as `invalid_manifest` — pack-provided capabilities belong in
`pack_dependencies`. A manifest whose `api_major` is not the
major this server serves is rejected with `error` / `incompatible_api_major`.

## Registration workflow

Registration is an operator action performed against a running server with the owner-only
`addon_*` verbs (or the `artalized addon` CLI):

1. **Register** — `addon_register {identity, label?, manifest?}` admits the identity to the add-on
   namespace, stores its manifest, and issues its credential. The reply carries the credential in
   plaintext exactly once; the operator hands it to the add-on out of band. It also carries
   `pack_dependency_report`, answering "will this add-on work here?" — see step 5.
2. **Review** — `list_addons` shows each registered add-on with its stored manifest;
   `list_addon_grants {identity}` shows the grants the identity actually holds next to its
   declared capabilities, including both directions of the difference (`declared_not_granted`,
   `granted_not_declared`).
3. **Grant** — `addon_grant_add {identity, capability, scope, pack?}` is the explicit operator
   action that authorizes anything. A freshly registered add-on holds no grants. `pack` is optional;
   when given, it narrows the grant to a target carrying that pack's provenance.
4. **Revoke** — `addon_grant_revoke` removes one grant (or all of them);
   `addon_credential_revoke {identity}` revokes the credential without touching the registration,
   its manifest, or its grants; `addon_unregister {identity}` withdraws the identity entirely,
   revoking its grants and credential and ending all its sessions, also when it is not connected.
5. **Re-check prerequisites** — `list_addon_pack_dependencies {identity}` re-runs the manifest's
   `pack_dependencies` check against the identity's *current* scope and the packs *currently*
   installed, returning the same `pack_dependency_report` registration returned. Scope and installed
   packs both change long after registration — and a freshly registered add-on holds no grants at
   all, so its registration-time report evaluates zero workspaces — which is exactly why the check
   is re-runnable. It re-registers nothing and neither mints nor rotates a credential. Shape and
   semantics: [`list_addon_pack_dependencies`](server-websocket-api.md#list_addon_pack_dependencies).

A check that cannot be produced at all — an unreadable state store or scoped workspace — is always
distinguishable from one that found nothing declared. Registration says so on
`pack_dependency_report_error` and still issues the credential; the re-check answers
`pack_dependency_report_failed` instead of a report. A `null` `pack_dependency_report` therefore
never means anything but "the manifest declared no `pack_dependencies`".

Grants are looked up live on every request, so every revocation above takes effect on the add-on's
very next request.

## The connection profile

The credential exists in plaintext for exactly one moment, and everything else an add-on needs to
reach the deployment that issued it — which endpoint, which contract version — is known at that
same moment. The **connection profile** is that moment rendered as one machine-readable document,
so pairing an add-on with a deployment is a transfer rather than a transcription. In the command
below, `manifest.json` is your own add-on's manifest, written as [The add-on
manifest](#the-add-on-manifest) describes and as the developer guide's
[Declare a manifest](addon-developer-guide.md#2-declare-a-manifest) step shows:

```bash
artalized addon register branch-atlas --label "Branch Atlas" --manifest manifest.json --json
```

```json
{
  "profile_version": 1,
  "addon": "branch-atlas",
  "label": "Branch Atlas",
  "credential": "<opaque-token>",
  "endpoint": "ws://127.0.0.1:8765",
  "public_api_version": "1.21.0-alpha",
  "public_api_major": 1
}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `profile_version` | yes | Profile schema revision; currently `1`. |
| `addon` | yes | The add-on's identity — the string it is registered and granted under. |
| `label` | yes | Operator-facing name; falls back to the identity when none was given. |
| `credential` | yes | The registration-issued credential, in plaintext. This document is the only place it is ever readable. |
| `endpoint` | yes | The WebSocket endpoint the credential was issued from, and the one it authenticates against. |
| `public_api_version` | no | The public API version the issuing server advertises. Absent from a server that predates the field. |
| `public_api_major` | no | That version's major — the compatibility boundary the add-on pins on. Absent under the same condition. |

`profile_version` is **not** `public_api_major`. The wire contract and this pairing artifact are
versioned separately on purpose: the profile is a document an add-on parses at configuration time
and may need to change shape independently of the verbs it later calls, so it carries a revision
of its own to pin. Within one `profile_version` the change policy matches the wire contract's —
new optional fields may appear, and a consumer ignores what it does not recognize.

The profile is produced **only where the credential exists**: the `addon_register` action, and the
re-registration that rotates the credential. No other action can reproduce it, because the server
keeps only a digest — `list_addons`, `list_addon_grants` and the revocation verbs carry no
credential field, and a lost profile is replaced by re-registering, never recovered.

`--json` changes the success output only. A registration the server refuses — invalid identity,
malformed manifest, incompatible manifest major, non-owner caller — writes nothing at all to
stdout and keeps its structured error on stderr, so a consumer parsing stdout never reads a
half-formed profile. Without `--json`, registration prints its human-readable lines unchanged.

The profile deliberately excludes the stored manifest: the add-on authored it, and an operator can
read it back with `list_addons`. A profile is what the add-on needs to *connect*, not a transcript
of its registration.

## Verb stability classification

Every verb the server dispatches is classified **public** or **internal**, in the same
single place that classifies its capability (`artalized_server/capabilities.py`). An automated
test fails when a dispatchable verb is unclassified, and the table below is regenerated from that
classification — it is derived, never maintained by hand.

- **public** — part of this contract, covered by the compatibility policy above.
- **internal** — reachable by the platform's own clients (or reserved to the workspace owner) but
  outside the compatibility promise; it may change or disappear in any release. Deprecated verbs
  are internal regardless of grantability.

`pipeline_analytics.rollup` is deprecated in favor of `pipeline_audit.get`. It stays public and
keeps answering until the client requirement that removes it ships, because reclassifying a public
verb as internal is a breaking change.

<!-- generated:verb-classification:begin (regenerate with tools/generate_public_api_reference.py) -->
| Verb | Stability | Capability |
| --- | --- | --- |
| `account_add` | internal | owner-only |
| `account_remove` | internal | owner-only |
| `account_request_ignore` | internal | owner-only |
| `account_sign_out` | internal | owner-only |
| `accounts.subscribe` | internal | owner-only |
| `accounts_list` | internal | owner-only |
| `add_project` | internal | owner-only |
| `addon_credential_revoke` | internal | owner-only |
| `addon_grant_add` | internal | owner-only |
| `addon_grant_revoke` | internal | owner-only |
| `addon_register` | internal | owner-only |
| `addon_release` | internal | owner-only |
| `addon_unregister` | internal | owner-only |
| `admin_restart` | internal | owner-only |
| `allowlist_add` | internal | owner-only |
| `allowlist_remove` | internal | owner-only |
| `allowlist_set_access` | internal | owner-only |
| `audit_list` | internal | owner-only |
| `audit_patches.approve` | public | trigger |
| `audit_patches.get` | public | read |
| `audit_patches.list` | public | read |
| `audit_patches.plan` | public | trigger |
| `audit_show` | internal | owner-only |
| `auth_mode.set` | internal | owner-only |
| `branches.list` | public | read |
| `chat.get_thread` | public | read |
| `chat.list_threads` | public | read |
| `chat.mark_read` | public | write |
| `chat.post_message` | public | write |
| `config_show` | internal | owner-only |
| `debug.inspect_paused_node` | public | read |
| `debug.patch_and_resume` | public | write |
| `debug.pause_node` | public | trigger |
| `deep_audit.approve` | public | trigger |
| `deep_audit.get` | public | read |
| `deep_audit.list` | public | read |
| `deep_audit.plan` | public | trigger |
| `deploy_pack` | internal | owner-only |
| `hitl.get` | public | read |
| `hitl.history` | public | read |
| `hitl.respond.accept` | public | write |
| `hitl.respond.message` | public | write |
| `hitl.review.decide` | public | write |
| `incidents.list` | public | read |
| `incidents.resolve` | public | write |
| `incidents.resolve_many` | public | write |
| `install_packs` | internal | owner-only |
| `install_third_party_pack` | internal | owner-only |
| `lines.list` | public | read |
| `list_addon_grants` | internal | owner-only |
| `list_addon_pack_dependencies` | internal | owner-only |
| `list_addons` | internal | owner-only |
| `list_allowlist` | internal | owner-only |
| `list_available_packs` | public | read |
| `list_contracts` | public | read |
| `list_installed_packs` | public | read |
| `list_pack_grants` | internal | owner-only |
| `list_pipelines` | public | read |
| `list_projects` | public | read |
| `logout` | public | none (unscoped) |
| `node_history.analytics` | public | read |
| `node_history.compare` | public | read |
| `node_history.get` | public | read |
| `node_history.list` | public | read |
| `node_history.replay` | public | trigger |
| `node_history.replay_comparison.get` | public | read |
| `node_history.replay_comparisons.list` | public | read |
| `node_history.storage` | public | read |
| `node_run.draft.get` | public | read |
| `pack.query` | public | read |
| `pack.subscribe` | public | read |
| `pack.unsubscribe` | public | read |
| `pack_grant_add` | internal | owner-only |
| `pack_grant_revoke` | internal | owner-only |
| `pack_registration_status` | internal | owner-only |
| `packs.readiness` | public | read |
| `pipeline.bindings.copy` | public | write |
| `pipeline.bindings.copy_targets` | public | read |
| `pipeline.bindings.list` | public | read |
| `pipeline.read` | public | read |
| `pipeline.scan_hitl` | internal | read |
| `pipeline.scan_inputs` | internal | read |
| `pipeline.test.list` | public | read |
| `pipeline.test.read` | public | read |
| `pipeline.validate` | public | read |
| `pipeline.write` | public | write |
| `pipeline_analytics.rollup` | public | read |
| `pipeline_audit.get` | public | read |
| `register_pack` | internal | owner-only |
| `register_pipeline` | internal | owner-only |
| `remove_pack` | internal | owner-only |
| `remove_project` | internal | owner-only |
| `rename_project` | internal | owner-only |
| `repair_project_config` | internal | owner-only |
| `review_pipeline` | public | read |
| `runs.cancel` | public | trigger |
| `runs.continue` | public | trigger |
| `runs.dag` | public | read |
| `runs.enter` | public | trigger |
| `runs.fix` | public | trigger |
| `runs.get` | public | read |
| `runs.interactions` | public | read |
| `runs.list` | public | read |
| `runs.pause` | public | trigger |
| `runs.resume` | public | trigger |
| `runs.subscribe` | public | read |
| `runs.unsubscribe` | public | read |
| `runs.usage` | public | read |
| `script.read` | public | read |
| `server.info` | public | none (unscoped) |
| `server.upgrade` | internal | owner-only |
| `skill.read` | public | read |
| `skill.write` | public | write |
| `stub_run_pipeline` | public | read |
| `trigger_pipeline` | public | trigger |
| `update.check` | public | read |
| `workspace.artalized_config` | public | read |
| `workspace.browse` | public | read |
| `workspace_multi_user_write_set` | internal | owner-only |
| `workspace_multi_user_write_status` | public | read |
| `worktrees.list` | public | read |
<!-- generated:verb-classification:end -->

Server-pushed events follow the verbs that subscribe to them: events observable through a public
verb's subscription (`runs.subscribe`, chat and HITL broadcasts) are part of the public contract
and change additively within a major.

## Node replay (`node_history.replay`)

`node_history.replay` (capability `trigger`), `node_history.replay_comparison.get` and
`node_history.replay_comparisons.list` (both `read`) are public verbs, so an add-on can launch a replay
of a recorded node execution, original or patched, and read the stored comparison exactly as the
first-party client does. They arrived with `1.5.0-alpha` as additive verbs. The `node_history.compare`
reply gained the additive `replay_comparisons` field, and a run launched by a replay carries the
additive `replay_of` and `replay_comparison_id` fields. Requests, replies and refusal codes are in
[server-websocket-api.md](server-websocket-api.md#node-replay-node_historyreplay-node_historyreplay_comparisonget-node_historyreplay_comparisonslist).

## Edited approval (`hitl.review.decide`)

`hitl.review.decide` (capability `write`) gained an optional `edited_output` with `1.6.0-alpha`, an
additive field: an approval that carries the reviewer's own edited output passes it downstream at
once and records it as the reviewer's edit, so an add-on that renders a producer's proposals needs one
decision per review gate instead of a rejection, a producer re-run and a second approval. The
`review` content block of the pending item (read through `hitl.get`) gained the additive `in_band` and
`output_schema` keys that say what the edit is validated against. A refused edit returns the new
`invalid_edited_output` code (or `invalid_field` with `field: "edited_output"`) and leaves the item
unresolved. Requests, the recorded response and the node-run `review_edited_approval` detail are in
[server-websocket-api.md](server-websocket-api.md#decide-hitlreviewdecide); a connection without the
`write` capability is refused as for a plain decision.

`1.7.0-alpha` adds the optional `decision_form` key to the `review` content block of `hitl.get`,
present when the reviewed producer declares a decision form (REQ-PIPELINE-129). It carries the row
list key, the row keys for title and supporting text, the closed choice set and the editable text
fields, enough for an add-on to render the same per-row decision form the first-party client shows.
An add-on approves by sending `edited_output` as the producer's full typed output with the edited
rows; the server refuses an edit that adds, removes or reorders rows or changes anything but the
choice and text fields with `invalid_edited_output` and a `field` such as
`edited_output.rows[1].decision`, and the item stays unresolved. Details are in
[server-websocket-api.md](server-websocket-api.md#decide-hitlreviewdecide).

`1.8.0-alpha` adds the optional `server_pid` and `server_started_at` fields to the `server.info` reply
(REQ-BUG-019): the process id of the answering server and the time it started, in seconds since the
epoch. A restart that replaced the process changes `server_pid`; an in-place restart keeps it and moves
`server_started_at`. Details are in [server-websocket-api.md](server-websocket-api.md#server-info-serverinfo).

The same version also adds the optional `item_key` field (REQ-BUG-021) to each `runs.get` node run, each
`runs.usage` invocation and the poll-loop `node_run_state_changed` frame, and the optional `item_runs` list
to each `runs.dag` node: a node inside a fan-out branch has one node run per item, `item_key` names the
branch (`by_language/1`), and `item_runs` lists its executions; the node's aggregate `run_state` folds the
latest attempt of each item.
`null` and `[]` for every node outside a fan-out branch. Details are in
[server-websocket-api.md](server-websocket-api.md#run-dag-and-sub-pipeline-drill-down-runsdag).

The `runs.get` run object also gains the additive `fan_out_branches` list (REQ-BUG-035): the status of
every branch of every fan-out the run expanded (`pending`, `running`, `complete`, `failed`,
`not_started`, `cancelled`), so an add-on sees the branches of a `concurrency: sequential` fan-out that
have not started. `[]` for a run without a fan-out. Details are in
[server-websocket-api.md](server-websocket-api.md#run-fan-out-branches).

`1.11.0-alpha` adds the public `script.read` verb (REQ-UI-118), with the same add-on parity as `skill.read`: capability `read`,
scope `workspace_path` (the `workspace` field), stability `public`. It returns the content of the script a `script` node runs, or of the prompt file an `agent`
node sends, for a pack-qualified reference such as
`acme:scripts/acme-breakdown/collect_facts.sh` or a workspace-relative one, resolved by the call the engine
resolves the node's script with. A reference containing a `..`, empty or `.` path segment, a backslash or a control character is refused
as `invalid_reference`, a script that does not exist is `not_found` naming the reference, and a file that resolves (symlinks
followed) outside both the workspace and the layers of the pack the address names is `outside_workspace`. The verb has no
write counterpart: it is read-only by design. Details are in
[server-websocket-api.md](server-websocket-api.md#read-script-scriptread).

`1.11.0-alpha` also gains two optional request fields on `skill.read` and `skill.write` (REQ-BUG-031): `run_id` and `node_run_id`, sent
together, name the node run whose skill is wanted, and the server resolves the contract through the pipeline that node run's node
belongs to (at any call depth), the binding profile the run recorded (else the called pipeline's declared one, else `default`) and the
generated-pack keys the run recorded. Both fields are additive and optional, so the version does not move: a request with
`pipeline_id`, or with neither field, behaves as before. `run_id` without `node_run_id` (or the reverse), and a node run together with
`pipeline_id`, are refused as `invalid_reference`; a node run that is not a node run of `run_id`, or whose run belongs to another
workspace than `workspace`, is `not_found`, so the verbs' `workspace_path` scope is unchanged. The reply's `path` is workspace-relative
inside the workspace and absolute under an external config root, and a skill of a generated pack opens `read_only`. Details are in
[server-websocket-api.md](server-websocket-api.md#read-and-write-a-skill-skillread-skillwrite).

Each `list_pipelines` entry carries `registration` (`registration.state` and `registration.message`), whether the registration can run, apart from
`status`, which stays the lifecycle of the latest run (REQ-SERVER-043). It is additive and optional, and takes the version to
`1.13.0-alpha`. `trigger_pipeline` can answer `pipeline_unresolved` when the registration's file does not resolve when
triggered. Details are in [server-websocket-api.md](server-websocket-api.md#list-pipelines).

The `list_installed_packs` reply and the `provenance` of `list_pipelines` entries also carry the value `generated`, for a
pack a declared extension produces from the workspace's own inputs (REQ-PLATFORM-077), and a `generated` pack entry carries
the optional `generated_by`, `generation_key` and `generation_error` fields. `pipeline.write` refuses a pipeline of such a
pack with `code: pack_is_generated`. All of it is additive and ships at the current version. Details are in
[server-websocket-api.md](server-websocket-api.md#list-installed-packs).

Each edge of a `runs.dag` reply (and of every embedded callee DAG) carries the additional `kind` field
(`data`, `conditional` or `retry`), `when` on a `conditional` edge and `max_attempts` on a `retry` edge
(REQ-BUG-038). The snapshot now also draws the edges of a conditional `input:` entry, of
`additional_context`, of an inline `prompt` and of a pipeline node's `inputs:`, and one `retry` back-edge
per `retry:` loop; `source` and `target` are unchanged. All of it is additive and ships at the current
version. Details are in [server-websocket-api.md](server-websocket-api.md#dag-edges-edges).

`1.9.0-alpha` adds the optional `prefab_types` map to the `pipeline.read_ok` reply (REQ-BUG-022): YAML
node id to the resolved `type` of each `prefab:` instance whose reference resolved. A node built from a
prefab in a `runs.dag` reply or a registration snapshot now carries that resolved type, or `prefab` when
the reference cannot be resolved. Details are in
[server-websocket-api.md](server-websocket-api.md#read-pipeline).

The same version also adds the optional `catalog` boolean to the `list_pipelines` request (REQ-CLI-032).
With `catalog: true` each entry also carries `description` (the pipeline's one-line purpose or `null`),
`keywords` (list), `inputs` (list of `{name, required}` for the inputs a caller supplies) and
`can_stop_at_gate` (boolean). They cost a full read of every pipeline file, so the plain listing leaves
them out. Details are in [server-websocket-api.md](server-websocket-api.md#list-pipelines).

`1.10.0-alpha` adds the supervision fields a client needs to tell a stalled run from a slow one
(REQ-CLI-035), all additive and always present: `last_output_at` on each `runs.get` node run (the time
of the node run's newest output chunk, or `null`), `watchdog` on the `runs.get` run (the recorded Agent
Watchdog state `{enabled, active, inactive_reason}`, or `null`), `created_at` and `reprompt` on every
`hitl.get_chunk` and on each `hitl.history` turn, and `budget_consumed` on each incident of
`incidents.list` (integer or `null`). Details are in
[server-websocket-api.md](server-websocket-api.md#run-supervision-fields).

Also at the current version, additive: each incident of `incidents.list` carries `scope` (string or `null`), the
sub-pipeline scope of its stored run id, and `incidents.list` accepts an optional boolean `include_sub_runs` that
widens a `run_id` filter to the incidents of the run's nested sub-pipeline runs. A request without the field behaves as
before. Details are in [server-websocket-api.md](server-websocket-api.md#list-incidents-incidentslist).

Also at the current version (REQ-BUG-037), additive: every `run_state_changed` frame carries `started_at` and
`ended_at`, the run's recorded `start_timestamp` and `end_timestamp` (ISO-8601 UTC, `ended_at` `null` until the run has
ended), on every subscription scope and on the replay of a `run`-scope subscribe. An add-on reads a run's times from the
frame instead of stamping the moment the frame arrived; a frame from a server that predates the change carries neither
field, and a client treats a missing field as unknown. Details are in
[server-websocket-api.md](server-websocket-api.md#real-time-subscriptions).

Also at the current version, additive: `runs.list` accepts a request that names only `project_id` and lists the
project's runs across every pipeline it owns, newest first, in one reply, and an optional `statuses` list that keeps
the runs in any of the named statuses. In the project-wide form each run also carries `pipeline_name`. A request that
names `pipeline_id` behaves as before. The capability stays `read`; the project-wide form is authorized on the
project alone. Details are in [server-websocket-api.md](server-websocket-api.md#list-runs-runslist).

Also at the current version (REQ-BUG-039), additive: the `runs_list` reply echoes the `request_id` of the `runs.list`
request it answers, when that request carried one, so an add-on with several listings in flight matches each reply to
its request. A request without the field gets the reply as before. Details are in
[server-websocket-api.md](server-websocket-api.md#correlating-a-reply-with-its-request).

Also at the current version (REQ-CLI-042), additive: `runs.get` accepts an optional `view` member. With
`view: "summary"` the run and its node runs carry only their identity, state, usage and the reasons they ended, so the
answer does not grow with the output of the run; any other value is refused with an error that names the field `view`. A
request without the member gets the full record as before, and so does a request to a server that predates it. Details
are in [server-websocket-api.md](server-websocket-api.md#run-summary-view-summary).

Also at the current version (REQ-BUG-045), additive: `logout` accepts an optional `session_token` and then ends that
session too, also on a connection that has not signed in. A `logout` ends the session on every connection open on it,
and `resume` refuses a session older than 30 days; an add-on then signs in again with its credential. Details are in
[server-websocket-api.md](server-websocket-api.md#connection-and-authentication).

Also at the current version (REQ-BUG-047), additive: `addon_unregister` ends every session of the identity, also when
the add-on is not connected, and neither `addon_release` nor `addon_register` brings one back. Both can answer the new
error code `addon_sessions_not_removed`, with the `identity`, when the database is locked and old sessions of a
withdrawn identity cannot be removed; nothing has changed then, so the request can be tried again. Details are in
[server-websocket-api.md](server-websocket-api.md#revocation).

## Sub-pipeline drill-down (`runs.dag`)

`runs.dag` is a public read verb with an optional `variable_scope` request field (REQ-UI-113). Each
`type: "pipeline"` node in the reply exposes `sub_run_scopes` (list), `variable_scope` (string or
`null`) and `sub_run_urgency` (`waiting_for_input`, `waiting_for_batch`, `failed`, `running` or `null`). Passing one of
those scopes back as `variable_scope` returns the callee pipeline's DAG with that scope's states; an
unknown scope answers `code: scope_not_found`. `hitl.history` accepts the same `variable_scope` to
resolve the thread of a node inside a sub-pipeline. Full field semantics:
[server-websocket-api.md](server-websocket-api.md#run-dag-and-sub-pipeline-drill-down-runsdag).

Every node in a `runs.dag` reply also exposes `repair_runs` (REQ-UI-116): one
`{kind: "agent_watchdog_repair", scope, attempt, item_key, urgency}` entry per Agent Watchdog repair
attempt of that node, `[]` when none. A repair run is not a sub-run, so its scope is never in
`sub_run_scopes`; pass the entry's `scope` as `variable_scope` to read the repair pipeline's DAG.
Each node run of `runs.get` exposes `recovery_outputs`, `[{attempt, output}]`, the final output of each
skill recovery invocation, separate from the node's own `output`. Details:
[server-websocket-api.md](server-websocket-api.md#agent-watchdog-repair-runs-repair_runs).

Also at the current version (REQ-UI-119), optional and additive: a `runs.dag` node of the run's own
pipeline carries `overlay` when the project overlay the run applied changed its `mcp_servers`,
`instruction_files`, `context_sources` or `tools`, and the `pipeline.read_ok` reply carries a
`node_overlays` map (node id to the same object) for the overlay on disk now. Each object names the
overlay `file` and lists, per changed field, the `entry` that set it, its `scope` (`pipeline` or `node`),
the `base` value the pack declared (`null` for none) and the `effective` value. A client treats a missing
key as "no overlay" and never fails a read on it. Details:
[server-websocket-api.md](server-websocket-api.md#overlay-marker-overlay-and-node_overlays).

Also at the current version (REQ-BUG-044), additive: each `runs.get` node run and each `item_runs` entry of
a `runs.dag` node carries `attempt`, the 1-based execution number under a `retry:` block. A retry inside a
fan-out branch adds one entry per attempt with the same `item_key`. Details:
[server-websocket-api.md](server-websocket-api.md#run-dag-and-sub-pipeline-drill-down-runsdag).

`1.14.0-alpha` adds two fields to the `runs.dag` reply (REQ-UI-131), additive and always present: `group` on
each node (the name of its group, or `null`) and `groups`, `{<name>: {"parent": <name or null>}}` for every group
of the DAG in the reply. A run stored before the fields existed carries `null` and `{}`. The server sends no
group status; the rules to draw the same view as the run monitor are in
[server-websocket-api.md](server-websocket-api.md#node-groups-group-and-groups).

`1.15.0-alpha` adds the public `update.check` verb (REQ-PLATFORM-081): capability `read`, stability `public`, and no
workspace handle, so an add-on needs a `read` grant on every workspace (`*`). It answers whether a newer server version
exists, which public API major that version serves, and how to upgrade the server by hand. An add-on can never upgrade the
server, so its reply always has `can_upgrade: false` with the reason `not_owner`. The request and the reply keep their
shape across major versions: fields are only added. Details are in
[server-websocket-api.md](server-websocket-api.md#update-check-updatecheck).

`1.16.0-alpha` adds the optional `pictures` key to the `decision_form` of the `review` content block (REQ-PIPELINE-129).
It names the row key holding the pictures of a row, a list of `{url, caption, description?}` in the order to show them.
A client shows them under the row and never edits them: an edit that changes one is refused with `invalid_edited_output`.
`url` is an `http(s)` address, or empty for a picture that has none; a client says that such a picture, or one that does
not load, cannot be shown. A client that does not know the key ignores it and sends the pictures back unchanged in
`edited_output`. Details are in [nodes/review.md](nodes/review.md#decision-form).

`1.17.0-alpha` adds the boolean `can_modify` to every project in the `list_projects` and `rename_project` replies: whether
this caller may rename or remove the project. It is always `false` for an add-on.

`1.18.0-alpha` adds the verb `incidents.resolve_many`, which resolves the named incidents of one project in one step, and
the event `incidents_closed`, pushed when incidents stop being open. From this version an incident also closes by itself
when its step succeeds in a later run. See [Incident messages](server-websocket-api.md#incident-messages).

`1.19.0-alpha` adds the fields `permissions` and `usable` to each pack in `installed_packs_list`, the field
`pack_permissions` to the install replies, and the error code `pack_permissions_missing` for a start that
needs a pack the owner has not given all its permissions.

`1.20.0-alpha` adds `can_answer` to the `runs_subscribed` reply of a run, and `answered_by` to the turns of
`hitl.history` (REQ-SERVER-013). A client can say in advance that the caller cannot answer a question, and show who did.

`1.21.0-alpha` adds `is_requested` to the refusal of an account that may not sign in, and the close codes
`4001` and `4002` for a connection that the owner ended (REQ-SERVER-045). A client can say why it has no access.

## Incident escalation contract

`incidents.list` and `incidents.resolve` above, together with the `incident_created` broadcast,
form the **incident escalation contract**: the public path by which a workflow pack or an add-on
takes each run failure the platform records and files it into whatever issue tracker its team
uses. The contract is specified in full in the server WebSocket API reference —
[Incident escalation contract](server-websocket-api.md#incident-escalation-contract) — including
the incident detail a consumer receives, the consume procedure, and the reconnect catch-up path.

Two properties of it are contract surface and are what the compatibility policy above covers:

- **The identity is stable and content-derived.** Each incident carries an `incident_key`, a
  digest of the failure's own content, so a consumer can make its escalation idempotent across
  repeated occurrences, both delivery paths, and a server restart. The record's numeric `id` is
  the `incidents.resolve` target only — it is a store row number and is not portable.
- **The platform stays vendor-neutral.** The incident record, the broadcast, and these verbs name
  no tracker, no destination, and no ticket shape. Which tracker an incident reaches, and how it
  is shaped when it lands, are entirely the consumer's own — the platform never learns either.
- **Both paths are grant-scoped, as every add-on surface is.** The `incident_created` frame
  carries the incident's `run_id` at the top level, so a `read` grant on the workspace owning the
  failing run admits it. `incidents.list` resolves its scope from `project_id` / `pipeline_id` / `run_id` and
  fails closed to the global scope when given none, so a workspace-scoped add-on scopes its
  catch-up per project or pipeline rather than calling the verb unscoped. Scope it with a **server registry
  pipeline id** (from `list_pipelines`), or with a `run_id` whose run the server triggered — the
  `pipeline_id` on an incident wire object is always the producing engine config's id, never the
  registry id, so it never dereferences to a workspace on its own, and a `run_id` only does so
  when its own run row carries a registry id. Egress
  filtering is silent — a withheld broadcast produces no error frame — so an add-on that expects
  incidents and sees none should check its grants first.

## Driving the editor fix helper

An add-on can offer the same AI-proposed fixes for editor errors as the first-party client, because
the helper is an ordinary pack pipeline (`artalized:pipelines/editor-fix-helper.yaml`) driven
through public verbs only. The full contract (inputs, the `proposal` object, the edit-op grammar,
the `edited_content` feedback shape, the sha256 guard and the sandbox posture) is in
[doc/editor-fix-helper.md](editor-fix-helper.md). The grants an add-on needs:

| Step | Verb | Capability |
| --- | --- | --- |
| Find the helper | `list_pipelines` | read |
| Hand over one error | `trigger_pipeline` | trigger |
| Watch the run and fetch the proposal | `runs.subscribe`, `runs.get`, `hitl.get` | read |
| Approve, or submit an edit (`edited_output` approves with the edit in one decision) | `hitl.review.decide` | write |
| Reject or abandon | `runs.cancel` | trigger |
| Re-run the check that raised the error | `pipeline.validate`, `review_pipeline` | read |
