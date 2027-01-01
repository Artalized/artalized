# Server WebSocket API

The Artalized server exposes a single WebSocket endpoint. All communication is message-based
(JSON). The default address is `ws://127.0.0.1:8765`.

This document is the full internal reference for every verb the server dispatches. Which verbs are
**public-and-stable** contract for third-party add-ons — together with the public API version line,
its compatibility policy, and the add-on manifest — is defined in the
[public add-on API](public-addon-api.md).

This document also describes internal, non-public verbs, which carry no compatibility guarantee.

Before authenticating, any client can read the server's advertised public API version and
authentication mode over plain HTTP on the same port: `GET /api` returns the discovery document
described in [the public contract](public-addon-api.md#discovery-before-authentication). The
`/health` path likewise answers liveness checks. It needs no credential and answers
cross-origin (`Access-Control-Allow-Origin: *`), including the `OPTIONS /health` preflight a
browser sends when a request carries an `Authorization` header.

A program connects without an `Origin` header. A browser always sends one, with the website whose
page opens the connection. The server refuses such a connection with HTTP 403, unless the operator
listed the website in `allowed_origins` of `.artalized/server.json`:

```json
{ "allowed_origins": ["https://ui.example.com"] }
```

Without that check any website that you visit could give orders to the server on your computer. A
listed website is not the owner because it runs on your computer: it signs in like a client on
another computer. The same goes for a step of a pipeline that has network access, and for a program
of another user of the computer.

## Correlating a reply with its request

A client may put an opaque `request_id` on any request. When the server answers that request with
an `error` frame, it echoes the id back on that frame:

```json
{ "type": "runs.dag", "request_id": "req-7" }
```

```json
{ "type": "error", "message": "Missing required field: run_id", "request_id": "req-7" }
```

This matters because one connection multiplexes many in-flight one-shot requests. Without the id
an error frame is anonymous, so the only safe reading is "one of my requests failed" and the client
has to fail all of them -- turning an error genuinely caused by one request into a spurious failure
of every other request that happened to be open at the same time.

The field is optional in both directions. A request that carries no `request_id` gets an error
frame shaped exactly as before, and an id is never inherited by a later request on the same
connection.

One success reply echoes the id too: `runs_list` carries the `request_id` of the `runs.list` it
answers, because a client has several listings in flight at once (one per pipeline, or two pages of
one) and the response type does not tell them apart:

```json
{ "type": "runs.list", "request_id": "runs-3", "project_id": "<project id>", "page": 1 }
```

```json
{ "type": "runs_list", "request_id": "runs-3", "runs": [], "page": 1, "page_size": 20, "has_more": false }
```

A `runs.list` without a `request_id` gets a `runs_list` without the member. The other success replies
are unaffected; they are matched by their response type.

## Connection and Authentication

Every connection must authenticate before sending application messages:

```json
// Resume an existing session (primary path after first login)
{ "type": "resume", "session_token": "<server-issued-token>" }

// Initial login via Google OAuth
{ "type": "auth", "id_token": "<google-id-token>" }

// Non-interactive add-on login with the registration-issued credential
{ "type": "auth", "addon_token": "<registration-issued-credential>" }
```

A Google `id_token` is accepted only when its audience is the Google client ID of the Artalized client
or one that the operator listed in `additional_google_client_ids` of `server.json`. The `email` of an
account counts only when Google has verified it.

Success response:

```json
{ "type": "auth_ok", "session_token": "<token>", "user_id": "<subject>", "principal": "user" }
```

On failure the server responds with `{ "type": "auth_error", ... }` and the client must
re-authenticate. An account that is not the owner, not admitted with `account_add` or
`allowed_accounts` of `server.json`, and not a registered add-on gets the code `account_not_authorised`, with
the address of the account in `email` and `is_requested`: whether the owner sees that it tried to sign in. A saved session of such an account gets the same answer to `resume`.

A listed account that is not the owner can use the projects it can see. A request for anything else,
such as a folder that is not a registered project, is refused with the code `not_authorized`, and
events of other projects are not sent to it.

The owner manages the accounts at runtime. Every reply about an account carries its address in lower
case; the errors are `not_authorized`, `missing_field`, `invalid_email`, `account_is_addon` and, for
`account_remove` only, `account_is_owner`:

```json
// Who may sign in, is signed in or was removed. The requesting connection is not counted.
{ "type": "accounts_list" }
{ "type": "accounts", "remote_access": true, "accounts": [
  { "email": "colleague@example.com", "subject": "<google-subject>", "access": "allowed",
    "in_server_config": false, "sign_ins": 2, "last_signed_in_at": "<ISO-8601>",
    "connections": 1, "remote_connections": 1, "connected_since": "<ISO-8601>" } ],
  // Accounts that may not sign in and tried to, the newest first
  "requests": [
  { "email": "newcomer@example.com", "first_requested_at": "<ISO-8601>",
    "last_requested_at": "<ISO-8601>", "attempts": 3 } ] }

// Admit an account, from now on and across restarts
{ "type": "account_add", "email": "colleague@example.com" }
{ "type": "account_added", "email": "colleague@example.com" }

// Refuse an account, end its sessions and close its connections
{ "type": "account_remove", "email": "colleague@example.com" }
{ "type": "account_removed", "email": "colleague@example.com", "ended_sign_ins": 2, "closed_connections": 1 }

// End its sessions and connections; it may sign in again
{ "type": "account_sign_out", "email": "colleague@example.com" }
{ "type": "account_signed_out", "email": "colleague@example.com", "ended_sign_ins": 2, "closed_connections": 1 }

// Take a request off the list; the account stays refused, and another attempt does not bring it back.
// `account_request_not_found` when it does not wait
{ "type": "account_request_ignore", "email": "newcomer@example.com" }
{ "type": "account_request_ignored", "email": "newcomer@example.com" }

// Get the waiting requests now, and an event with all of them whenever they change
{ "type": "accounts.subscribe" }
{ "type": "accounts.subscribed", "requests": [] }
{ "type": "account_requests_changed", "requests": [ { "email": "newcomer@example.com", "...": "..." } ] }
```

A request comes from a sign-in that Google confirmed and the server refused. The refusal then says
`"is_requested": true`. Repeated attempts count in the same request. The server keeps at most 50 waiting
requests, each until 30 days after the last attempt, and none of an account that the owner removed.
`account_add` and `account_remove` end the request of their account.

The server closes the connections of a removed account with the close code `4001`, and those of an account
that was signed out with `4002`.

`access` is `owner`, `allowed`, `removed` or `this computer`. `email` is `null` for programs that got
in on the server's computer without an account.

A program of the owner on the server's computer can sign in with
`{ "type": "auth", "local_credential": "<value>" }`, also in remote-access mode. The server keeps the
value in `~/.artalized/local-access/<port>`; see [remote access](remote-access.md#security-properties).

A session has a lifetime of 30 days, counted from sign-in; using the session does not extend it. The
server checks the lifetime at every `resume`, and answers the token of an expired session with the
same `auth_error` as an unknown token. A connection that is already open when its session expires is
not cut off. The session of an add-on has the same lifetime, and its credential signs it in again.

Signing in as another person on an open connection, with `auth` or `resume`, ends the subscriptions
of the person before. Signing in again as the same person keeps them. An event that was on its way
to the person before is not delivered to the next one.

`logout` ends a session on the server:

```json
// End the session of this connection
{ "type": "logout" }

// Also end the session of this token; works on a connection that has not signed in
{ "type": "logout", "session_token": "<token>" }
```

Success response:

```json
{ "type": "logged_out" }
```

The optional `session_token` lets a client that lost its connection still sign out. The answer is
`logged_out` whether or not the token belonged to a session. On a signed-in connection, a `logout`
with a `session_token` ends both the named session and the connection's own. Without a
`session_token`, a connection that has not signed in gets `auth_error`.

An ended session can no longer `resume`. Every other connection that is open on it stays open but is
signed out: it receives no more events, also not the rest of a run replay that is being sent to it,
and its next request is answered with `auth_error`. A request
the server had already accepted is still completed, and is recorded under the person or add-on that
sent it. Other sessions of the same person keep working. The shared anonymous session of a no-auth server is the
exception: a `logout` signs out only the connection that sends it and leaves other clients connected.

`principal` is `"user"` for a first-party client and `"addon"` when the verified identity is a
registered add-on. The session token is a pure identity carrier: it encodes no capability, verb, or
workspace, and the server never derives authorization from its contents. All authorization lives in
the grant store and is read live on every request.

`addon_token` is the credential `addon_register` issued: it authenticates a registered add-on with
no interactive login and no human account standing in for it. It is resolved live against the
credential store, so an unknown or revoked credential — including one invalidated by withdrawal or
replaced by re-registration — is refused with `auth_error` / `invalid_addon_credential`. An
envelope carrying both `id_token` and `addon_token` is refused. The session it establishes carries
`user_id` `addon:<identity>` and is classified `principal: "addon"` like any other add-on session.

An add-on may announce itself by including `"client_kind": "addon"` in the `auth` or `resume`
message. The declaration only ever restricts: a caller that announces itself while not on the add-on
allowlist is rejected with `auth_error` / `addon_not_allowlisted`, and omitting it buys no
first-party privilege, because the classification is read from the server-side registry. An identity
that has been *withdrawn* from the add-on allowlist is rejected with `auth_error` /
`addon_withdrawn` whether or not it declares itself. A `resume` with a token from before the
withdrawal is answered as an unknown token — see [Revocation](#revocation).

## Server info (`server.info`)

An authenticated client sends `{"type": "server.info"}` and receives one `server.info` reply
describing the read-only startup properties of the server: `public_api_version`, `auth_mode`,
`registration_policy`, `no_auth`, `dev_identities`, `remote_access`,
`pack_capability_api_version`, `server_pid` and `server_started_at`. It needs no grant.

The reply also reports the server-managed Cloudflare Tunnel
([remote access](remote-access.md#server-managed-cloudflare-tunnel)). Both fields are additive
and are read per request, so a crash or restart of the tunnel shows up live:

| Field | Type | Meaning |
| --- | --- | --- |
| `tunnel_status` | string | One of `disabled` (no `--tunnel` configured), `starting`, `up`, `down` (the `cloudflared` child exited unexpectedly and is being restarted), `stopped` (shut down with the server). |
| `tunnel_url` | string or null | The public `wss://<hostname>` address while a tunnel is configured and its address is known; `null` when the tunnel is disabled, or for a quick tunnel that is not currently up. |

```json
{"type": "server.info", "tunnel_status": "up", "tunnel_url": "wss://example.trycloudflare.com"}
```

(Other fields omitted.) A client that wants to show or share the server's public address, such as
a pairing flow, reads `tunnel_url` here rather than scraping the startup banner.

The reply also identifies the answering process (additive, `1.8.0-alpha`):

| Field | Type | Meaning |
| --- | --- | --- |
| `server_pid` | integer | The operating-system process id of the server that answered. A restart through a service manager changes it; an in-place restart keeps it. |
| `server_started_at` | number | When that server process started, in seconds since the epoch. An in-place restart moves it later, so a client can confirm a restart took effect even when the pid is unchanged. |

`artalized server restart` reads both before and after a restart: it reports success only once a
server answers with a different `server_pid` (registered service) or a later `server_started_at`
(unsupervised server). The internal `admin_restart` request accepts an optional `check_only: true`,
which evaluates the running-pipelines confirmation gate and answers `admin_restart_allowed` without
restarting the server, for a caller that restarts the process through its service manager. During a
server upgrade the request is refused with `upgrade_in_progress`.

## Update check (`update.check`)

Reports whether a newer server version exists and whether the caller can install it. The server asks
the package index it was installed from and the signed platform manifest on artalized.com, and only
when a client sends this request. `artalized server status` prints the same answer without a client.

The verb is a public read, added in public API version `1.15.0-alpha`. It names no workspace, so an
add-on needs a `read` grant on every workspace (`*`). The request and the reply keep their shape
across major versions of the public API: fields are only added.

```json
// Request
{ "type": "update.check" }

// Response
{
  "type": "update.check_ok",
  "check": "ok",
  "unavailable_reason": null,
  "running_version": "0.1.0",
  "running_public_api_major": 1,
  "newest_version": "0.2.0",
  "newest_public_api_major": 2,
  "newest_public_api_major_reason": null,
  "install_method": "uv-tool",
  "can_upgrade": true,
  "cannot_upgrade_reason": null,
  "cannot_upgrade_message": null,
  "manual_steps": ["uv tool install --upgrade artalized", "artalized server restart"],
  "upgrade_in_progress": null,
  "last_upgrade": null
}
```

Every field is always present.

| Field | Type | Meaning |
| --- | --- | --- |
| `check` | string | `ok`; `unavailable` when the package index gave no usable answer; `disabled` when the operator switched the check off with [`update_check`](configuration.md#update-check-update_check). When it is `disabled`, no request was made. |
| `unavailable_reason` | string or null | Why the check is `unavailable`. |
| `running_version`, `running_public_api_major` | string, integer | The version of the process that answers, and the public API major it serves. |
| `newest_version` | string or null | The newest version this server can install. It equals `running_version` when there is no newer one, and is `null` unless `check` is `ok`. |
| `newest_public_api_major` | integer or null | The public API major of `newest_version`, or `null` when it is unknown. |
| `newest_public_api_major_reason` | string or null | Why that major is unknown: the manifest cannot be reached or verified, or does not list the version. |
| `install_method` | string | `uv-tool`, `pipx`, `checkout`, `local-path` or `unknown`. |
| `can_upgrade` | boolean | Whether this caller can have the server upgrade itself. |
| `cannot_upgrade_reason`, `cannot_upgrade_message` | string or null | Why not, as a code from the table below and as a sentence to show. |
| `manual_steps` | list of strings | How to upgrade the server by hand, in order. A step is a command to run as it stands, or a sentence that ends with a period. |
| `upgrade_in_progress` | object or null | The upgrade that runs now: `attempt_id`, `target_version` and `phase`. |
| `last_upgrade` | object or null | How the last upgrade ended: `attempt_id`, `previous_version`, `target_version`, `outcome` (`succeeded`, `rolled_back`, `rollback_failed` or `not_started`), `error`, `rollback_error`, `manual_steps` and `finished_at`. |

| `cannot_upgrade_reason` | Meaning |
| --- | --- |
| `not_owner` | The caller is not the owner. This is also the answer for every add-on and for the anonymous session of a no-auth server, whatever else applies. |
| `upgrade_in_progress` | An upgrade is already running. |
| `update_check_off` | The operator switched the check off. |
| `checkout_install`, `local_path_install`, `unknown_install` | The server was not installed from a package index with uv or pipx. |
| `not_registered` | The server does not run as the registered service. |
| `check_unavailable` | The package index gave no usable answer. |
| `installer_missing` | uv or pipx is not on the PATH of the server. |
| `no_newer_version` | The running version is the newest. |
| `unknown_api_major` | The public API major of the newest version is not known. |

A client treats a code it does not know as "cannot upgrade" and shows the message. No field contains
the credentials of a package index URL.

The answer normally takes a second or two, and up to about nine seconds when the package index does not
respond. The server answers other connections meanwhile, but handles the later requests of the same
connection after this one. Requests that arrive while a check runs share its result.

## Server upgrade (`server.upgrade`)

Upgrades the server to the newest version that `update.check` reports. The verb is internal and
owner-only: no grant unlocks it for an add-on, and the anonymous session of a no-auth server is
refused, also over loopback. The messages keep their shape across major versions of the public API:
fields are only added.

```json
// Request
{
  "type": "server.upgrade",
  "target_version": "0.2.0",
  "client_public_api_major": 2,
  "confirm": false
}

// Response while runs are active and `confirm` is not true
{
  "type": "server.upgrade_warning",
  "running_pipelines": [
    { "run_id": "...", "pipeline_id": "...", "name": "dev", "workspace_path": "/home/user/project" }
  ]
}

// Response once the upgrade has started
{ "type": "server.upgrade_started", "attempt_id": "...", "target_version": "0.2.0" }
```

`target_version` is the `newest_version` the client showed, and `client_public_api_major` the public
API major the running client pins. The server makes a check of its own and compares both with it, so
it never installs a version that only the client names. After a warning, send the request again with
`confirm: true`; the upgrade then interrupts the active runs. `running_pipelines` has one entry per
active run, so a pipeline with two active runs is listed twice.

`server.upgrade_started` means that a separate process has taken the upgrade over. That process
installs the version, restarts the service and goes back to the previous version when the new one
does not answer. The connection drops at the restart. Read the result from `last_upgrade` in
`update.check` after the reconnect, and compare its `attempt_id`.

A refusal is an `error` with one of these codes and a `message` to show. After each of them, this
request has installed nothing:

| `code` | Meaning |
| --- | --- |
| `not_authorized` | The caller is not the owner. |
| `upgrade_unavailable` | This server cannot upgrade itself. The message is the `cannot_upgrade_message` of `update.check`. |
| `target_not_newest` | `target_version` is not the newest version; check again. |
| `api_major_mismatch` | The client pins another public API major than the target serves. |
| `api_major_unknown` | The public API major of the target is not known. |
| `upgrade_in_progress` | An upgrade is already running. |
| `upgrade_not_started` | The upgrade process did not take over. The message says why, and the request can be sent again. |

The answer takes as long as an update check, plus up to 30 seconds for the upgrade process to take
over. Later requests of the same connection wait for it.

### Runs during an upgrade

No run starts while an upgrade is in progress. `trigger_pipeline`, `runs.enter`, `runs.continue`,
`runs.fix`, `deep_audit.approve`, `audit_patches.approve`, `node_history.replay`, `stub_run_pipeline`
and a `runs.resume` that has to start the engine again are refused, and no run row is created. A
refused deep-audit or audit-patch plan stays `proposed`, so it can be approved after the upgrade. A `dry_run` is still answered.
`admin_restart` is refused too, because the upgrade restarts the service itself.

```json
{
  "type": "error",
  "code": "upgrade_in_progress",
  "message": "an upgrade of this server to version 0.2.0 is in progress; try again once it has ended"
}
```

A schedule that fires during the upgrade starts no run and stays registered. An `auto_start` run, a
repair integration, the next replay or judging run of an approved audit-patch plan and a run that waits
for a batch job start once the upgrade has ended. Runs that were active before the upgrade go on until the restart. When the upgrade process
dies, runs are accepted again as soon as the time limit of its current step has passed.

## Governed Add-on Access

An *add-on* is a third-party client that authenticates as its own identity and is confined by
capability grants rather than by an OS sandbox. Access is governed in two layers:

1. **The add-on allowlist** — the registry of identities admitted to connect at all, and equally the
   server's record of which identities are add-ons rather than user accounts. Administered at
   runtime through the verbs below; no code change or restart is involved.
2. **Capability grants** — deny-by-default records scoping which verb classes an identity may use
   and on which workspaces. A registered identity with no grant can connect and do nothing else.

Enforcement runs on the same dispatch path the first-party client uses, between resolving the
handler and invoking it. An add-on therefore reaches exactly the handlers a first-party client
reaches, never a separate surface, and can perform no action the first-party client could not.

### Capabilities and scopes

| Capability | Covers |
| --- | --- |
| `read` | Observing pipelines, runs, workspaces, packs and threads, and reading pack-provided capabilities |
| `trigger` | Starting a pipeline, and cancelling, pausing or resuming a run |
| `write` | Authoring pipeline YAML, chat messages and HITL responses |

A grant's `scope` is a project id, or `*` for every workspace. A `*` grant satisfies any workspace;
a workspace grant never satisfies a request that names no workspace (such as `list_projects`), which
resolves to the global scope.

The scope a request is checked against is derived from the handle the verb actually acts on —
`trigger_pipeline` from its `pipeline_id`, `chat.post_message` from its `run_id`, `pipeline.write`
from its `workspace`, `runs.subscribe` from its `scope`/`scope_id` pair, the `pack.*` capability
verbs from their `project_id`. A field the verb does not
use is ignored, so attaching a `project_id` you hold a grant on to a request against a pipeline in
another workspace is a denial, not an admission. When a verb names more than one workspace handle
(`runs.get` accepts both `project_id` and `run_id`), the grant must cover **all** of them.

Grants scope pack capabilities by workspace, not by capability name: an identity granted `read`
on a workspace reaches every capability every pack installed there declares. The `pack` and
`capability` fields select what runs inside a workspace, never which workspace is reached.

A grant's scope is a filesystem boundary as well as an authorization scope. A verb that takes a
caller-supplied path inside a workspace (`pipeline.read`, `pipeline.write`, `review_pipeline`,
`workspace.browse`; `script.read` also admits the layers of the pack its address names) resolves that path and refuses it when it lands outside the workspace root,
whether through `..`, an absolute path or a symlink:

```json
{
  "type": "error",
  "code": "path_outside_workspace",
  "message": "pipeline_config resolves outside workspace",
  "field": "pipeline_config"
}
```

Authorization governs what an add-on may observe as well as what it may request. Server-pushed
events — `hitl.pending`, run and node-run state changes, output chunks, `pack.update` — are
delivered to an add-on
only while it holds `read` on the event's workspace. A connection that has ended its session
(`logout`) receives nothing at all, and `logout` also unregisters every subscription that session
established, on every connection open on it. Grant state is re-read whenever it changes, so revoking one stops an established
`runs.subscribe` or `pack.subscribe` stream on the next event rather than at disconnect; the grant lookup is memoized
against a store-side generation counter that every grant mutation bumps, so the streaming push path
performs no per-event query while grants are unchanged.

Platform-governance verbs — `admin_restart`, `server.upgrade`, `auth_mode.set`, `register_pipeline`, `add_project`,
`install_packs`, `config_show`, `audit_list`, `accounts_list`, the `account_*` verbs, the `allowlist_*` verbs and the `addon_*` verbs
themselves (including `addon_release`) — are not grantable at all. No grant can unlock them for
an add-on.

`logout` and `server.info` expose no workspace state and need no grant.

### Denial envelope

A denied add-on request returns:

```json
{
  "type": "error",
  "code": "not_authorized",
  "reason": "capability_not_granted",
  "message": "<human-readable>",
  "verb": "runs.get",
  "capability": "read",
  "scope": "proj-a"
}
```

`reason` is one of `capability_not_granted` (the grant is missing), `owner_only_verb` (the verb is
never grantable), or `unclassified_verb`.

### Revocation

Grants come from the store on every request, so revoking or narrowing one is enforced on the
add-on's very next request over the same open connection. No reconnect and no token expiry are
involved. Revoking also tears down the subscriptions the identity may no longer read.

The allowlist takes effect live in the same way, and only ever narrows: `addon_register` confines an
identity's already-open sessions on their next request, while `addon_unregister` **ends every
session** of the identity. This includes the sessions of an add-on that is not connected at that
moment, and both ways of signing in: with the add-on credential and with an account whose email is
the identity. Open connections lose their subscriptions and are closed, also one that signed in
before the identity was registered as an add-on.

Withdrawal never leaves an add-on holding more access than it had while registered, and this holds
across reconnects, not only for the live session. An add-on identity is necessarily also on the
account allowlist, so if withdrawal merely deleted the registry row the identity would come back one
reconnect later as an unconfined first-party principal. It does not: the identity stays in the
server's add-on namespace, marked withdrawn. A new sign-in with an account of that identity is
refused with `auth_error` / `addon_withdrawn`, as an add-on *and* as a first-party user. A `resume`
with a session token from before the withdrawal is answered as an unknown token, because its session
is gone. Only when the database was locked and the session could not be removed is it answered with
`addon_withdrawn`. Two explicit operator actions can end the withdrawn state, and neither is a side
effect of withdrawal:

- `addon_register` re-admits it as an add-on, with no grants (withdrawal deleted them).
- `addon_release` removes it from the add-on namespace entirely, returning the identity to ordinary
  first-party use. It is refused while the identity is still an active add-on.

Neither action brings an old session back: the add-on or the person has to sign in anew. Both remove
the sessions that the withdrawal could not remove, and are refused with
`addon_sessions_not_removed` when that is still not possible.

Within one connection's lifetime the same rule holds structurally: a socket that has been bound to
an add-on identity can never bind a non-add-on principal, whatever identity it later presents.
`logout` followed by `auth` as a different account is refused with `auth_error` /
`addon_connection_not_reclassifiable`, and a logged-out add-on socket is still terminated by a
subsequent withdrawal rather than escaping it.

### Audit trail

Every admitted and rejected add-on request is written to the audit trail as
`addon.request_allowed` / `addon.request_denied`, with `caller_identity` set to the acting identity,
`client_kind` to `addon`, `code` to the verb, `reason` to the decision code, and
`requested_resource` to the target workspace scope. `node_id` is `null` — no pipeline node is
involved in an authorization decision — so the trail can be filtered by `reason` alone. Read the
rows back with `audit_list` / `audit_show`.

### addon_register

Admits an identity to the add-on allowlist, stores its manifest, and issues its credential.
Idempotent; re-registering refreshes the label and (when submitted) the stored manifest, never
touches existing grants, and rotates the credential — the previous one stops authenticating
immediately. Owner-only.

```json
// Request
{
  "type": "addon_register",
  "identity": "branch-atlas",
  "label": "Branch Atlas",
  "manifest": { "manifest_version": 1, "addon": "branch-atlas", "...": "..." }
}

// Response
{
  "type": "addon_registered",
  "identity": "branch-atlas",
  "label": "Branch Atlas",
  "added_at": "<ISO-8601>",
  "manifest": { "manifest_version": 1, "addon": "branch-atlas", "...": "..." },
  "publisher": { "status": "verified", "id": "acme", "name": "Acme Packs" },
  "pack_dependency_report": {
    "scopes": ["*"],
    "workspaces": [
      { "project_id": "p-1", "project_name": "demo", "workspace_path": "/srv/demo" }
    ],
    "unresolved_scopes": [],
    "dependencies": [
      {
        "capability": "branch-graph",
        "kind": "query",
        "workspaces": [ { "project_id": "p-1", "served_by": "reference" } ]
      }
    ]
  },
  "pack_dependency_report_error": null,
  "credential": "<opaque-token, shown exactly once>",
  "public_api_version": "1.21.0-alpha",
  "public_api_major": 1
}
```

`public_api_version` and `public_api_major` name the contract version of the server that issued
the credential — the same values
[`GET /api`](public-addon-api.md#discovery-before-authentication) and `server.info`
advertise. They travel with the credential so a pairing artifact can be assembled from this one
reply; see [the connection profile](public-addon-api.md#the-connection-profile).

`label` is optional and defaults to the identity. A newly registered add-on holds no capabilities.

Registering a withdrawn identity does not bring its old sessions back: the add-on signs in anew with
the new credential. When old sessions are still stored and cannot be removed because the database is
locked, the registration is refused with `error` / `addon_sessions_not_removed`, with the identity in
`identity`. The identity then stays withdrawn, its label, manifest and credential do not change, and
the request can be tried again. Registering an active add-on again, or an identity for the first
time, keeps its sessions and never gives this error.

`manifest` is optional and schema-checked before any side effect (shape and vocabulary in
[the public contract](public-addon-api.md#the-add-on-manifest)); a malformed manifest is refused
with `error` / `invalid_manifest` naming the offending `field`, one targeting an unserved public
API major with `error` / `incompatible_api_major`, and one whose `addon` differs from `identity`
with `invalid_manifest` — in every case nothing is stored. Storing a manifest grants nothing.
Re-registering without a manifest preserves the stored one.

`publisher` reports this registration's verified publisher: `{"status": "verified", "id", "name"}`
when the manifest's `publisher_signature` verified against a publisher this deployment's
`.artalized/trusted-publishers.json` trusts, or `{"status": "unsigned"}` otherwise — including a
re-registration that submits no signature, which clears a previously verified publisher rather than
preserving it (the manifest itself follows the opposite, preserving rule above; the publisher claim
does not). A refused signature (untrusted publisher, invalid signature, or a missing one under a
workspace that requires signatures) is reported as `error` with the stable `reason_code`
(`signature_invalid`, `publisher_not_trusted`, `signature_missing`, or `signature_malformed`) on
`code` and `publisher_signature` on `field`; nothing is stored and no credential is issued. An
unreadable or malformed trust file is `error` / `trust_policy_invalid`, also with nothing stored.

`credential` is the add-on's non-interactive login token (see
[Connection and Authentication](#connection-and-authentication)). Only a digest is stored
server-side, so this reply is the one place the plaintext exists; a lost credential is replaced by
re-registering, never recovered.

`pack_dependency_report` resolves the manifest's `pack_dependencies` against the packs installed in
each workspace the identity is scoped to; its shape is described under
[`list_addon_pack_dependencies`](#list_addon_pack_dependencies). It is `null` when the add-on
registered without a manifest or with one that declares no `pack_dependencies` field. It is a
report, never a gate: a dependency no installed pack serves does not fail the registration or
withhold the credential, and no grant is created, implied or widened by it. Registration installs
no pack and writes nothing into any workspace to produce it.

`pack_dependency_report_error` is `null` on every reply whose `pack_dependency_report` means what
it says. It carries a description instead when the check itself could not be produced — the state
store or a scoped workspace was unreadable — in which case `pack_dependency_report` is `null`
*without* the meaning above: the manifest's declaration is unknown, not absent. The registration
still stands and the credential is still issued, because issuing it has already rotated the
previous one; re-run the check with
[`list_addon_pack_dependencies`](#list_addon_pack_dependencies).

### addon_unregister

Withdraws an identity and deletes every grant it holds and its credential, in one transaction,
then ends all its sessions, also when the add-on is not connected. Open connections lose their
subscriptions and are closed, also one that signed in before the identity was registered. The
withdrawal succeeds even when the database is locked and the sessions cannot be removed; they are
then refused until a later `addon_release` or `addon_register` removes them. When the requesting
connection is itself signed in with the identity, it gets the reply before it is closed. Owner-only.

Withdrawal marks the identity rather than deleting it, so it can no longer connect in any capacity
(see [Revocation](#revocation)). Re-admit it with `addon_register`, or hand it back to first-party
use with `addon_release`.

```json
// Request
{ "type": "addon_unregister", "identity": "atlas@addons.example" }

// Response
{ "type": "addon_unregistered", "identity": "atlas@addons.example" }
```

Errors: `addon_not_registered` when the identity is not in the add-on allowlist at all, or is
already withdrawn.

### addon_release

Removes a **withdrawn** identity from the add-on allowlist entirely, so it may connect as an
ordinary first-party user again. Owner-only.

This is the only operation that widens a withdrawn identity's reach, which is why it is separate
from withdrawal rather than part of it. Sessions from before the withdrawal do not come back: the
person has to sign in anew.

```json
// Request
{ "type": "addon_release", "identity": "atlas@addons.example" }

// Response
{ "type": "addon_released", "identity": "atlas@addons.example" }
```

Errors: `addon_not_registered` when the identity is not in the add-on allowlist; `addon_not_withdrawn`
when it is still an active add-on (withdraw it first); `addon_sessions_not_removed`, with the identity
in `identity`, when old sessions are still stored and cannot be removed because the database is
locked. The identity then stays withdrawn and nothing changes; try again.

### list_addons

Lists every identity in the add-on allowlist, withdrawn ones included. Owner-only.

```json
// Request
{ "type": "list_addons" }

// Response
{
  "type": "addons",
  "addons": [
    {
      "identity": "atlas@addons.example",
      "label": "Branch Atlas",
      "added_at": "<ISO-8601>",
      "withdrawn_at": null,
      "manifest": { "manifest_version": 1, "addon": "atlas@addons.example", "...": "..." },
      "publisher": { "status": "verified", "id": "acme", "name": "Acme Packs" }
    }
  ]
}
```

`withdrawn_at` is `null` for an active add-on and an ISO-8601 timestamp for a withdrawn one.
`manifest` is the add-on's stored capability request, or `null` when it registered without one.
`publisher` is the same `{"status": ...}` shape `addon_register` reports, read from what that
registration recorded.

### addon_grant_add

Grants one capability on one scope, optionally qualified to one pack's provenance. Idempotent;
re-granting the same `(identity, capability, scope, pack)` preserves the original `granted_at`.
Owner-only.

```json
// Request
{
  "type": "addon_grant_add",
  "identity": "atlas@addons.example",
  "capability": "read",
  "scope": "proj-a"
}

// Response
{
  "type": "addon_grant_added",
  "identity": "atlas@addons.example",
  "capability": "read",
  "scope": "proj-a",
  "pack": null,
  "granted_at": "<ISO-8601>"
}

// Request — pack-qualified: covers only a target carrying that pack's provenance
{
  "type": "addon_grant_add",
  "identity": "atlas@addons.example",
  "capability": "trigger",
  "scope": "proj-a",
  "pack": "artalized/branch-atlas"
}
```

`pack` is omitted or `null` for an unqualified grant, which keeps exactly the meaning a grant had
before the qualifier existed: it covers any target regardless of pack provenance. A non-empty
`pack` narrows the grant to a request whose target carries that pack's provenance — currently
`trigger_pipeline` (checked against the pack the target pipeline was *installed from*, never a pack
named on the request) and `pack.query` / `pack.subscribe` / `pack.unsubscribe` (checked against the
`pack` field the request already carries). A verb with no pack dimension, and a pipeline with no
pack provenance (e.g. one under `.artalized/pipelines/`), are both uncovered by a pack-qualified
grant — only an unqualified grant reaches them. An identity may hold an unqualified grant alongside
one or more pack-qualified grants for the same capability and scope; each is a distinct grant row.

Errors: `addon_not_registered` when the identity is not an active add-on — absent from the allowlist
or withdrawn (a grant to an identity that cannot connect is refused rather than silently stored); `invalid_capability_value` for a
capability outside `read|trigger|write`; `missing_field` when `identity` or `scope` is absent;
`invalid_pack_value` when `pack` is present but not a non-empty string.

### addon_grant_revoke

Revokes one grant, or every grant the identity holds. Owner-only.

```json
// Request — revoke one grant
{
  "type": "addon_grant_revoke",
  "identity": "atlas@addons.example",
  "capability": "read",
  "scope": "proj-a"
}

// Request — the kill switch: omit both selectors to revoke everything
{ "type": "addon_grant_revoke", "identity": "atlas@addons.example" }

// Response
{
  "type": "addon_grant_revoked",
  "identity": "atlas@addons.example",
  "capability": "read",
  "scope": "proj-a",
  "pack": null,
  "revoked": 1
}
```

`pack` must match what the grant was created with — omitting it targets the unqualified grant,
never a pack-qualified one held alongside it for the same capability and scope. The kill-switch
response carries `"capability": null`, `"scope": null` and `revoked` set to the number of grants
removed. The identity stays registered and may still connect; it simply can do nothing until it is
granted something again.

Errors: `grant_not_found` when the named grant does not exist.

### list_addon_grants

Lists the grants held by one identity, next to what its stored manifest declared. Owner-only.

```json
// Request
{ "type": "list_addon_grants", "identity": "atlas@addons.example" }

// Response
{
  "type": "addon_grants",
  "identity": "atlas@addons.example",
  "grants": [
    { "capability": "read", "scope": "proj-a", "pack": null, "granted_at": "<ISO-8601>" },
    {
      "capability": "trigger",
      "scope": "proj-a",
      "pack": "artalized/branch-atlas",
      "granted_at": "<ISO-8601>"
    }
  ],
  "declared": [
    { "capability": "read", "scope": "proj-a" },
    { "capability": "trigger", "scope": "*", "pack": "artalized/branch-atlas" }
  ],
  "declared_not_granted": [
    { "capability": "trigger", "scope": "*", "pack": "artalized/branch-atlas" }
  ],
  "granted_not_declared": []
}
```

`declared` is the capability list from the stored manifest (`null` when the add-on registered
without one); an entry omits `pack` when the manifest declared it unqualified. `declared_not_granted`
and `granted_not_declared` are the two directions of the declared-versus-granted difference —
compared triple-wise on `(capability, scope, pack)`, an absent `pack` on either side reading as
unqualified — and neither feeds any authorization decision.

### list_addon_pack_dependencies

Re-runs the pack-dependency check registration performed, against the identity's current scope and
the packs currently installed. Owner-only. It re-registers nothing, mints and rotates no credential,
and terminates no session — an operator runs it after installing a pack or changing a scope to see
whether the add-on's prerequisites are now met.

```json
// Request
{ "type": "list_addon_pack_dependencies", "identity": "branch-atlas" }

// Response
{
  "type": "addon_pack_dependencies",
  "identity": "branch-atlas",
  "pack_dependency_report": {
    "scopes": ["*"],
    "workspaces": [
      { "project_id": "p-1", "project_name": "demo", "workspace_path": "/srv/demo" }
    ],
    "unresolved_scopes": ["p-retired"],
    "dependencies": [
      {
        "capability": "branch-graph",
        "kind": "query",
        "workspaces": [ { "project_id": "p-1", "served_by": "reference" } ]
      },
      {
        "capability": "release-notes",
        "workspaces": [ { "project_id": "p-1", "served_by": null } ]
      }
    ]
  }
}
```

The report reads as follows:

- `scopes` are the scopes of the grants the identity currently holds — the only role grants play
  here is defining *which workspaces to look in*. `*` expands to every registered project.
- `workspaces` are the workspaces those scopes resolved to. It is `[]` for an identity that holds
  no grants yet, which is the normal state right after registration: zero workspaces were
  evaluated, and every dependency's `workspaces` list is empty for that reason rather than because
  the dependency is satisfied.
- `unresolved_scopes` lists scopes that named no registered project — reported rather than dropped.
- `dependencies` echoes each declared entry (`capability`, and `kind` only when the manifest
  declared one) with one result per evaluated workspace. `served_by` names the installed pack whose
  `capabilities.json` serves that capability — matching `kind` when declared — or is `null` when no
  installed pack in that workspace serves it.

`pack_dependency_report` is `null` when the add-on registered without a manifest, or with one that
declares no `pack_dependencies` field. A declared dependency is a prerequisite the platform reports
on; it is never a request the platform fulfills, and nothing in the report feeds an authorization
decision.

Errors: `addon_not_registered` when the identity is not in the add-on namespace;
`pack_dependency_report_failed` when the check could not be produced at all — the state store or a
scoped workspace was unreadable. This verb answers with that error rather than a `null` report,
because `null` here means the add-on declared no dependencies and a check that never ran must not
be readable as one that found nothing; unlike `addon_register` there is no once-only credential on
the reply to protect. Nothing is changed by the failure and the call is safe to repeat.

### pack_grant_add

Grants a sandbox capability to a pack (REQ-SECURITY-004), optionally qualified to that pack by
name. A different grant subject than `addon_grant_add`: the principal is a pack an `agent` node's
pipeline was installed from, not a connected add-on identity, so there is no `identity` or `scope`
field. Idempotent; re-granting the same `(pack, capability)` preserves the original `granted_at`.
Owner-only.

```json
// Request — pack-qualified: covers only that pack's own agent nodes
{
  "type": "pack_grant_add",
  "capability": "oauth_session",
  "pack": "artalized/branch-atlas"
}

// Response
{
  "type": "pack_grant_added",
  "pack": "artalized/branch-atlas",
  "capability": "oauth_session",
  "granted_at": "<ISO-8601>"
}

// Request — unqualified: covers every pack, including a workspace-local (no-pack) pipeline
{ "type": "pack_grant_add", "capability": "oauth_session" }
```

`pack` is omitted or `null` for an unqualified grant, which covers any target pack including a
workspace-local pipeline with no pack provenance at all. A non-empty `pack` narrows the grant to
that exact pack and nothing else — granting one named pack never implicitly extends the capability
to any other pack installed on the same server. `oauth_session` is
REQ-SECURITY-004's per-pack narrowing of the REQ-SECURITY-003 OAuth-session credential grant. The
engine-process `ARTALIZED_SANDBOX_OAUTH_SESSION` off switch still withholds the session from every
pack when it is set to `denied`.

Errors: `invalid_capability_value` for a capability outside the recognized set; `invalid_pack_value`
when `pack` is present but not a non-empty string.

### pack_grant_revoke

Revokes one sandbox capability grant from a pack. Owner-only.

```json
// Request
{
  "type": "pack_grant_revoke",
  "capability": "oauth_session",
  "pack": "artalized/branch-atlas"
}

// Response
{
  "type": "pack_grant_revoked",
  "pack": "artalized/branch-atlas",
  "capability": "oauth_session",
  "revoked": 1
}
```

`pack` must match what the grant was created with — omitting it targets the unqualified grant.

Errors: `grant_not_found` when the named grant does not exist; `invalid_capability_value`;
`invalid_pack_value`.

### list_pack_grants

Lists sandbox capability grants, optionally filtered to one pack. Owner-only.

```json
// Request — every grant on the server
{ "type": "list_pack_grants" }

// Response
{
  "type": "pack_grants",
  "pack": null,
  "grants": [
    {
      "pack": "artalized/branch-atlas",
      "capability": "oauth_session",
      "granted_at": "<ISO-8601>"
    },
    { "pack": null, "capability": "oauth_session", "granted_at": "<ISO-8601>" }
  ]
}
```

Errors: `invalid_pack_value` when `pack` is present but not a non-empty string.

### addon_credential_revoke

Revokes the identity's registration-issued credential without touching its registration, manifest
or grants. The credential row is deleted, every session the credential established is revoked so no
`resume` can reclaim one, and the identity's credential-authenticated connections are terminated —
so revocation takes effect on the add-on's very next request. Sessions the identity established
through a verified identity-provider token survive; withdrawal (`addon_unregister`), not credential
revocation, is what cuts the identity off entirely. Re-registering issues a fresh credential.
Owner-only.

```json
// Request
{ "type": "addon_credential_revoke", "identity": "branch-atlas" }

// Response
{ "type": "addon_credential_revoked", "identity": "branch-atlas", "revoked": true }
```

`revoked` is `false` when the identity held no credential (already revoked). Errors:
`addon_not_registered` when the identity is not in the add-on allowlist at all.

## Pipeline Messages

### List pipelines

Request:

```json
{ "type": "list_pipelines", "project_id": "<project-uuid>", "name": "<pipeline-name>" }
```

Both fields are optional.

Response (`pipelines_list`):

```json
{
  "type": "pipelines_list",
  "pipelines": [
    {
      "id": "<uuid>",
      "name": "development",
      "workspace_path": "/absolute/path",
      "pipeline_config": ".artalized/pipelines/development.yaml",
      "status": "registered|running|completed|failed|retrying",
      "retry_count": 0,
      "last_error": null,
      "created_at": "<ISO-8601>",
      "updated_at": "<ISO-8601>",
      "pack": "artalized/demo",
      "provenance": "first_party",
      "registration": { "state": "ready", "message": null }
    }
  ]
}
```

**Important**: when `project_id` is given, the server returns only pipelines registered under
that project's workspace path; omitting it returns every registered pipeline the caller may see.
When `name` is given, the server returns only pipelines with that name, either within the
project or across every visible workspace. The filter runs before each pipeline's YAML is read,
so resolving one pipeline by name costs the same however many pipelines are registered. A
non-string `name` is answered with an `error`. `artalized run` and
`demo/scripts/trigger_and_watch.py` resolve their target this way.
Each entry's `name` is derived from `pipeline_config` (the file name without its extension).

`pack` is the full namespaced provenance string (`<namespace>/<pack>`, e.g. `artalized/demo`)
read from the pipeline YAML's `pipeline.pack:` field. It is `null` (or absent) for pipelines
without a `pack:` declaration (user-created pipelines).

`provenance` (REQ-PACK-022) names the layer the pipeline's pack resolves in for this project:
`authored`, `referenced`, `fetched`, `generated`, `personal` (the operator's personal pack source) or
`first_party`. It is `null` for a pipeline that belongs to no pack. It is additive and optional:
a client that does not know the field ignores it, which is why `PUBLIC_API_VERSION` takes a minor
bump (`1.3.0-alpha`) rather than a major one.

`status` is the lifecycle of the pipeline's latest run, and `registered` means "never run": a pipeline whose
last run failed lists `failed` however well it is registered. It keeps its values and meaning.

`registration` (REQ-SERVER-043) says whether the registration can run, apart from `status`. `state` is
`ready` when the registration resolves to a pipeline file and is not quarantined, `unresolved` when it
resolves to no file, `waiting_build` when the workspace selects a pack build that lacks the pipeline, and
`quarantined` when its registrant no longer satisfies the registration policy. `message` is the text a
`trigger_pipeline` would be refused with, and `null` for `ready`. It is computed from the files when the
list is asked for and is never stored, so it cannot disagree with them. The field is additive and
optional, so `PUBLIC_API_VERSION` takes a minor bump (`1.13.0-alpha`). A caller that waits for a
registration that can run lists with `project_id` and `name` and waits for `registration.state` `ready`.

`catalog` (REQ-CLI-032) is an optional boolean on the request. With `"catalog": true` every entry also
carries the facts the generated assistant skill lists, read from the pipeline YAML:

```json
{
  "description": "Commit the working-tree changes as atomic conventional commits.",
  "keywords": ["commit", "git commit"],
  "inputs": [{ "name": "message_wording", "required": false }],
  "can_stop_at_gate": false
}
```

`description` is the pipeline's one-line purpose (`null` when it declares none) and `keywords` its trigger
keywords, both exactly as written. `inputs` lists only the inputs whose `source` is `external`, in
declaration order; an input is `required` when it declares no `default`. `can_stop_at_gate` is `true` when
any node is a `review` node or declares `interactive: true`, followed through `pipeline` nodes; a gate that
declares a non-interactive outcome still counts. The facts cost a full read of each pipeline file, which is
why the plain listing omits them. `artalized skill generate`, `artalized doctor` and the server's own skill
regeneration all read the catalog this way. The field is additive.

**Per-project visibility**: a pipeline is visible only if the caller may see its owning project
(see *Per-project visibility allowlist* under *List projects* below). Calling with an explicit
`project_id` the caller cannot see returns `{"type": "error", "code": "not_authorized", ...}`.
Calling with no `project_id` silently omits pipelines belonging to a project the caller cannot see
from the result, rather than failing the whole request.

### Read pipeline

```json
// Request
{
  "type": "pipeline.read",
  "workspace": "/path/to/workspace",
  "pipeline_config": ".artalized/pipelines/dev.yaml"
}

// Response
{
  "type": "pipeline.read_ok",
  "workspace": "/path/to/workspace",
  "pipeline_config": ".artalized/pipelines/dev.yaml",
  "yaml": "pipeline:\n  id: dev\n  nodes: {}\n",
  "read_only": false,
  "prefab_types": { "translate": "script" },
  "node_overlays": {
    "step": {
      "file": ".artalized/overlays/reference/example-project-overlay.yaml",
      "changes": [
        {"field": "tools", "entry": "tools", "scope": "pipeline", "base": null, "effective": ["Read", "Grep"]}
      ]
    }
  }
}
```

`read_only` is always present. It is `true`, with a `read_only_reason` string, exactly when
`pipeline_config` resolves to a first-party pack's pipeline (the same `pack_is_first_party` check
`pipeline.write` refuses on -- the wording of `read_only_reason` mirrors that refusal message
verbatim, since a first-party pack's pipeline is never installed into the workspace and so has no
workspace-owned copy for a write to land in). An authored or fetched pack's pipeline, or a plain
workspace-relative address, reads back `read_only: false` with no `read_only_reason` key. A server
predating this field is read by an older client's editor as editable, which is the existing
write-refusal banner's fallback.

`prefab_types` is optional (additive, `1.9.0-alpha`). It maps the YAML node id of each `prefab:`
instance whose reference resolved to the `type` of the merged node (the same resolution the engine
applies at load, instance fields overriding the prefab's), so a client that cannot read pack or
extended node files can show the real kind. A prefab that cannot be resolved (missing pack, malformed
reference) is simply absent from the map, and the key itself is absent when there is no resolvable
prefab. A client must treat a missing key or entry as "unresolved" and never fail the read on it.

`node_overlays` is optional (additive, ships at the current version, REQ-UI-119). When the pipeline
belongs to a pack and the project committed an overlay for it
(`.artalized/overlays/<pack>/<pipeline>.yaml`) that the engine would accept, it maps the YAML node id of
each AI-invoking node the overlay changes to its marker, the overlay **on disk now** (what the next run
applies); it is absent when there is no overlay, the pipeline belongs to no pack, or the engine would
refuse the overlay (the refusal reaches a client through `review_pipeline` findings, a fatal
`parse-error` naming the overlay file and entry, never through this key). A node the overlay did not
change has no entry. The marker has the shape described under
[Overlay marker](#overlay-marker-overlay-and-node_overlays) and is display data only: it is never part
of `yaml`, and a `pipeline.write` of the pipeline neither reads nor alters the overlay file.

A background `pipeline.stub_run_warning` message (see `_send_stub_run_warning`) may follow
asynchronously; it never blocks or gates the read reply above. It is sent only while the person who opened the
pipeline is still signed in on the connection.

### Read and write a skill (`skill.read`, `skill.write`)

`skill.read` returns the `context.md` an agent node's contract resolves to and `skill.write` saves it, so a client can show and edit
what a node runs. Both are classified `public` (capabilities `read` and `write`, scope `workspace_path`). A contract is not a file
name, so a request says which pipeline context to resolve it in; node-run resolution (`run_id` and `node_run_id`) was added to both
verbs by REQ-BUG-031 without moving the public API version, because the two fields are optional.

```json
// Request: skill.read
{
  "type": "skill.read",
  "workspace": "/path/to/workspace",
  "skill_ref": "acme-breakdown-create.triage",
  "run_id": "<run id>",
  "node_run_id": "<node run id>"
}

// Response
{
  "type": "skill.read_ok",
  "workspace": "/path/to/workspace",
  "skill_ref": "acme-breakdown-create.triage",
  "content": "# Triage\n...",
  "content_hash": "sha256:...",
  "path": ".artalized/packs/flowpack/nodes/flow/step/context.md",
  "read_only": false
}

// Request: skill.write (same context fields as skill.read)
{
  "type": "skill.write",
  "workspace": "/path/to/workspace",
  "skill_ref": "acme-breakdown-create.triage",
  "content": "# Triage\n...",
  "expected_hash": "sha256:...",
  "run_id": "<run id>",
  "node_run_id": "<node run id>"
}

// Response
{ "type": "skill.write_ok", "workspace": "/path/to/workspace", "skill_ref": "...", "content_hash": "sha256:..." }
```

`skill_ref` and `workspace` are required; `skill.write` also requires `content`. `expected_hash` is the `content_hash` of the read the edit
is based on: a different current hash is refused as `conflict` (the error carries `current_hash`), and `null` overwrites. The reply's
`read_only_reason` is present when `read_only` is `true`.

The pipeline context of a request is one of three forms:

- **Neither `pipeline_id` nor `run_id` and `node_run_id`.** `skill_ref` is a plain reference: a bare name resolves under
  `.artalized/nodes/` and `<pack>:<node>` under that pack, exactly as the engine resolves a node reference.
- **`pipeline_id` (optionally `binding_profile`).** The contract is resolved through that registered pipeline's binding: the explicit
  `binding_profile`, else the pipeline's declared one, else `default`.
- **`run_id` and `node_run_id`.** The contract is resolved through the pipeline the node run's node belongs to, at any call depth.
  The server works the pipeline out from what the run recorded: the run's DAG snapshot and the node run's `variable_scope` give the
  chain of `pipeline` nodes, and the last one's `pipeline:` reference is resolved to the called pipeline. A node run of the run's own
  pipeline resolves through that pipeline. The binding profile is the run's recorded `binding_profile`, else the called pipeline's
  declared one, else `default`; this is a reconstruction from recorded state, because no node run stores the profile it ran on, and a
  `binding_profile` field sent with a node run is ignored. A profile that hands the contract to a scripted mock workflow shows the skill
  the pipeline's `default` profile maps the contract to. The whole resolution runs inside the generated-pack keys the run recorded,
  so a generated pack resolves to the key directory the run used, never to a newer generation, including a generated pack in an
  external config root.

`run_id` and `node_run_id` are sent together, as non-empty strings, and never together with `pipeline_id`; any other combination is
refused as `invalid_reference`. A node run that is not a node run of `run_id`, or whose run's pipeline belongs to another workspace than
`workspace`, resolves nothing and is `not_found` naming both ids: a node run id never widens the verb's workspace scope.

`path` is the workspace-relative path when the file lives in the workspace, `platform:<pack>/<path within the pack>` for a first-party
pack (a reply never carries a host path of the platform), and the absolute path when the file lives under the project's external config
root, which a client already knows from project registration.

A skill opens read-only (`read_only: true`, with a `read_only_reason`) when it belongs to a first-party pack, which ships with the
platform, or to a generated pack, which the next generation rewrites; `skill.write` on either is refused as `read_only` with the same
reason. A workspace-owned skill, reached through a node run too, stays writable.

When a request that names a node run cannot find the skill, the `not_found` message names the contract, the pipeline and the binding
profile it was resolved through (`Skill not found for contract '<c>' in pipeline '<p>' resolved to '<reference>' (binding profile '<b>')`),
never the bare `Skill not found: <skill_ref>`; the same message answers a `skill.write` whose file disappears between resolution and write.

Refusals use `{"type": "skill.read_error" | "skill.write_error", "workspace", "skill_ref", "code", "message"}`:

| `code` | Meaning |
|--------|---------|
| `missing_fields` | `workspace` or `skill_ref` (and `content` for a write) is absent or empty |
| `invalid_reference` | the reference is malformed (a `..`, empty or `.` segment, a backslash), or the pipeline context fields are invalid or combined as described above |
| `not_found` | no skill resolves, the pipeline, profile or node run is unknown, or the node run is outside the named run or workspace |
| `outside_workspace` | the resolved file, with symlinks followed, lies outside the workspace, the project's config root and the platform packs, or outside its pack's `nodes/` directory |
| `read_only` | `skill.write` on a first-party or generated pack's skill |
| `conflict` | `skill.write` with an `expected_hash` that no longer matches the file |
| `io_error` | the file could not be read or written, or is not UTF-8 text |

### Read script (`script.read`)

Reads the script a `script` node runs, or the prompt file an `agent` node sends, so a client can show what a node will execute. Added in public
API version `1.11.0-alpha` (REQ-UI-118), classified `public`, capability `read`, scope `workspace_path`. The reference is resolved
with `resolve_pack_address`, the call both node kinds use at run time, so the file opened is the file the node uses.

```json
// Request
{
  "type": "script.read",
  "workspace": "/path/to/workspace",
  "script_ref": "acme:scripts/acme-breakdown/collect_facts.sh"
}

// Response
{
  "type": "script.read_ok",
  "workspace": "/path/to/workspace",
  "script_ref": "acme:scripts/acme-breakdown/collect_facts.sh",
  "content": "#!/usr/bin/env bash\n...",
  "content_hash": "sha256:...",
  "path": "acme:scripts/acme-breakdown/collect_facts.sh",
  "read_only": true,
  "pack": "acme"
}
```

`script_ref` is a pack address (`<pack>:<relative path>`) or a workspace-relative path. `read_only` is always `true`: the verb has no
write counterpart, because editing a script that runs in the sandbox is a separate trust question. `pack` names the pack the address
resolved through, and is `null` for a workspace-relative reference. `path` is the workspace-relative path when the file lives in the
workspace, and otherwise the `<pack>:<path within the pack layer>` form, so a reply never carries a host path outside the workspace.
Only a script that resolves to a file is served: an inline `script:` body names no file and answers `not_found`. The installed
script is served, never a run's patched copy.

Refusals use `{"type": "script.read_error", "workspace", "script_ref", "code", "message"}`:

| `code` | Meaning |
|--------|---------|
| `missing_fields` | `workspace` or `script_ref` is absent or empty |
| `invalid_reference` | the reference has an empty, `.` or `..` segment, a backslash or a control character |
| `not_found` | nothing resolves; the message names the reference |
| `outside_workspace` | the resolved file, with symlinks followed, lies outside both the workspace and the layers of the pack the address names |
| `io_error` | the file could not be read or is not UTF-8 text |

### Trigger pipeline

```json
// Request — basic trigger
{ "type": "trigger_pipeline", "pipeline_id": "<uuid>" }

// Request — with pre-supplied HITL responses (REQ-UI-015)
// hitl_inputs is optional; omitting it is equivalent to an empty object.
// Keys are input_id values returned by pipeline.scan_hitl; values are the
// pre-supplied user inputs forwarded to the corresponding HITL nodes.
{
  "type": "trigger_pipeline",
  "pipeline_id": "<uuid>",
  "hitl_inputs": { "<input_id>": "<value>", "...": "..." }
}

// Request — with named inputs and run-level controls (REQ-CLI-028)
// inputs is validated against the pipeline's declared `inputs:` block.
// max_retries (whole number, 0 or more) replaces the pipeline's retry limit for
// this run only; 0 means the run is never retried and a failure leaves exactly
// one run row. timeout_seconds (whole number, 1 or more) limits this run's compute
// time; a run has no limit without it, and time a node spends waiting on a human
// does not count toward it. Both are optional, as is
// binding_profile, which runs this trigger with a named binding profile.
// non_interactive (boolean, default false; REQ-PIPELINE-126) marks the run as having
// no human: a gate that declares a `non_interactive:` outcome takes it instead of
// asking. A value that is not a boolean is refused with `invalid_input`.
{
  "type": "trigger_pipeline",
  "pipeline_id": "<uuid>",
  "inputs": { "tag": "REQ-X-001", "sections_mode": "parallel" },
  "max_retries": 0,
  "timeout_seconds": 5400,
  "binding_profile": "mock",
  "non_interactive": true
}

// Response
{ "type": "pipeline_triggered", "run_id": "<uuid>" }

// Response — the registration's pipeline file does not resolve when the trigger arrives
// (a file that returned since the server started is found; one that went is refused).
// No run row is created. The message names the registration, its address and the reason:
// a waiting build, or the location searched. Schedule firings and `auto_start` refuse the
// same way and log the same text.
{ "type": "error", "code": "pipeline_unresolved", "message": "pipeline <uuid> (<address>) cannot be run: ..." }

// Response — a trigger without binding_profile whose resolved profile sends a reached
// contract to a mock workflow carries an optional notice
{
  "type": "pipeline_triggered",
  "run_id": "<uuid>",
  "notice": "run resolved binding profile 'mock'; its agents run on scripted mock workflows. Choose the profile with --binding-profile <name>."
}
```

**Binding profile of a run.** A run has one binding profile, resolved once at trigger: the
`binding_profile` option, else the top-level pipeline's declared profile, else `default`. It applies
to every pipeline the run reaches (nested pipelines at any depth, the watchdog repair pipeline and
the integration run for a proven repair); a called pipeline's own declared profile never applies. A
called pipeline that ships binding profiles but not the resolved one is refused at startup, naming
the called pipeline, the profile and the profiles it offers. The resolved profile is stored on the
run row and reported as `binding_profile` on the `runs.get` run object and in `runs.list`, never
`null` for a run created after this rule; a run created before it keeps `null`. A retry attempt and
a continuation (`runs.continue`) run on their source run's resolved profile.

`notice` is optional and additive: it is present only when the trigger carried no
`binding_profile` and the resolved profile maps any contract reached in the run tree to the `mock`
pseudo-pack, and it names the profile and the `--binding-profile` option. A client that does not
read it is unaffected; `artalized run` prints it to stderr.

A value of either run-level control that is not a whole number in range is refused with
`{"type": "error", "code": "invalid_input", ...}` naming the field, before a run row is created.
Both values are recorded on the run (`max_retries` and `timeout_seconds` in `runs.get` and the run
list, `null` when the trigger carried none), and a retry attempt inherits them.

**Run audit (removed by REQ-PIPELINE-152).** The per-run `audit` option no longer exists. A trigger
that carries an `audit` key, whatever its value, is refused with
`{"type": "error", "code": "invalid_input", "field": "audit", ...}` before a run row is created; the
message names `artalized deep-audit`, the approval-gated audit of chosen nodes (see *Deep audit*).

Gated by the same per-project visibility allowlist as *List pipelines*: triggering a pipeline
whose owning project the caller cannot see returns `{"type": "error", "code": "not_authorized",
...}` before the run is created.

**Invocation context (terminal callers).** `ai` and `artalized run` add an optional
`invocation_context` object of normalized facts: `cwd`, `branch`, `worktree` and `repo_root`. The
server resolves it into the run's stored context and its `exec_cwd`:

- A `cwd` under a registered workspace root (longest-prefix match) is accepted, and `exec_cwd` is
  the caller's worktree when that lies inside the matched root, else the `cwd`. When the run itself
  removes that worktree with `git worktree remove`, its remaining nodes execute in the workspace root.
- A `cwd` under no registered root is accepted **only** when it lies inside a linked worktree that
  appears in the server's own `git worktree list` of a registered repository. The client's
  `worktree` and `repo_root` are never evidence. The stored `worktree`, `repo_root` and `exec_cwd`
  are then the server-verified values, `exec_cwd` is that worktree, and the sandbox gains
  read-write access to that one worktree and nothing else.
- Any other outside path, including when `git worktree list` fails or times out, is refused before
  a run row is created with `{"type": "error", "code": "invocation_context_unresolved", ...}`.

When the run's execution worktree is already held by another active run, the trigger is refused
before a run row is created:

```json
{ "type": "error", "code": "worktree_locked", "message": "...",
  "holding_run_id": "<uuid>", "worktree_path": "<abs path>" }
```

See *Worktree occupancy* below.

#### Pack permissions refusal

A run that uses a pack from others is refused before a run row is created until the owner allowed
[everything the pack asks for](configuration.md#the-permissions-of-a-pack):

```json
{ "type": "error", "code": "pack_permissions_missing", "message": "...",
  "pack": "theirs", "capabilities": ["github_session", "oauth_session"], "may_allow": true }
```

`may_allow` says whether the caller is the owner, who can send `pack_grant_add` for each capability
and then start again. A schedule or `auto_start` is refused in the same way, with a server log line.

#### Concurrency key refusal

A pipeline whose start node declares a [`concurrency_key`](nodes/start.md#concurrency-key) is
excluded by that key, not by the worktree occupancy lock. When the launch's key is at the lane's
cap under `on_cap_reached: drop`, `trigger_pipeline`, `runs.enter` and `runs.continue` create no
run and answer:

```json
{ "type": "error", "code": "concurrency_key_held",
  "message": "concurrency key '<key>' is held by run <uuid>",
  "concurrency_key": "<key>", "holding_run_id": "<uuid>" }
```

A launch whose key reads an empty input is refused with `invalid_input`, `field` naming the input.

### Register pipeline

```json
// Request
{
  "type": "register_pipeline",
  "workspace": "/absolute/path",
  "pipeline_config": ".artalized/pipelines/development.yaml",
  "max_retries": 3
}

// Response
{ "type": "pipeline_registered", "pipeline_id": "<uuid>" }
```

**Pack.** A `pipeline_config` that is a pack address (`<pack>:pipelines/<file>`) records the bare
pack name on the registration, the same value a pack install or rescan records, so a capability
granted to that pack (for example `oauth_session`) applies to the pipeline's nodes. A plain
workspace path such as `.artalized/pipelines/development.yaml` records no pack.

**Schedule.** The request carries no schedule: a pipeline that should run on a timer declares a
pipeline-level `schedule: {cron: "<5-field expression>"}` block in its own YAML, and registering
the pipeline registers that schedule with the server's scheduler. The same holds for a pack install
and for a referenced pack, and every live pipeline's declared schedule is registered again on each
server start. Re-installing a pack replaces a changed `cron` and drops a removed one; retiring a
pipeline or removing its project drops it. A `schedule` field on this message is not read (it was
never documented, was not kept across a restart, and has been removed). A block whose `cron` is not
a valid 5-field expression is refused: the response is the standard error envelope with
`"field": "schedule"`, no registration is created, and a pack install reports it in
`pipeline_errors` while the pack's other pipelines still register. See
[pipeline-schedule.md](pipeline-schedule.md).

The dedicated `type: hitl` node kind has been removed; human-in-the-loop is now a
`interactive: true` flag on a `script` or `agent` node. The server hard-rejects any pipeline whose
YAML still declares a `type: hitl` node at registration, before any further validation runs, with
the standard error envelope: `node '<id>': type: hitl was removed — use type: script +
interactive: true (or type: agent + interactive: true)`. The pipeline does not reach the
registered state.

### pipeline.write registers a new workspace pipeline

`pipeline.write` (the editor's save/copy-into-workspace path) registers the file it just wrote
when all of the following hold, so a copied pipeline appears in `list_pipelines` without a server
restart:

- `pipeline_config` is a plain workspace-relative path, not a `<pack>:<relative>` pack address --
  a pack address is registered only by install-packs reconciliation.
- No live (non-retired) record already names that `pipeline_config` in the workspace. When one
  does, its id is returned and no second record is created.
- The caller is permitted to register under the active registration policy
  (`_resolve_registrant`). A denied caller's write still succeeds -- the file is already on disk
  and `pipeline.write` has its own permission gate -- it is simply not registered.

Registration reuses the same helpers `register_pipeline` does (`_scan_for_registration`,
`registry.register`, `_finalize_registration`), so the cached inputs schema and the DAG snapshot
are populated identically. It never calls `auto_start_if_declared` and never registers a
schedule: a save or copy must not launch a run or start timed runs as a side effect. The
pipeline's declared schedule is registered at the next server start. A malformed `schedule:`
block is reported as a registration error here, like any other registration refusal.

The `pipeline.write_ok` reply carries two additive fields:

```json
{
  "type": "pipeline.write_ok",
  "workspace": "/absolute/path",
  "pipeline_config": ".artalized/pipelines/copied.yaml",
  "pipeline_id": "<uuid or null>",
  "registration_error": "<message, present only when registration was attempted and failed>"
}
```

`pipeline_id` is set whenever a live record -- pre-existing or freshly created -- names the
written `pipeline_config`; it is `null` for a pack address, a denied caller, or a registration
attempt that failed. `registration_error` appears only in that last case, and every existing field
is unchanged.

### pipeline.bindings.copy_targets and pipeline.bindings.copy carry a pack pipeline's bindings

Copying a pack pipeline into a workspace also needs the binding files that pipeline ships, or the
copy has no resolvable `ai_tool` and the engine refuses it at startup. Two messages carry them,
and the UI never assembles binding YAML itself.

`pipeline.bindings.copy_targets` (read) is the probe. Request `{workspace, pipeline_config}`, where
`pipeline_config` is the source pack address (`reference:pipelines/example-inline-prompt.yaml`):

```json
{
  "type": "pipeline.bindings.copy_targets",
  "pipeline_config": "reference:pipelines/example-inline-prompt.yaml",
  "targets": [
    {"profile": "default", "path": ".artalized/bindings/example-inline-prompt.default.binding.yaml", "exists": false}
  ]
}
```

`pipeline.bindings.copy` (write) copies every shipped `<pipeline-id>.<profile>.binding.yaml` from
the pack's own layers byte-for-byte into `.artalized/bindings/`, overwriting unconditionally (the
client owns the confirmation). Reply `{type: "pipeline.bindings.copy_ok", pipeline_config,
written: [path, ...]}`, or `pipeline.bindings.copy_error` on a filesystem failure. A non-pack
`pipeline_config`, or a pack shipping no matching binding, yields empty `targets` / `written` and
creates no `.artalized/bindings/` directory. A target resolving outside the workspace is refused
with `path_outside_workspace`.

### pipeline.validate checks content without writing

`pipeline.validate` runs exactly the checks `pipeline.write` runs before it writes -- YAML
syntax, the JSON-schema check, duplicate `uuid`/`name` values, the `base_session` rules and the
uuid mutation guard -- through one shared function, and writes nothing. A client uses it to
re-run the validation that raised an error after something else changed the file, without a
second write (and so without re-registration or a stub run). It needs only the read capability.

```json
// Request
{ "type": "pipeline.validate", "workspace": "/absolute/path",
  "pipeline_config": ".artalized/pipelines/x.yaml", "yaml": "<candidate content>" }

// Response (acceptable)
{ "type": "pipeline.validate_ok", "workspace": "/absolute/path",
  "pipeline_config": ".artalized/pipelines/x.yaml" }

// Response (rejected -- same message, and optional code/field, as pipeline.write_error)
{ "type": "pipeline.validate_error", "message": "Schema validation failed: ..." }
```

The target is resolved as `pipeline.write` resolves it, so a first-party pack address is refused
with `code: pack_is_first_party`.

`pipeline.write` also refuses a pipeline of a generated pack, and any path inside the generated store, with
`pipeline.write_error` and `code: pack_is_generated`; the message names the generating extension and says to change
its generator inputs, since a generated file's permanent home is the generator input.

### Get HITL draft

```json
// Request
{ "type": "node_run.draft.get", "node_run_id": "<uuid>" }

// Response (draft present)
{
  "type": "node_run.draft",
  "node_run_id": "<uuid>",
  "draft": { "type": "variables|file|json_blob", ...variant fields... }
}

// Response (no draft yet — REQ-SERVER-022 AC-004 empty state)
{ "type": "node_run.draft", "node_run_id": "<uuid>", "draft": null }
```

Authorization gates the response: the request fails with
``{"type":"error","code":"forbidden"}`` unless the caller is the workspace owner or the
session's ``user_sub`` matches the owning project's ``owner_id``. The MCP `write_draft` tool
populates the same row read here — there is no separate "committed output"
store (REQ-SERVER-022 AC-005).

### Scan HITL inputs

```json
// Request
{ "type": "pipeline.scan_hitl", "pipeline_id": "<uuid>" }

// Response
{
  "type": "pipeline.scan_hitl",
  "pipeline_id": "<uuid>",
  "descriptors": [
    {
      "node_id": "<uuid>",
      "input_id": "approval_gate",
      "label": "Approve the validation result?",
      "type": "text|choice",
      "dynamic": false
    }
  ]
}
```

Read-only: the scan does not start the pipeline, create a run, persist state, or invoke any node
script (REQ-PIPELINE-018 AC-004). Repeated calls for the same `pipeline_id` return identical
results when the underlying pipeline config is unchanged. HITL nodes transitively downstream of a
`fan-out` node carry `dynamic: true`; the launcher (REQ-UI-015) pre-supplies values only for
static descriptors (`dynamic: false`). When the registered YAML is missing or unreadable the
response carries an empty `descriptors` list so launchers can still render an empty state.

`pipeline.scan_hitl` is deprecated in favor of `pipeline.scan_inputs` (REQ-SERVER-019): the
server logs a single deprecation warning per session and returns only the `source: hitl` subset
of the unified descriptors, using the `hitl_node` key (not the former `node_id`). Its descriptor
shape is unaffected by the `required`/`default` fields below — those appear only on
`pipeline.scan_inputs`.

### Scan inputs

```json
// Request
{ "type": "pipeline.scan_inputs", "pipeline_id": "<uuid>" }

// Response
{
  "type": "pipeline.scan_inputs",
  "pipeline_id": "<uuid>",
  "descriptors": [
    {
      "input_id": "aws_region",
      "label": "AWS region",
      "type": "text|choice|number|boolean",
      "source": "external|hitl",
      "dynamic": false,
      "required": true,
      "hitl_node": "<alias>",
      "choices": ["..."],
      "default": "<value>"
    }
  ],
  "traits": { "interactive": false }
}
```

Returns one descriptor per pipeline-level input declared in the `inputs:` block (REQ-PIPELINE-035),
covering both `source: external` and `source: hitl` inputs. Read-only with the same semantics as
`scan_hitl` (no run created, no script invoked).

`required` is present on every descriptor (REQ-SERVER-019 AC-008): an `external`-source input with
no declared `default` is `required: true`; `hitl`-source descriptors and `dynamic: true`
descriptors (fan-out descendants) are always `required: false`. `default` is included only when a
default is declared in the pipeline `inputs:` block, carrying the declared value; it is omitted
otherwise. `hitl_node` is present only for `source: hitl` descriptors and `choices` only for
`type: choice` descriptors. Clients (REQ-UI-034 launcher form) use `required`/`default` to enforce
client-side required-field validation and pre-fill defaults before trigger.

#### Pipeline traits

`traits` carries facts the server derives about the pipeline, so a launcher can advise the user
before a run exists — it rides this response precisely because every launcher already makes this
round-trip before triggering.

| Trait | Meaning |
|---|---|
| `interactive` | Some node of the pipeline, or of any pipeline it invokes transitively, declares `interactive: true` |

`interactive` is **derived**, never declared: a separately-declared duplicate would be a second
source of truth that silently drifts from the nodes it describes. An unresolvable or malformed
nested pipeline reference contributes nothing rather than failing the scan.

Traits are re-derived on every `pipeline.scan_inputs` and are never cached. Because the derivation
is transitive, editing a *nested* pipeline changes an *invoking* pipeline's trait without touching
that pipeline's own file or registration, so no cache keyed on the edited file can be invalidated
correctly — the answer always reflects the YAML on disk at the moment of the call. (The
`descriptors` half of this response *is* memoized per registration and invalidated on
`pipeline.write`; its scan walks a single pipeline's node map, so it has no such transitive
dependency.)

Traits are facts, not policy — a client consumes them to inform, never to block. The CLI uses
`interactive` to warn that a `--detach`ed run will pause at a human-input gate, then submits it
unchanged. The set is additive and clients ignore traits they do not recognize, so a client that
sees no `traits` key (or an unfamiliar entry) simply proceeds.

A pipeline definition must **not** declare a run-mode default. Run mode is a caller concern owned
by whoever invokes the pipeline; any such field in the YAML is inert and ignored.

## HITL Get

Retrieves the HITL prompt for the currently-open turn of a node-run. Content is streamed as one or more `hitl.get_chunk` messages; reassemble in `index` order. Each chunk carries `turn_index` — the zero-based position of this prompt within the node-run — so clients can place it in conversation history without an extra round-trip.

```json
// Request
{
  "type": "hitl.get",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>"
}

// Response — first turn (one or more hitl.get_chunk messages)
{
  "type": "hitl.get_chunk",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "index": 0,
  "content": "<chunk text>",
  "turn_index": 0,
  "final": true
}

// Response — second turn of the same node-run
{
  "type": "hitl.get_chunk",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "index": 0,
  "content": "<chunk text>",
  "turn_index": 1,
  "final": true
}
```

Content longer than 1024 bytes is split across multiple chunks. All chunks for a single call share the same `turn_index`. The final chunk has `"final": true`.

Every chunk also carries two supervision fields, added in public API version `1.10.0-alpha`; a client that does not know them ignores them:

| Field | Type | Meaning |
|-------|------|---------|
| `created_at` | string (ISO-8601, UTC) | When the open turn was asked (the turn's HITL item `created_at`). A supervisor measures how long a dialog has waited unanswered as the time since this instant. |
| `reprompt` | boolean | `true` when the engine re-asked this turn after refusing the previous answer to a choice dialog (the content then ends with the "Invalid answer" note); `false` for a first ask. Never absent, never `null`. |

```json
// A turn the engine re-asked after the answer "maybe" was refused (captured from a real server)
{
  "type": "hitl.get_chunk",
  "run_id": "01a2329d-3784-7a19-adb0-4bad5f7c4da4",
  "node_run_id": "01a2329d-40e2-7ca3-8e92-1d135a954ed7",
  "index": 0,
  "content": "Confirm to continue?\n\n(Invalid answer. Please choose one of: yes, no.)",
  "turn_index": 1,
  "final": true,
  "created_at": "2026-12-01T17:18:18.590013+00:00",
  "reprompt": true
}
```

`hitl.get` always returns the prompt for the currently-open turn. Resolved turns are not retrievable; build conversation history from the `turn_index` values observed over the session.

### Conversation history (`hitl.history`)

Request: `{"type": "hitl.history", "run_id": "...", "node_id": "...", "variable_scope": "<run_id>/<invocation_key>/..."}`.
Replays every persisted turn (agent prompt and human reply, ordered by `turn_index`) and the node
run's persisted `output_chunks` for the latest node run of `node_id`, regardless of its status. A
node that never ran yields `node_run_id: null` and empty `turns`.

Each turn is `{"turn_index", "prompt", "response", "created_at", "reprompt"}` (`response` is `null`
while the turn is open), plus the turn's `content_blocks` when it has any (see
[Rich prompt content](#rich-prompt-content-content_blocks)). `created_at` (string, ISO-8601 UTC) is
when the turn was asked and `reprompt` (boolean, never `null`) is `true` when the engine re-asked it
after refusing the previous choice answer; both were added in public API version `1.10.0-alpha`, and
they carry the same values as the turn's `hitl.get_chunk`. A client counting how often a script
dialog refused an answer counts the turns with `reprompt: true`.

An answered turn also carries `answered_by` (since `1.21.0-alpha`): `{"display_name": "<email address or null>",
"is_owner": <bool>, "is_you": <bool>}`. `is_you` is `true` for the caller's own answers, and for the owner also when they
answered with their other sign-in (Google, or on the server's computer). The key is absent on an open turn, on a
turn that was closed without an answer, and on a turn answered before this was recorded.

```json
// Captured from a real server: the answer "maybe" was refused and the question asked again
{
  "type": "hitl.history",
  "run_id": "01a2329d-3784-7a19-adb0-4bad5f7c4da4",
  "node_id": "review",
  "node_run_id": "01a2329d-40e2-7ca3-8e92-1d135a954ed7",
  "turns": [
    {
      "turn_index": 0,
      "prompt": "Confirm to continue?",
      "response": "maybe",
      "created_at": "2026-12-01T17:18:16.539592+00:00",
      "reprompt": false
    },
    {
      "turn_index": 1,
      "prompt": "Confirm to continue?\n\n(Invalid answer. Please choose one of: yes, no.)",
      "response": null,
      "created_at": "2026-12-01T17:18:18.590013+00:00",
      "reprompt": true
    }
  ],
  "output_chunks": []
}
```
A client opening a thread on a node that is already paused takes the open turn's prompt from here
rather than from `hitl.get`, so the `review` block is how it knows the turn is answered with
`hitl.review.decide` (approve/reject) rather than a free-text reply.

`variable_scope` (REQ-UI-113) is optional. Omitted, a node run of the run's own pipeline is preferred
over a colliding node id recorded inside a sub-pipeline. Given, resolution is pinned to exactly that
scope's node run: use a scope from a `pipeline` node's `sub_run_scopes` (see `runs.dag`) so the thread
of a node inside a sub-pipeline resolves its own row, even when the parent has a node of the same id.
A scope that holds no such node run answers `node_run_id: null` with empty `turns`.

### Recommended answer (`recommended`)

A gate may recommend an answer. When the open turn carries one, the final `hitl.get_chunk` (the chunk
with `"final": true`, and only that chunk) gains `recommended: {"value": "<answer>", "reason": "<why>"}`;
`reason` is omitted when the gate gave none, and `recommended` is omitted entirely when the gate
offers no recommendation, so a turn without one produces the chunks it always did. For a choice gate
`value` is one of the offered choices. The field was added in public API version `1.13.0-alpha`; it
adds no verb and changes no capability. `hitl.history` turns do not carry it.

### Rich prompt content (`content_blocks`)

A turn may optionally carry structured prompt content alongside the free-form `content` text: multiple-choice questions, file references, and image attachments. `content_blocks` is an array attached **once**, on the chunk carrying `"final": true` — it is logically atomic, unlike `content` which is split purely for byte-size reasons. A turn with no structured content omits the field entirely; every v1 text-only turn is unaffected.

```json
// Response — final chunk of a turn with structured content
{
  "type": "hitl.get_chunk",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "index": 0,
  "content": "Where would you like to go this weekend?",
  "turn_index": 0,
  "final": true,
  "content_blocks": [
    {
      "type": "choice",
      "options": [
        { "label": "Mountains", "value": "mountains" },
        { "label": "Beach", "value": "beach" }
      ]
    }
  ]
}
```

Each block declares a `type`:

| Type | Shape | Notes |
|------|-------|-------|
| `text` | `{ "type": "text", "text": "<string>" }` | Supplementary text alongside `content`. |
| `choice` | `{ "type": "choice", "options": [{ "label": "<string>", "value": "<string>" }, ...] }` | A labeled option list; `options` entries may also be bare strings, in which case the string is both label and value. An interactive script that writes `"type": "choice"` with a `choices` list and no `choice` block of its own gets this block from the engine, one bare string per choice. |
| `file_ref` | `{ "type": "file_ref", "path": "<workspace-relative path>" }` | Resolved relative to the owning project's workspace, using the same containment rules as the server-side workspace browser (`..` traversal and symlink escapes are refused). |
| `image` | `{ "type": "image", "mime_type": "<string>", "data": "<base64>" }` | Blobs are caller-owned; the server does not store attachments, only validates the encoded size. |
| `review` | `{ "type": "review", "producer_node_id": "<string>", "in_band_output": "<string> \| null", "out_of_band_paths": ["<string>", ...], "in_band": <bool>, "output_schema": {<key>: {<field spec>}} \| null, "decision_form"?: {<form declaration>} }` | Marks the item as a `type: review` node's decision (REQ-PIPELINE-051), resolved via `hitl.review.decide` (see "Review Decision Messages" below), never `hitl.respond.accept`. `in_band_output` is the referenced producer's current in-band output (`null` when it declares none); `out_of_band_paths` is the producer's declared side-effect paths from its `produces:` output contract. `in_band` is `false` when the producer declares no in-band output; `output_schema` is the producer's typed output schema (an agent contract `output` block or a script `outputs:` block, each key `{type, required, values?, pattern?, items?}`) or `null` when it declares none. Both say what an edited approval is validated against (REQ-SERVER-041); a block without them is read as in-band with no typed schema. `decision_form` is present only when the producer declares one (REQ-PIPELINE-129), in the raw declaration shape `{rows, label, context, choice: {key, choices}, text_fields?, pictures?}`: `rows` names the `output_schema` list key holding the decision rows, `label` and `context` the row keys shown as each row's title and supporting text, `choice.key` the row key holding the choice drawn from the closed set `choice.choices`, `text_fields` the row keys editable as text, and `pictures` the row key holding the pictures of the row, a list of `{url, caption, description?}` that a client shows and never edits (`url` is an `http(s)` address, or empty for a picture that cannot be shown); the key is absent otherwise. |

Both `file_ref` and `image` blocks are validated when the server constructs the `hitl.get_chunk` response that carries them — they are server/pipeline-authored prompt content, not client input:

- A `file_ref` block whose `path` does not resolve to an existing file under the workspace returns `{ "type": "error", "code": "artifact_not_found" }` instead of any chunk.
- An `image` block whose decoded payload exceeds the per-block size cap (configurable, default 4 MB — see `ARTALIZED_HITL_IMAGE_MAX_BYTES`) returns `{ "type": "error", "code": "content_block_too_large" }` instead of any chunk.

A validation failure refuses the whole `hitl.get` response; no partial chunks are sent.

## HITL Respond Messages

The multi-turn HITL dialogue uses two distinct top-level message types to distinguish mid-dialogue conversational replies from the finalizing accept (REQ-SERVER-021).

### Mid-dialogue reply (`hitl.respond.message`)

Sends a conversational reply to the agent without unblocking the node. The node remains in `paused` state and can issue further `hitl.request` exchanges. The message is persisted to the single per-node HITL thread (the same conversation the agent reads from) and is queryable after node termination.

```json
// Request
{
  "type": "hitl.respond.message",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "turn_index": 0,
  "response": "<message text>",
  "selected_choice": "<value, optional>"
}

// Response
{
  "type": "hitl.respond.message_ok",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>"
}
```

The node run stays in `hitl_needed` / `paused` — no `node_run_state_changed` broadcast is emitted.

`selected_choice` is optional and additive to `response`: when present, the server checks it against the `value` (or bare string) of every option offered by the open turn's `choice` content block (see "Rich prompt content" above). A match is appended as the trailing line of the persisted reply; a submitted value that does not match any offered option — or a turn that offered no `choice` block at all — returns `{ "type": "error", "code": "invalid_choice" }` and nothing is persisted.

### Finalizing accept (`hitl.respond.accept`)

Commits the agent's pending output and resumes downstream nodes. The HITL item transitions to `resolved` and the node run transitions to `running` — unless the enclosing run is currently `paused` (REQ-SERVER-037 AC-004), in which case the reply is still accepted and the item still resolves, but the node run transitions to `paused` instead: its process is frozen (SIGSTOP) rather than continued, so it makes no progress until `runs.resume`.

```json
// Request
{
  "type": "hitl.respond.accept",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "turn_index": 0,
  "selected_choice": "<value, optional>"
}

// Response
{
  "type": "hitl.respond.accept_ok",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>"
}
```

A `node_run_state_changed` broadcast is emitted to all run subscribers, with `status: "running"` normally or `status: "paused"` when the run is paused (see above). Sending accept when the HITL item is already resolved returns `{ "type": "error", "code": "already_resolved" }`.

`selected_choice` is accepted here too, validated the same way as on `hitl.respond.message` — this lets a client answer a `choice` block in one step, with no preceding `hitl.respond.message` turn. A match becomes (or extends) the finalizing response; a non-matching value returns `{ "type": "error", "code": "invalid_choice" }` and the item is not resolved.

### Error responses

Both `hitl.respond.message` and `hitl.respond.accept` return errors using the standard error envelope (see "Error Format" below). The possible error codes are:

| Code | Condition |
|------|-----------|
| `missing_field` | One of `run_id`, `node_run_id`, or `turn_index` is absent (or, for `hitl.respond.message`, `response` is absent). The `field` key in the envelope names the first missing field. |
| `not_found` | No HITL item exists for the given `run_id` + `node_run_id` combination. |
| `already_resolved` | The HITL item has already been resolved by a prior `hitl.respond.accept`. Neither state nor storage is mutated. |
| `run_ended` | The run of the HITL item has already ended, so nothing would read the answer. Neither state nor storage is mutated. |
| `turn_index_mismatch` | The `turn_index` in the request does not match the open item's `turn_index`. The `field` key is `"turn_index"`. Neither state nor storage is mutated. |
| `invalid_choice` | A submitted `selected_choice` does not match any option offered by the open turn's `choice` content block (or none was offered). The `field` key is `"selected_choice"`. Neither state nor storage is mutated. |

Example error envelope:

```json
{ "type": "error", "message": "<human-readable>", "field": "<field-name-if-missing>", "code": "<code>" }
```

## Review Decision Messages

A `type: review` pipeline node (REQ-PIPELINE-051) pauses for a human approve/reject decision on a referenced producer node's in-band output and/or its declared out-of-band side-effects. It reuses the same `hitl_items` lifecycle as the messages above, but is a structurally distinct decision surface: `hitl.review.decide` carries a closed `approved` / `rejected` enum rather than freeform reply text, and is never presented as the same action as answering an agent's `human_input` question.

The pending item is tagged with a `review` content block (see "Rich prompt content" above) carrying `producer_node_id`, `in_band_output`, and `out_of_band_paths` — the data the review surface renders.

### Decide (`hitl.review.decide`)

```json
// Request
{
  "type": "hitl.review.decide",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "decision": "approved",
  "feedback": "<text, required when decision is 'rejected'>",
  "edited_output": "<optional, only with decision 'approved'>"
}

// Response
{
  "type": "hitl.review.decide_ok",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "decision": "approved"
}
```

`decision` must be `"approved"` or `"rejected"`. `feedback` is required (a non-empty string) when `decision` is `"rejected"` — it becomes the input the engine injects into the reviewed producer node's re-run (AC-004); it is optional and ignored when `decision` is `"approved"`.

`edited_output` (REQ-SERVER-041) turns an approval into an edited approval: the reviewer's own output passes downstream at once, the run continues, and the producer is not run again. When the producer declares a typed output schema (the review block's `output_schema`), `edited_output` is a `{key: value}` object validated against that schema with the rules the engine applies on node exit (every required key present, no undeclared key, each value of its declared type, enum value or pattern). When the producer declares no typed schema, `edited_output` is a string replacing its in-band output. A refused edit leaves the HITL item unresolved and the review node `hitl_needed`, so the reviewer can send a corrected decision.

The HITL item resolves with `response` set to the JSON envelope `{"decision": "...", "feedback": "..." | null}` (byte-for-byte this shape for a plain approval and for a rejection), which the pipeline engine's own poll loop reads back to decide whether to route the review node's output downstream (`approved`) or re-invoke the producer node with the feedback and re-open a fresh review turn (`rejected`). An edited approval adds four keys to that envelope: `"edited": true`, `"original_output"` (the producer's in-band output as the review block carried it), `"edited_output"` (the reviewer's edit) and `"deciding_identity"` (`{"kind": "user" | "addon", "id": "<user subject or add-on identity>"}`, taken from the deciding connection). The review node's `node_runs` row then records the edited output as its `output` and an `output_detail` of `{"kind": "review_edited_approval", "original_output": ..., "edited_output": ..., "deciding_identity": ...}`; a typed edit also replaces the producer's stored typed outputs, so a downstream `${nodes.<producer>.<key>}` reads the edit. `node_history.get` returns that `output_detail` on the review row, which tells an edited approval (this kind) from a plain approval (no `output_detail`) and from a rejection (an `output_detail` of kind `review_reject_rerun` on the producer's retry row). A `node_run_state_changed` broadcast is emitted to all run subscribers, same as `hitl.respond.accept` — `status: "running"` normally, or `status: "paused"` (node frozen with SIGSTOP, no `runs.pause`/`runs.resume` guard rejects the decision itself) when the enclosing run is paused (REQ-SERVER-037 AC-004).

This call requires no attached UI session (REQ-PIPELINE-051 AC-005) — any authenticated connection, first-party or add-on, may drive it, subject to the same multi-user write gating as every other agent-thread write action.

### Error responses

`hitl.review.decide` returns errors using the standard error envelope. The possible error codes are:

| Code | Condition |
|------|-----------|
| `missing_field` | `run_id` or `node_run_id` is absent, or `feedback` is absent/blank while `decision` is `"rejected"`. The `field` key names the missing field. |
| `invalid_field` | `decision` is present but not `"approved"` or `"rejected"` (`field` is `"decision"`), or `edited_output` is sent with `decision: "rejected"` or to a producer that declares no in-band output (`field` is `"edited_output"`). |
| `invalid_edited_output` | `edited_output` fails validation against the producer's output schema, or has the wrong shape (an object for a typed producer, a string otherwise). `field` names the failing key, e.g. `"edited_output.score"`, or `"edited_output"` for a wrong shape. For a review block carrying a `decision_form`, an edit that breaks the form is refused too, with `field` `"edited_output.<rows>[<i>].<key>"` (e.g. `"edited_output.rows[1].decision"`; `"edited_output.<rows>"` for a changed row count): a row added, removed or reordered, a label, context or picture changed, a choice outside the set, or a text field that is not a string. The HITL item stays unresolved. |
| `not_found` | No HITL item exists for the given `run_id` + `node_run_id` combination. |
| `already_resolved` | The HITL item has already been resolved. Neither state nor storage is mutated. |
| `run_ended` | The run of the HITL item has already ended. Neither state nor storage is mutated. |
| `not_a_review_item` | The resolved HITL item exists but carries no `review` content block — it is a plain agent-dialogue turn and must be resolved via `hitl.respond.accept` instead. |

## Project Messages

### List projects

```json
// Request
{ "type": "list_projects" }

// Response
{
  "type": "projects_list",
  "projects": [
    {
      "id": "<uuid>",
      "name": "<string>",
      "workspace_path": "/absolute/path",
      "ignore_mode": "tracked|local-exclude|external",
      "created_at": "<ISO-8601>",
      "updated_at": "<ISO-8601>",
      "status": "idle|pipeline running|orphaned",
      "home": false,
      "can_modify": true
    }
  ]
}
```

`can_modify` says whether this caller may rename or remove the project: `true` for the workspace owner,
however they signed in, and always `false` for the home project and for an add-on. `owner_id` records which account
registered the project, so do not compare it with your own `user_id` to decide this.

Project status is derived at query time: `orphaned` if the workspace path does not exist on
disk, `pipeline running` if any pipeline with a matching `workspace_path` is in `running`
state, `idle` otherwise. The home project is the one exception to `orphaned`: its workspace is
created on first use, so it reports `idle` until then.

#### Home project

See [The home project](home-project.md) for what it is for and how the CLI uses it.

Every entry carries a boolean `home`, `true` only for the home project: the server's fixed
registration for pipelines that belong to no other project. It is named `home`, registered when the
server starts, and its workspace is `~/.artalized/home/workspace/` (a dedicated directory below the
operator's home, never the home directory itself). The directory is created on first use,
through the same git-init and base-deploy path `add_project` uses for a new workspace: the first
`install_packs` into the home project, or the first `trigger_pipeline` of a pipeline registered under
it. A run in the home project is triggered like any other, with no `invocation_context` (it carries no
working directory), and its nodes are sandboxed to the home workspace alone.

The home project cannot be renamed or removed (`home_project_immutable`, see below). A client
reads `home` to decide whether to offer those actions; a server that predates the field omits it,
which reads as `false`.

#### Per-project visibility allowlist

`projects` includes only the projects the caller may see. A project with no rows in the
`allowlist_entries` store (managed by `allowlist_add` / `allowlist_remove` / `list_allowlist`) is
open to every authenticated client — the backward-compatible default. A project with at least one
entry is restricted to the emails present; a caller not on the list finds it simply absent from
`projects`, rather than the request failing.

The same allowlist gates `list_pipelines`, `trigger_pipeline`, and project-scoped
`runs.subscribe` — see each verb's own section above/below. Identity is keyed on the
authenticated session's email, matching the write-permission gate (`allowlist_set_access`
`read-write` entries) that governs authoring in the agent thread.

### Add project

```json
// Request
{
  "type": "add_project",
  "name": "<string>",
  "workspace_path": "/absolute/path",
  "packs": ["reference"],
  "ignore_mode": "tracked|local-exclude|external",
  "config_root": "/absolute/path"
}

// Response
{
  "type": "project_added",
  "id": "<uuid>",
  "name": "<string>",
  "workspace_path": "/absolute/path",
  "home": false,
  "branch": "init|register",
  "ignore_mode": "tracked|local-exclude|external",
  "warnings": [],
  "packs_installed": ["reference"],
  "pipelines_registered": 22,
  "pipeline_errors": [],
  "pipeline_readiness": []
}
```

A workspace that would expose the operator's home is refused before anything else runs (no
collision check, deploy or config-root binding): the operator's home directory, `/`, and any
ancestor of the home directory, in any spelling that resolves to them (symlink, trailing slash).
Descendants of home are accepted. The reply is
`{"type": "error", "code": "workspace_refused", "field": "workspace_path", "message": "..."}`, the
message naming the path and the reason. A project already registered at such a path is left as
it is: only registration checks.

The `artalized` CLI is a caller of this message: `artalized project add` and the `ai` first-use
flow send it with an absolute `config_root` under `~/.artalized/projects/<slug>-<hash>/` (and
`packs` set to the pack the resolved pipeline reference names, or empty), so the repository itself
is not written. See
[Registering a repository from the CLI](configuration.md#registering-a-repository-from-the-cli).

`packs` is optional. Packs declared in the workspace's `.artalized/dependencies.json` are
installed after the named selection, and `packs_installed` reports both.

**Authored-only `.artalized/`.** A repository that authors its own pack under
`.artalized/packs/<pack>/` and has none of the generated files (`VERSION`,
`schemas/pipeline.schema.json`, `scripts/check-version.sh`) is a never-deployed workspace, not a
corrupt one: `add_project` takes the `init` branch, writes the generated files itself and leaves
the authored `packs/` content untouched, so no separate deploy step is needed. A `.artalized/`
holding some but not all of the generated files is still refused with `invalid_config` and
`kind: "corrupt"`.

**Authored packs.** `add_project` also registers every pipeline of every pack the repository
authors under `.artalized/packs/`, without the operator naming the pack in `packs`. Each
registration carries its pack name. Authored packs are not installed, so they do not appear in
`packs_installed`; they do count toward `pipelines_registered`. Only the default in-repo config
root is scanned: a project registered with an external `config_root` does not see packs authored
in its repository.

Installing a pack registers the pipelines it ships — see *Install packs* below for the
registration and failure-reporting semantics, which are identical on both paths.

`ignore_mode` is optional and defaults to `tracked`, which writes nothing. `local-exclude`
adds `.artalized/` to the repository-local `info/exclude` file (resolved through git, so it is
correct in worktrees), idempotently and without touching `.gitignore` or any tracked file. Any
other value, including a non-string, is refused before the workspace is touched with
`{"type": "error", "code": "invalid_ignore_mode", "field": "ignore_mode", "message": "..."}`.

`config_root` is optional: an absolute path outside the workspace that holds the project's
configuration instead of `<workspace>/.artalized` (see
[Config root](configuration.md#config-root-config_root)). The reply and every `projects_list`
entry carry the effective root, the default path when none was given. Supplying one defaults
`ignore_mode` to `external`; `external` and an external root must appear together
(refused with `ignore_mode_external_required` or `ignore_mode_external_requires_external_root`,
`"field": "ignore_mode"`). The following refusals are raised before anything is written, with
`"field": "config_root"` and one of `invalid_config_root` (not a string),
`config_root_not_absolute`, `config_root_inside_workspace`, `config_root_is_file` or
`config_root_in_use` (overlaps another registration's root).

The mode is set once at registration and never switched: no verb changes it, and `rename_project`
carries it unchanged. Projects registered before the field existed read as `tracked`.

`warnings` is always present, a list of strings. When `local-exclude` is requested and git already
tracks files under `.artalized/`, it holds one entry saying so: an exclude entry has no effect on
tracked files, and the entry names `git rm -r --cached .artalized` to untrack them. Registration
still succeeds.

Scope: the mode covers `.artalized/` only. Files a pack deploys elsewhere, such as `.claude/`, are not excluded.

### Rename project

```json
// Request
{
  "type": "rename_project",
  "project_id": "<uuid>",
  "name": "<string>"
}

// Response
{
  "type": "project_renamed",
  "id": "<uuid>",
  "name": "<string>",
  "workspace_path": "/absolute/path",
  "owner_id": "<string|null>",
  "ignore_mode": "tracked|local-exclude|external",
  "created_at": "<ISO-8601>",
  "updated_at": "<ISO-8601>",
  "status": "idle|pipeline running|orphaned",
  "home": false,
  "can_modify": true
}
```

Renames an existing project's display name. `id`, `workspace_path`, `created_at`, `owner_id`, and `ignore_mode`
are unchanged; only `name` and `updated_at` change. Registered pipelines, installed packs,
in-flight runs, and allowlist entries stay associated with the project — they key on
`project.id` / `workspace_path`, never on `name`.

**Owner-only.** Refused with `{"code": "not_authorized"}` for a caller that is not the workspace
owner — the same gate that guards `allowlist_add` and the other owner-only mutations, not the
registration-policy gate that guards `add_project`/`install_packs` (renaming an existing project
registers nothing new).

A name already held by a different project (`projects.name` is `NOT NULL UNIQUE`) is rejected with
a field-level error naming the conflict:

```json
{ "type": "error", "message": "Project name already exists: 'taken'", "field": "name" }
```

An unknown `project_id` is rejected with `{"code": "not_found", "field": "project_id"}`.

The home project cannot be renamed: the request is refused with
`{"type": "error", "code": "home_project_immutable", "field": "project_id", "message": "The home project cannot be renamed"}`
and the project is unchanged.

### Remove project

```json
// Request
{
  "type": "remove_project",
  "project_id": "<uuid>"
}

// Response
{
  "type": "project_removed",
  "id": "<uuid>",
  "name": "<string>",
  "workspace_path": "/absolute/path",
  "pipelines_removed": 3,
  "allowlist_entries_removed": 1
}
```

Deregisters a project from Artalized. The project row is deleted together with the rows that
depend on it: its `allowlist_entries`, and every pipeline registered against its workspace path
(with the `hitl_items` and `node_messages` those pipelines own, which carry a foreign key to
them). The response reports what was cleared rather than a bare success, so a client can state
the outcome.

**Deregistration only.** The workspace directory and its contents on disk are never touched, and
run history (`runs`, `node_runs`) is left in place — those rows are audit state, and removing a
project revokes reach, not the record of what already happened.

**Owner-only.** Refused with `{"code": "not_authorized"}` for a caller that is not the workspace
owner — the same gate that guards `rename_project`, and `remove_project` sits in
`OWNER_ONLY_VERBS`, so no add-on grant can unlock it.

Removal is refused while any run in the project is still in flight (`pending`, `running`, or
`paused`), with a message naming the blocking run(s):

```json
{
  "type": "error",
  "code": "runs_in_flight",
  "message": "Project has 1 non-terminal run: run-abc (running). Wait for them to finish or cancel them before removing the project.",
  "field": "project_id",
  "runs": [{"id": "run-abc", "pipeline_id": "<uuid>", "status": "running"}]
}
```

An unknown `project_id` is rejected with `{"code": "not_found", "field": "project_id"}`.

The home project cannot be removed: the request is refused, before the in-flight-runs check, with
`{"type": "error", "code": "home_project_immutable", "field": "project_id", "message": "The home project cannot be removed"}`
and the project, its pipelines and its schedules are unchanged.

### Install packs

Installs packs into a project that already exists. `add_project` installs the packs a project
starts with; this verb is how a pack is added to, or upgraded in, an existing project.

```json
// Request
{
  "type": "install_packs",
  "project_id": "<uuid>",
  "packs": ["reference"]
}

// Response
{
  "type": "packs_installed",
  "project_id": "<uuid>",
  "packs_installed": ["reference"],
  "pipelines_registered": 22,
  "pipeline_errors": [
    { "pack": "reference", "pipeline": "broken.yaml", "reason": "<validation message>" }
  ],
  "pipeline_readiness": [
    { "pack": "reference", "pipeline": "ready-one", "ready": true, "issues": [] },
    {
      "pack": "reference",
      "pipeline": "refused-one",
      "ready": false,
      "issues": [
        { "reason": "<why a run would be refused>", "remedy": "<the fix action>" }
      ]
    }
  ]
}
```

Installing a pack registers every pipeline it ships, so a pack is usable without the operator
knowing its file layout. Registration applies the same validation, inputs-schema caching, DAG
snapshotting and auto-start as `register_pipeline`, with one difference: a pipeline file that
cannot be read or parsed is a failure here, whereas `register_pipeline` tolerates it to preserve
the register-then-author flow.

**Rescanning an authored pack.** Naming a pack the workspace authors under `.artalized/packs/` in
`packs` installs nothing -- there is no source to install it from -- and reconciles its
pipelines: it registers the pipelines the pack has gained and retires the ones it has dropped,
exactly as described below. The pack is reported in `packs_installed`. This is the rescan for an
authored pack; the server does not rescan authored packs on its own after registration.

Because both install verbs create pipeline records, they are gated by the same **registration
policy** as `register_pipeline`. A caller the policy forbids is refused with
`{"code": "not_authorized"}` before any pack reaches the workspace, so the request leaves neither
a project row nor a deployed pack behind.

`packs_installed` reports each pack exactly once, even when the pack is both named explicitly in
`packs` and already declared in the workspace's `.artalized/dependencies.json`: the explicit
selection and the declared-dependency pass are deduplicated by name before the response is built,
and `pipelines_registered` is the number of pipelines the call actually registered across every
pack it touched, not a per-pass sum.

A pipeline that fails validation is reported in `pipeline_errors` naming the pack, the pipeline
and the reason. The pack's remaining pipelines still register — one unusable pipeline never
blocks the rest.

`pipeline_readiness` (REQ-PLATFORM-075) answers a different question: for every pipeline each
installed pack ships, would a run of it start? Each entry is produced by the engine's own startup
validator -- the one a run calls -- so a pipeline reported `ready: true` cannot later be refused
at startup for a reason the validator checks. `pack` is the pack name, `pipeline` the pipeline
file's stem, `ready` a boolean, and `issues` one `{reason, remedy}` object per refusal (empty when
ready). The `remedy` is the same fix action a refused run's `validation_errors` carries, so the
install reply, the run monitor and the Packs screen show the same text. A pipeline listed here
as not ready is still registered; the readiness only says it would be refused until fixed.
`add_project` (`project_added`) and `install_third_party_pack` (`packs_installed`) carry the same
field, and `add_project` also covers the operator's personal packs.

`pack_permissions` on the same three replies holds one `{pack, permissions, usable}` object per
installed pack, with the fields of [`list_installed_packs`](#list-installed-packs), so that a client
can ask the owner right away for what the pack still needs.

Re-installing a pack reconciles its registrations with what the new version ships. A pipeline
present in both versions keeps its registration, and therefore its id, run history and DAG
snapshot; its schedule is re-read from the pipeline YAML, so a changed `cron` replaces the old one
and a removed `schedule:` block drops it. A pipeline the new version drops leaves the pipeline list, and stops being
triggerable and scheduled; its record is retained rather than deleted, so it reclaims the same
id if a later version ships it again. Reconciliation is scoped to the pack being installed:
other packs' pipelines, and pipelines registered outside any pack, are untouched.

Reconciliation acts on every registration row, not on every distinct config path. Since
`register_pipeline` is not idempotent, one pack config can back several registrations; the oldest
live one keeps the config's identity and the rest are retired, so a config the pack drops leaves
the pipeline list completely and a config it keeps has exactly one live registration afterward.

### Pack readiness

Reports, for a project's packs, whether each pipeline would start. It is the read form of the
`pipeline_readiness` field that `add_project`, `install_packs` and `install_third_party_pack`
return, so a client can show it after a reload rather than only in the reply to an install.

```json
// Request
{
  "type": "packs.readiness",
  "project_id": "<uuid>",
  "pack": "reference"
}

// Response
{
  "type": "pack_readiness",
  "project_id": "<uuid>",
  "pipeline_readiness": [
    { "pack": "reference", "pipeline": "ready-one", "ready": true, "issues": [] },
    {
      "pack": "reference",
      "pipeline": "refused-one",
      "ready": false,
      "issues": [
        { "reason": "<why a run would be refused>", "remedy": "<the fix action>" }
      ]
    }
  ]
}
```

`pack` is optional: omitted, the reply covers every pack the project resolves, installed or
platform-resolved. An unknown `pack` is refused with
`{"type": "error", "field": "pack", "message": "Unknown pack: <name>"}`, and a missing or unknown
`project_id` with a `project_id` field error. The verb is a public read, classified like
`list_installed_packs`, and scoped to the project. Validation runs on every call and is not
cached, so it reflects the pack files as they are now.

### Install third-party pack

```json
// Request
{
  "type": "install_third_party_pack",
  "project_id": "<uuid>",
  "name": "branch-ops",
  "origin": "https://example.com/branch-ops-1.0.0.tar.gz",
  "sha256": "<64-hex digest>",
  "publisher": "acme",
  "signature": "<base64 Ed25519 signature>"
}

// Response
{
  "type": "packs_installed",
  "project_id": "<uuid>",
  "packs_installed": ["branch-ops"],
  "pipelines_registered": 3,
  "pipeline_errors": [],
  "pipeline_readiness": []
}
```

Declares a third-party pack's origin in `.artalized/dependencies.json` and installs it, in one
call. Supply either `origin` + `sha256` (an HTTPS artifact) or `git` + `ref` (a git repository
pinned to a full commit SHA) -- exactly one of the two.

`publisher` and `signature` (REQ-SECURITY-005) are optional and must both be present or both
absent; supplying only one is refused with a field-level error before anything is written. When
present, they are written into the declaration alongside the origin, exactly as a pack declared by
hand in `dependencies.json` would carry them. Deep verification -- does the signature actually
verify against a publisher this workspace trusts -- is the engine's job at install time, not this
request's: a signature that fails verification is refused with the engine's own reason, naming the
pack, the publisher (or `"unknown"`), and why, and the speculative declaration is rolled back via
the same `remove_required_pack_entry` path any other install failure takes.

### List installed packs

```json
// Request
{
  "type": "list_installed_packs",
  "workspace": "/absolute/path"
}

// Response
{
  "type": "installed_packs_list",
  "packs": [
    {
      "name": "reference",
      "version": "0.1.0",
      "description": "One minimal pipeline per node construct, run on scripted mock workflows.",
      "supported_artalized_version": ">=0.1.0, <1.0.0",
      "vendored": false,
      "signature": {"status": "first_party"},
      "provenance": "first_party",
      "pipelines_shipped": 5,
      "pipelines_registered": 5,
      "state": "installed"
    },
    {
      "name": "branch-ops",
      "version": "0.2.0",
      "signature": {"status": "verified", "publisher_id": "acme", "publisher_name": "Acme"},
      "provenance": "fetched",
      "pipelines_shipped": 1,
      "pipelines_registered": 0,
      "state": "unregistered",
      "permissions": [{"capability": "oauth_session", "granted": false}],
      "usable": false
    },
    {
      "name": "commit-style",
      "signature": {"status": "unsigned"},
      "provenance": "personal",
      "pipelines_shipped": 1,
      "pipelines_registered": 1,
      "state": "installed"
    }
  ]
}
```

A generated pack is listed with `signature: {"status": "unsigned"}` -- its bytes were produced on this machine, so no publisher
vouches for them and the generating extension's own signature is not inherited. Listing generates the current key when it is
absent, so a generated pack and its pipelines are visible before any run; when the key differs from the one last reconciled for
the workspace, the listing also reconciles the pack's registrations (pipelines added, retired, schedules and DAG snapshots
refreshed) without starting a run.

Lists every pack the workspace can use — packs installed into it (`.artalized/packs/`,
`.artalized/packs-fetched/`) plus the first-party packs the running platform ships and the
workspace resolves without installing anything (REQ-PLATFORM-031), plus the packs of the operator's
personal pack source, which every registered project resolves the same way (REQ-PACK-022). This is
the single payload the
client derives both a pack's rendered state and the bundled-install picker's offer list from, so
its fields are a contract worth stating in full:

| Field | Type | Meaning |
| --- | --- | --- |
| `name` | string | Pack name |
| `version` | string, optional | The pack's own revision, when its manifest declares one |
| `supported_artalized_version` | string, optional | Platform version range the pack runs on, when declared |
| `description` | string, optional | One line saying what the pack is for, taken from the manifest's `description` when it declares a non-empty one; omitted otherwise. Every first-party pack declares one. A client shows it and may search it; a pack without one is searched by name only |
| `vendored` | boolean, optional | `true` when the workspace took ownership of a fetched pack (REQ-PLATFORM-037 AC-004); omitted when `false` |
| `signature` | object | Publisher signature status (REQ-SECURITY-005 AC-004): `{"status": "verified", "publisher_id": ..., "publisher_name": ...}` for a fetched pack with a recorded publisher; `{"status": "unsigned"}` for a fetched pack without one and for every authored/vendored pack; `{"status": "first_party"}` for a pack resolved from the platform install -- a display state, not a signature claim |
| `provenance` | `"authored"` \| `"referenced"` \| `"fetched"` \| `"generated"` \| `"personal"` \| `"first_party"` | The layer the pack resolves in for this workspace (REQ-PACK-022). A workspace pack that shadows a personal or first-party pack reports its own layer, not the hidden one's. `"generated"` is a pack a declared extension produces from the workspace's own inputs (REQ-PLATFORM-077) |
| `generated_by` | string, `generated` packs only | Name of the extension whose generator produces the pack |
| `generation_key` | string or `null`, `generated` packs only | The content key of the pack's current generation; `null` when generation failed |
| `generation_error` | string or `null`, `generated` packs only | The generator's reason, naming the extension, when the current generation failed; `null` otherwise. A failing generator never raises through the listing and never hides another pack's entry |
| `pipelines_shipped` | integer | Pipelines the pack's resolved `pipelines/` directory currently holds |
| `pipelines_registered` | integer | Live (non-retired) registrations under `<pack>:pipelines/` for this workspace |
| `permissions` | list | What the steps of the pack ask the owner for, each `{"capability", "granted"}`; empty for packs of the platform and of the project itself |
| `usable` | boolean | `false` while a pack from others lacks one of its `permissions`: no pipeline of it starts |
| `state` | `"installed"` \| `"unregistered"` | Derived: `"unregistered"` iff `pipelines_shipped > 0 and pipelines_registered == 0`; `"installed"` otherwise |

Byte installation and pipeline registration are distinct concerns: a first-party pack needs no
install of its bytes at all, yet its pipelines still need to be registered before they can run.
Conflating the two previously made a resolvable-but-unregistered first-party pack read as plainly
installed, with no way to tell the two states apart — `state` exists to make that distinction
explicit rather than implicit in a pipeline count a caller has to interpret itself. A pack shipping
no pipelines at all (a contract- or node-only pack) still contributes usable material with zero
pipelines registered, so it stays `"installed"` rather than reading as broken.

`state` is derived at read time from `pipelines_shipped` and `pipelines_registered`, not stored;
a client should treat it as informational rather than re-deriving the rule itself, since the exact
threshold is server-owned. Register an unregistered pack's pipelines with *Install packs* above
(same pack name, no version change needed) — see also `artalized pack register` in
[doc/configuration.md](configuration.md), the headless CLI route to the same outcome.

A client that separates a project's packs into two lists reads `state` as the partition: `"installed"`
is the packs the project has in use (at least one pipeline registered, or a held pack that ships none),
and `"unregistered"` is the packs it can register. Packs the platform ships that this listing does not
mention at all are the bundled packs *List available packs* reports.

### List available packs

```json
// Request
{ "type": "list_available_packs" }

// Response
{
  "type": "available_packs_list",
  "packs": [
    {
      "name": "noop",
      "version": "0.1.0",
      "supported_artalized_version": ">=0.1.0, <0.2.0",
      "description": "The smallest end-to-end pipeline the platform ships."
    }
  ]
}
```

Lists the packs the running platform ships, sorted by name, whether or not a given project has registered
them. Each entry carries `name` plus `version`, `supported_artalized_version` and `description` only when
the pack's manifest declares them. Capability `read`, stability `public`.

### Register and deploy a pack from a git checkout

A pack a project declares from a git checkout (`checkout` in `dependencies.json`) is updated by moving
the checkout and registering it again. Three owner-only, internal verbs do that without a hand edit
(REQ-CLI-038). Registration walks every pipeline the pack ships and can outlast any client timeout, so
the server acknowledges first and registers in the background.

```json
// register_pack request: re-register packs, pinning each checkout pack to its HEAD
{ "type": "register_pack", "project_id": "<uuid>", "packs": ["acme-ops"], "expected_ref": "<sha>" }

// deploy_pack request: move the declared checkout to a commit, then register and pin
{ "type": "deploy_pack", "project_id": "<uuid>", "pack": "acme-ops", "ref": "<sha>" }

// reply to either, at once
{ "type": "pack_registration_accepted", "registration_id": "<id>", "project_id": "<uuid>" }

// pack_registration_status request, by the registration id, readable after the client left
{ "type": "pack_registration_status", "registration_id": "<id>" }

// reply
{
  "type": "pack_registration_status",
  "registration_id": "<id>",
  "state": "running | succeeded | failed",
  "pipelines": ["acme-ops:lifecycle.yaml"],
  "pipelines_registered": 1,
  "pipeline_errors": [],
  "error": null,
  "pinned": [{ "pack": "acme-ops", "previous": "<sha>", "ref": "<sha>" }],
  "moved": { "previous": "<sha>", "new": "<sha>" }
}
```

`pipelines` grows as each pipeline registers. `moved` is set by `deploy_pack` only. When a pack declared
from a checkout registers without a pipeline error, its `ref` in the project's `dependencies.json` is set
to the checkout's HEAD: the file is written beside itself and renamed over the original, the previous
file stays as `dependencies.json.bak-<previous ref>`, and every other entry and field is unchanged, so
the server's `tested against` notice names the new commit. A failed registration pins nothing and leaves
the file byte-identical (pipelines that did register before a sibling failed stay registered, as for
`install_packs`).

`register_pack` refuses, with `code: "checkout_mismatch"` and before registering anything, a checkout
with uncommitted changes to tracked files, and (with `expected_ref`) a checkout whose HEAD is not that
commit; the message names the pinned ref, the expected commit and the actual one, and the git command
that fixes it. `expected_ref` asserts and never moves the checkout. `deploy_pack` refuses with
`code: "runs_active"`, naming the runs, while any run of the project is pending, running or paused,
because the server reads pack YAML live from the checkout, so moving it under a running pipeline would
change that run's inputs. Both verbs refuse with `code: "registration_running"`, naming the running
registration's id, while a registration of the same project and pack has not finished (a registration of
every pack overlaps each one), and leave the checkout where it is. `deploy_pack` then refuses a dirty
checkout, moves the checkout detached to `ref`, and registers. Neither verb commits or pushes in the
workspace repository: recording the new ref in the repository-tracked `.artalized/dependencies.json` is a
separate reviewed pin pull request, because it is a change to the repository's history that the platform
does not write on the owner's behalf.

### Remove pack

```json
// Request
{ "type": "remove_pack", "project_id": "<uuid>", "pack": "reference" }

// Response
{ "type": "pack_removed", "project_id": "<uuid>", "pack": "reference" }

// Errors carry a `code`: `pack_not_installed` (the project holds no such pack and the platform ships
// none of that name), `invalid_pack_name`, `not_authorized`
{ "type": "error", "code": "pack_not_installed", "message": "Pack 'x' is not installed in this project.", "field": "pack" }
```

Removing a pack retires -- never deletes -- every pipeline the project registered from it and stops their
schedules, so the pipelines leave the project's pipeline list while their records, ids and run history
survive. Installing the pack again restores the same pipeline ids. A registered pipeline never blocks
removal: the reply is never `pack_in_use`.

What happens to the pack itself depends on where it comes from:

- **A pack the project installed from a third-party origin** (or authored in the workspace) is deleted from
  the project and its `dependencies.json` entry is dropped. It appears in neither `list_installed_packs`
  nor `list_available_packs` afterward; installing it again is *Install third-party pack*.
- **A first-party pack** resolves from the platform and has no project copy, so nothing on disk is deleted
  and the reply is never `pack_is_first_party`. The pack goes on resolving, and `list_installed_packs`
  now reports it `state: "unregistered"` (or leaves it `installed` when it ships no pipelines, since
  there was nothing to retire).

A removal that retires pipelines also regenerates the project's agent skill, as an install does. Owner-only: no
capability grant unlocks it. Stability `internal`.

## Worktree occupancy (`worktrees.list`)

Reports which git worktrees of a project are currently held by a run, so a client can show
"this worktree is busy" without inspecting git state.

```json
// Request
{ "type": "worktrees.list", "project_id": "<uuid>" }

// Response — sorted by worktree_path; an empty list means no worktree is held
{
  "type": "worktrees_list",
  "project_id": "<uuid>",
  "worktrees": [
    {
      "worktree_path": "<abs path>",
      "run_id": "<uuid>",
      "pipeline_id": "<uuid>",
      "pipeline_name": "<pipeline config name>",
      "acquired_at": "<ISO8601>"
    }
  ]
}

// Missing project_id
{ "type": "error", "message": "Missing required field: project_id", "field": "project_id" }
```

Capability `read`, scope `project_id`, stability `public`. A project the caller cannot see is
refused with `not_authorized`, as for the other project-scoped verbs.

Occupancy is derived only from the execution lock the server holds for the duration of a run
(keyed by the run's execution worktree). A lock whose owning run is no longer `running` or
`paused` is stale and is never listed; dirty or checked-out git state alone never marks a
worktree held. The pipeline and project are resolved by joining the owning run, not stored on
the lock.

A run whose execution worktree is held by another active run fails with `failure_kind:
"worktree_locked"` (see *Run failure fields*); `trigger_pipeline` pre-checks and returns the
`worktree_locked` error shown there. A pipeline that declares `worktree_lock: false` under `pipeline:`
takes no lock and its trigger is never refused by one; the first-party `artalized:pipeline-supervisor`
declares it so the target run it launches from the same worktree is not refused. A run of a pipeline
whose start node declares a [`concurrency_key`](nodes/start.md#concurrency-key) takes no lock either,
on launch, continuation and retry, and is never refused with `worktree_locked`: its key is its
exclusion (see [Concurrency key refusal](#concurrency-key-refusal)).

## Lines of work (`lines.list`)

Groups a project's runs into lines of work: one line per piece of work a pack declares it
tracks across its stage pipelines (for example, one requirement moving through plan, implement
and review). The grouping is read from the pack's `line_of_work` manifest declaration and the
persisted run facts; no pack code runs. Every run is in exactly one line.

```json
// Request
{ "type": "lines.list", "project_id": "<uuid>" }

// Response -- most recently active line first
{
  "type": "lines_list",
  "project_id": "<uuid>",
  "lines": [
    {
      "line_id": "<pack>:<key>",       // "run:<run_id>" for a single-run line
      "key": "<key>|null",             // resolved line key; null for a single-run line
      "pack": "<pack name>|null",
      "stages": ["<stage>", "..."],    // declared stage order; [] for a single-run line
      "current_stage": "<stage>|null", // stage of the line's most recent run
      "state": "running|waiting_on_human|failed|idle|done",
      "idle_since": "<ISO8601>|null",  // last_activity when state is idle
      "last_activity": "<ISO8601>|null",
      "worktree": "<abs path>|null",   // from the most recent run's invocation context
      "runs": [
        {
          "run_id": "<uuid>", "pipeline_id": "<uuid>", "run_number": 1,
          "status": "<run status>", "stage": "<stage>|null",
          "start_timestamp": "<ISO8601>", "end_timestamp": "<ISO8601>|null"
        }
      ],
      "edges": [
        { "to": "<pack>:<key>", "key": "<key>", "has_runs": true }
      ]
    }
  ]
}

// Missing project_id
{ "type": "error", "message": "Missing required field: project_id", "field": "project_id" }
```

Capability `read`, scope `project_id`, stability `public`. A project the caller cannot see is
refused with `not_authorized`.

`state` precedence: `waiting_on_human` when any member run has an open human interaction;
otherwise `running` when any member run is pending, running or paused; otherwise `failed` when
the most recent run failed; otherwise `done` when the most recent run completed in the pack's
last declared stage (any completed run for a single-run line); otherwise `idle`. The current
stage is the stage of the most recent run, by start time. `last_activity` is the latest run
start, run end or node transition among the members.

A run whose pack declares no `line_of_work`, whose pipeline is in no declared stage, or whose key
does not resolve forms a single-run line (`line_id` `run:<run_id>`). `edges` list the lines this
line depends on, from a run input or workspace-file frontmatter as the pack declares; `has_runs`
is whether a line with that key exists.

`line_of_work_changed` is pushed to project-scope `runs.subscribe` subscribers whenever a line
is new or its wire representation changed (a run status transition, a human interaction opening
or closing, a new member run):

```json
{ "type": "line_of_work_changed", "project_id": "<uuid>", "line": { "...": "as in lines_list" } }
```

As with `run_state_changed`, the first poll after a project gains its first subscriber reports
every existing line. The frame is additive: clients that do not know it ignore it.

## Real-time Subscriptions

Clients subscribe to state-change broadcasts:

```json
// Subscribe
{ "type": "runs.subscribe", "scope": "pipeline|project|run", "scope_id": "<uuid>" }

// Unsubscribe
{ "type": "runs.unsubscribe", "scope": "pipeline|project|run", "scope_id": "<uuid>" }
```

A `scope: "project"` subscription is gated by the per-project visibility allowlist (see *List
projects*): `scope_id` naming a project the caller cannot see returns `{"type": "error", "code":
"not_authorized", ...}` instead of `runs_subscribed`, and no subscription is registered.
`pipeline` and `run` scope are unaffected.

The `runs_subscribed` reply of a `run` subscription carries `can_answer` (boolean, since `1.21.0-alpha`): whether this
caller may answer the questions of the run. It is for showing the right controls; the server checks every answer
again and refuses it with `not_authorized` (see [Authentication modes](authentication.md)).

Server broadcasts on state changes:

```json
// Run state changed
{
  "type": "run_state_changed",
  "project_id": "<uuid>",
  "pipeline_id": "<uuid>",
  "run_id": "<uuid>",
  "run_number": 7,                      // per-pipeline run number (REQ-UI-099)
  "status": "queued|running|completed|failed",
  "failure_reason": "<text>|null",      // why the run failed; null unless failed
  "failure_kind": "<kind>|null",        // machine-readable classification; see below
  "started_at": "<ISO-8601 UTC>",       // the run's recorded start (runs.start_timestamp)
  "ended_at": "<ISO-8601 UTC>|null"     // the run's recorded end (runs.end_timestamp); null until the run has ended
}

// Run audit changed (REQ-PIPELINE-107): see "Run audit verdicts" below
{
  "type": "run_audit_changed",
  "project_id": "<uuid>",               // present on project-scope subscriptions only
  "pipeline_id": "<uuid>",
  "run_id": "<uuid>",                   // the audited run
  "audit": {
    "status": "completed|failed|unavailable",
    "progress": { "done": 2, "total": 5 }
  }
}

// Node run integration changed (REQ-PIPELINE-123): see "Node run integration" below
{
  "type": "node_run.integration_changed",
  "project_id": "<uuid>",
  "run_id": "<uuid>",                   // the run that recovered the node
  "node_run_id": "<uuid>",
  "integration": {                      // the node run's `integration` object, see below
    "status": "starting|started|not_started",
    "pipeline": "<pack>:<id>",
    "integration_run_id": "<uuid>|null",
    "reason": "<text>|null",
    "finding_path": "<absolute path>"
  }
}

// Node run state changed
{
  "type": "node_run_state_changed",
  "run_id": "<uuid>",
  "node_run_id": "<uuid>",
  "node_id": "<storage-key>",           // engine storage key: UUID when the node
                                        // declares a `uuid:` sibling (REQ-PIPELINE-029),
                                        // else the short ID
  "short_id": "<author-facing-alias>",  // YAML dict key; equals node_id for legacy
                                        // pre-REQ-PIPELINE-029 nodes
  "item_key": "<fan-out-item-key>",     // REQ-BUG-021: the fan-out branch the node run
                                        // executed for (`by_language/1`); `null` for a
                                        // node outside any fan-out branch. Present on
                                        // the poll-loop and replay frames. A node inside
                                        // a branch has one node run per item, so fold the
                                        // frame into that item's entry, never over the node
  "node_name": "<display-label>",       // node `name:` from YAML when set, else
                                        // short_id. Always the bare short_id for a
                                        // sub-scoped row (see `variable_scope`): the
                                        // name comes from the invoking pipeline's DAG,
                                        // which does not contain — and cannot name —
                                        // a node that ran inside a subpipeline
  "status": "running|hitl_needed|waiting_for_batch|completed|failed|cancelled|skipped|paused|recovering",
                                        // the engine's node-run status set; every
                                        // value a consumer must handle appears here
                                        // `hitl_needed`: the node is paused awaiting
                                        // a human turn
                                        // `waiting_for_batch`: the node's work is an
                                        // open Message Batches job (REQ-PIPELINE-131).
                                        // The frame (and the `runs.get` node run)
                                        // carries `batch_submitted_at`, the job's
                                        // submission time, from which a client shows
                                        // the wait's age; the member is absent for
                                        // every other node run. The run itself is
                                        // `waiting` once no branch can proceed: it
                                        // holds no engine worker or run-lane slot, so
                                        // a queued run on the lane starts, and the
                                        // wait does not count against the run's
                                        // execution timeout
                                        // `paused`: the node's subprocess is suspended
                                        // by a debug-mode `pause_node` request
                                        // (REQ-PIPELINE-073) -- distinct from
                                        // `hitl_needed`, which is the engine's own
                                        // human-in-the-loop pause
                                        // `cancelled`: the run was cancelled while
                                        // this node was still open
                                        // `skipped`: the node's `when` gate (or an
                                        // upstream node's gate) evaluated falsy at
                                        // startup, so it — and every transitive
                                        // downstream descendant — was pruned and
                                        // never executed (REQ-PIPELINE-021)
                                        // `recovering`: the node already failed
                                        // and an Agent Watchdog recovery cycle is
                                        // working on it (REQ-UI-114); see
                                        // `recovery` for the attempt counter. It
                                        // is replaced by the node's terminal
                                        // state (`completed` when recovered,
                                        // `failed` when not, or `cancelled`)
                                        // and is never paused. A recovery that
                                        // starts and ends between two server polls
                                        // is still announced: the poll loop emits a
                                        // `recovering` frame from the persisted
                                        // counter right before the terminal frame
  "recovery": {                         // REQ-UI-114: the Agent Watchdog recovery
                                        // counter, or `null` for a node run that
                                        // never entered recovery. Carried by the
                                        // poll-loop and on-subscribe frames;
                                        // broadcast again on every new attempt,
                                        // even while `status` stays `recovering`.
                                        // The counter keeps its last value after
                                        // recovery ends, so "recovery in progress"
                                        // is `status == "recovering"`, never the
                                        // presence of this object alone
    "attempt": "<int>",                 // 1-based recovery attempt now running
    "max_attempts": "<int>",            // the pipeline's `watchdog.max_attempts`
    "binding": "skill|pipeline"         // what the recovery runs: the bound
                                        // `watchdog.skill` or `watchdog.pipeline`
  },                                    // Not the node's retry `attempt` below,
                                        // which counts REQ-EXTENSION-026 retries
  "variable_scope": "<run-id>|<run-id>/<invocation-key>|null"
                                        // boundary-membership discriminator
                                        // (REQ-PIPELINE-030 AC-010). Equal to
                                        // `run_id` for a node of the invoking
                                        // pipeline's own DAG; invocation-qualified
                                        // for a node that ran inside a subpipeline.
                                        // Every node run of the run is broadcast —
                                        // a consumer that maps `node_id`/`short_id`
                                        // onto a DAG node MUST drop frames whose
                                        // scope is not the bare `run_id`; one that
                                        // addresses the node run by `node_run_id`
                                        // (thread views, node progress, "current
                                        // node") must not. `null` is not
                                        // classifiable and is treated as the
                                        // invoking pipeline's own node.
  "failure_reason": "<text>|null",     // node_runs.failure_reason for THIS attempt
                                        // (node_run_id); null on any status other
                                        // than `failed` and `recovering` (the
                                        // original failure the Agent Watchdog is
                                        // recovering from). Attempt-scoped and
                                        // AUTHORITATIVE on every frame (REQ-PIPELINE-066
                                        // AC-001): a consumer must REPLACE its
                                        // displayed reason with this value —
                                        // including clearing it to null — never
                                        // merge it with a prior attempt's.
  "elapsed_seconds": "<number>|null"   // wall-clock seconds elapsed for THIS
                                        // attempt (end_timestamp - start_timestamp,
                                        // or now - start_timestamp while still
                                        // open). REQ-PIPELINE-066 AC-003: unlike
                                        // `failure_reason`, this does NOT clear on
                                        // every frame — no server-internal signal
                                        // marks "this transition has nothing new to
                                        // report" — so a consumer replaces its
                                        // displayed value only when this frame's
                                        // `node_run_id` differs from the one it
                                        // last held for the node (a new attempt),
                                        // never on a same-attempt replay.
  "usage": {                           // REQ-PIPELINE-076: per-node token usage and
                                        // reported cost for THIS attempt (node_run_id).
                                        // Always present as an object with every
                                        // member explicit -- never omitted -- so a
                                        // consumer never has to distinguish "row
                                        // predates this feature" from "the AI tool
                                        // reported nothing". Every member is `null`
                                        // until the AI tool actually reports it; a
                                        // measured zero round-trips as `0`, never
                                        // coerced. Broadcast again whenever any member
                                        // changes, even while `status` stays `running`
                                        // (live accumulation) -- not gated on a status
                                        // transition.
    "input_tokens": "<int>|null",
    "output_tokens": "<int>|null",
    "cache_creation_tokens": "<int>|null",
    "cache_read_tokens": "<int>|null",
    "thinking_tokens": "<int>|null",
    "reported_cost": "<number>|null"   // verbatim as the AI tool reported it; no
                                        // derived or recomputed pricing
    "cache_lapse": {                    // REQ-PIPELINE-089: non-null only when the
                                        // engine flagged a prompt-cache lapse before
                                        // this shared/fork node's `--resume`; null
                                        // for a normal cache write. Also on `runs.get`.
      "predecessor": "<node id>",       // predecessor node run that sat idle
      "elapsed_seconds": "<number>",    // idle time since its completion
      "effective_ttl_seconds": "<int>"  // the cache TTL it exceeded
    }
  },
  "invocation_count": "<int>",          // REQ-PIPELINE-082 AC-004: number of
                                        // `node_run_usage` ledger rows appended for
                                        // THIS node run (node_run_id) so far -- one
                                        // per AI-tool invocation attempt. A node
                                        // that never retried reports `1` once an
                                        // invocation has completed; a schema-invalid
                                        // -output or review-rejected retry, or a
                                        // watchdog recovery, appends another row and
                                        // increments this count without changing
                                        // `node_run_id`. Broadcast again whenever a
                                        // new row is appended, same trigger as
                                        // `usage` changing.
  "invocations": [                     // REQ-PIPELINE-082 AC-004: this node run's
                                        // own ledger rows, oldest first, one element
                                        // per invocation attempt -- lets a consumer
                                        // render a per-attempt breakdown instead of
                                        // only the summed `usage` above.
    {
      "attempt_number": "<int>",
      "invocation_kind": "agent_node|agent_router_node|"
                                        // runs recorded before REQ-PIPELINE-132
                                        // carry "logic_node" for the latter
                         "output_schema_retry|review_reject_rerun|"
                         "watchdog_recovery",
      "outcome_status": "<text>",       // e.g. "success" | "error"
      "usage_reported": "<bool>",       // AC-002: false means the AI tool reported
                                        // nothing at all for this attempt -- every
                                        // member of this entry's `usage` is `null`,
                                        // distinct from a measured zero
      "usage": {
        "input_tokens": "<int>|null",
        "output_tokens": "<int>|null",
        "cache_creation_tokens": "<int>|null",
        "cache_read_tokens": "<int>|null",
        "thinking_tokens": "<int>|null",
        "reported_cost": "<number>|null"
      },
      "reported_cost_scope": "own|session_cumulative|null",
                                        // REQ-PIPELINE-111 AC-003: what
                                        // `usage.reported_cost` is. `own` is this
                                        // invocation's cost; `session_cumulative`
                                        // is the tool's running total for a
                                        // resumed session and is never added to a
                                        // node or run total; `null` on a legacy
                                        // row, read as `own`
      "session_usage": {                // the tool's session-cumulative figures for
                                        // a resumed invocation; `null` when none
                                        // were recorded
        "input_tokens": "<int>|null",
        "output_tokens": "<int>|null",
        "cache_creation_tokens": "<int>|null",
        "cache_read_tokens": "<int>|null",
        "thinking_tokens": "<int>|null",
        "reported_cost": "<number>|null"
      },
      "served_model": "<model-id>|null",
      "created_at": "<ISO8601>"
    }
  ],
  "served_model": "<model-id>|null"    // REQ-PIPELINE-076: the model that actually
                                        // served this attempt, when the AI tool
                                        // reports one; attempt-scoped like `usage`
}

// HITL pending — fired on each poll cycle while an item is open
{
  "type": "hitl.pending",
  "run_id": "<uuid>",
  "node_id": "<storage-key>",
  "node_run_id": "<uuid>",
  "node_label": "<human-readable label>",
  "turn_index": 0,
  "created_at": "<ISO8601>",
  "variable_scope": "<run-id>|<run-id>/<invocation-key>|null"
                                        // The raising node run's boundary scope,
                                        // carried for the same reason
                                        // `node_run_state_changed` and
                                        // `node.output_chunk` carry it: this frame
                                        // is keyed by DAG node id, every pending
                                        // item of the run is broadcast (a
                                        // subpipeline's included), and a node id may
                                        // name a row on either side of the boundary.
                                        // A consumer that maps `node_id`/`short_id`
                                        // onto a DAG node MUST drop frames whose
                                        // scope is not the bare `run_id`; one that
                                        // has resolved the node run it displays
                                        // matches `node_run_id` instead. `null` is
                                        // not classifiable and is treated as the
                                        // invoking pipeline's own node.
}
```

`started_at` and `ended_at` (REQ-BUG-037) are the run row's recorded `start_timestamp` and
`end_timestamp`, copied unchanged and in the same ISO-8601 UTC form `runs.get` returns; the server
derives no end time, so `ended_at` is `null` until the run has ended. Both are on every
`run_state_changed` frame of every subscription scope (`project`, `pipeline` and `run`), on the replay
a `run`-scope subscribe sends, and on the frames the first poll sends for every existing run when a
project gains its first subscriber. A client takes a run's times from the frame, never from the moment
the frame arrived, so a run that ended hours ago keeps its recorded start after a reconnect. The run
objects of `runs.get`, `runs.list` and `lines_list` name the same two values `start_timestamp` and
`end_timestamp`.

`worktree_lock_changed` is pushed to project-scope `runs.subscribe` subscribers of the run's
project whenever a run acquires, releases or reclaims a worktree lock:

```json
{
  "type": "worktree_lock_changed",
  "project_id": "<uuid>",
  "change": "acquired|released|reclaimed",
  "worktree_path": "<abs path>",
  "run_id": "<uuid>",
  "pipeline_id": "<uuid>",
  "previous_run_id": "<uuid>|null"
}
```

`reclaimed` means the run took over a lock whose previous holder was stale; `previous_run_id`
names that holder (it is `null` for `acquired` and `released`). A reclaim emits one `reclaimed`
frame naming the new holder, with no separate `acquired`. The frame is additive: clients that do
not know it ignore it.

`turn_index` is zero-based within the node-run. The first prompt of a node-run carries `turn_index: 0`; subsequent prompts within the same node-run carry `turn_index: 1`, `turn_index: 2`, and so on. Clients use `turn_index` to render conversation history in the correct order without an extra `hitl.get` round-trip (REQ-SERVER-018 AC-006).

### Run fan-out branches

`runs.get`'s run object carries a `fan_out_branches` array (REQ-BUG-035), one entry per branch of every
fan-out the run has expanded, in the run's own scope and in every called pipeline's scope: `{"node_id",
"short_id", "variable_scope", "index", "item", "status"}`. `node_id` is the fan-out's storage key (a nested
fan-out's key is branch-qualified), `index` the branch's position in item order and `item` its item value.
`status` is one of `pending`, `running`, `complete`, `failed`, `not_started` or `cancelled`. A fan-out
declared `concurrency: sequential` records every branch `pending` before the first runs, so a client sees
the branches that have not started. Once the run is terminal, a `pending` branch reads `not_started`, and
a branch still `running` reads `cancelled` for a cancelled run and `failed` otherwise (a cancel ends the
engine with SIGTERM before it can rewrite the row). The array is `[]` for a run without a fan-out. The
field is additive: an add-on reads the same value the first-party client does.

### Run summary (`view: summary`)

A full `runs.get` answer carries the output of every node run, so it grows with the run. A client that
only shows where a run stands asks for less with the optional `view` member (REQ-CLI-042):

```json
{ "type": "runs.get", "run_id": "<uuid>", "project_id": "<uuid>", "view": "summary" }
```

The answer is a `run` message as usual, whose record holds only these members. A member left out is
absent, never `null`.

| Object | Members |
|---|---|
| `run` | `id`, `status`, `end_message`, `failure_reason`, `binding_profile`, `usage_total`, `audit`, `node_runs` |
| `node_runs[]` | `id`, `node_id`, `short_id`, `node_name`, `variable_scope`, `item_key`, `status`, `usage`, `served_model`, `failure_diagnostic`, `integration`, `output_detail` |

Four of them keep their type but hold less than in the full record:

| Member | What it holds |
|---|---|
| `failure_diagnostic` | A JSON string with `failure_class` and `configuration_finding_detail`, or `null` |
| `output_detail` | A JSON string with `kind` and `captured_ending` (`end_status`, `end_message`); absent for a node run without a captured ending |
| `integration` | `status`, `pipeline`, `integration_run_id` and `reason`, or `null` |
| `audit` | `status`, `status_reason`, `progress`, `token_cost`, and `verdicts` with only `verdict` and `cached_verdict` each; or `null` |

Without `view` the answer is the full record. `summary` is the only value: any other one, `null`
included, is refused and no record is sent:

```json
{ "type": "error", "code": "invalid_field", "message": "view must be 'summary', or be left out for the full record", "field": "view" }
```

A server that predates `view` ignores it and answers with the full record, so a client that asks for the
summary has to accept both.

### Run usage total

`runs.get`'s run object carries a `usage_total` field alongside its `node_runs` array
(REQ-PIPELINE-082): `{"input_tokens", "output_tokens", "cache_creation_tokens",
"cache_read_tokens", "thinking_tokens", "reported_cost"}`, summed directly from the
`node_run_usage` ledger's rows for this run -- the ledger, not the `node_runs` table,
is the single source of truth (a subpipeline's node runs are recorded under the same
`run_id` and counted exactly once, alongside every other node; a retried node's several
attempts are each summed exactly once, as their own rows). `usage_total` itself is
`null` when not a single ledger row reported anything -- distinct from a run whose
nodes measured real zeros. Each `node_runs[]` entry also carries its own nested `usage`
object (same shape as the `node_run_state_changed` frame's `usage` field above), plus
`invocation_count` and `invocations` (that node run's own ledger rows, one per
AI-tool invocation attempt) and a `served_model` field, so a client reads per-node,
per-attempt and run-level figures from the one `runs.get` response without a second
round trip. This is add-on parity by construction (REQ-PLATFORM principle): the same
public API surface every add-on reads, not a first-party-only field.

Each `node_runs[]` entry also carries `recovery` (REQ-UI-114), the same Agent Watchdog
recovery object as the `node_run_state_changed` frame's: `{"attempt", "max_attempts",
"binding"}` or `null`. A node under recovery has `status: "recovering"` and its original
`failure_reason`; once recovered it completes with `failure_reason: null`.

Each `node_runs[]` entry also carries `item_key` (REQ-BUG-021): for a node run inside a fan-out
branch, the branch's index path, outer to inner (`by_language/1`, nested `outer/0/inner/2`); `null` for
a node outside any fan-out branch. Every execution of an `agent`, `script` or
`pipeline` node inside a branch -- and a node its edge condition skipped in that branch (`status:
"skipped"`) -- is its own row with its own timing, output and usage. `node_id` is the
branch-qualified storage key (`<fanout>.branches.<i>.nodes.<node>`), unique per item; `short_id` is
the node's YAML id, shared by every item. The key names the item by position, not by value: a
dynamic fan-out item can be an arbitrary, large JSON value, and the value stays on the fan-out's own
instance record.

Each `node_runs[]` entry also carries `attempt` (REQ-BUG-044): the 1-based execution number of the node
under a `retry:` block, `1` for a node that was not retried. Every attempt is its own row; inside a
fan-out branch, `item_key` and `attempt` together tell the executions of one node apart.

Each `node_runs[]` entry also carries `integration` (REQ-PIPELINE-123): `null` for a node run that
has no watchdog integration row, otherwise `{"status", "pipeline", "integration_run_id", "reason",
"finding_path"}`. See [Node run integration](#node-run-integration).

`usage` (per node run) and `usage_total` (per run) are per-node own figures: each is the sum of
the ledger rows' own `usage_*` columns, so a resumed session's earlier turns are counted once, in
the invocation that spent them. `reported_cost` is summed only over rows whose
`reported_cost_scope` is `own` or `null` (legacy); a `session_cumulative` cost appears on its
invocation entry but is left out of `usage.reported_cost` and `usage_total.reported_cost`.

### Partial usage of an ended agent call (REQ-BUG-034)

When the engine ends an agent call -- a configured wall-clock, CPU or memory limit, a cancel, the
run's timeout, or the agent process dying without its terminal result -- the call still has a
`node_run_usage` ledger row: the usage its agent reported on its output stream up to the end,
summed per field over the turns it reported (helper-agent turns included), marked partial with the
cause. An agent that reported nothing before the end records a measured `0` in every token field,
never `null`. The row's `reported_cost` stays `null`: a cost is only what the agent reported with its
terminal result, and a partial row never estimates one. A call that ends by itself with its terminal
result is not partial, and a figure it did not report stays `null`.

`partial_cause` is one of `wall_clock`, `cpu`, `memory` (the step's own limit, or memory that ran out on
the host), `cancel`, `run_timeout`, `worker_death` or `engine_terminated` (a SIGTERM to the engine that is neither a cancel nor a run timeout, such as a
server shutdown). The death of the engine worker itself without notice is not covered: nothing it held
in memory survives it.

Two members are added, present only when they hold, so a run with no partial row reads exactly as it did:

| Where | Members |
| --- | --- |
| a `usage` object (`node_runs[].usage` on `runs.get`, `usage` on `node_run_state_changed`) and `usage_total` (`runs.get`, `runs.list`, the attempt chain) | `partial: true` and `partial_cause`, the cause of the newest partial row counted in the figures |
| an `invocations[]` entry (`runs.get`, `node_run_state_changed`) | `partial: true` and `partial_cause` |
| a `runs.usage` invocation | `partial: true` and `partial_cause` |

A `usage` object or a `usage_total` that holds at least one partial row is itself partial: its token
figures include what the ended call reported, and a reader shows them as a floor of what the call spent
rather than as its complete usage. `runs.list` run objects carry `usage_total` in the `runs.get`
shape, summed from the ledger rows of the listed page (`null` when no row reported anything).
`artalized runs status` prints `partial=<cause>` in the usage suffix of a node run and of the total,
and `artalized runs usage` adds a `partial` column when the ledger holds a partial row.

### List runs (`runs.list`)

Public, capability `read`. Lists runs newest first (`start_timestamp` descending, then `run_number`
descending), a page at a time. One request lists either one pipeline's runs or a whole project's.

| Field | Type | Meaning |
|-------|------|---------|
| `project_id` | string, required | The project. A run of a pipeline that belongs to another project is never returned. |
| `pipeline_id` | string, optional | Lists only this pipeline's runs. Omitted, the reply holds the runs of every pipeline the project owns. |
| `branch_name` | string, optional | Keeps the runs of this branch. |
| `status` | string, optional | Keeps the runs in this status. |
| `statuses` | list of strings, optional | Keeps the runs whose status is any listed one, so the active runs are one request: `["pending", "running", "paused", "waiting"]`. It combines with `status` as an AND. A list that is empty or holds a value that is not a run status is refused with `field: "statuses"`. |
| `since`, `until` | ISO-8601 string, optional | Inclusive bounds on `start_timestamp`. |
| `page`, `page_size` | integers, optional | Zero-based page (default 0) and rows per page (default 20, capped by the server). |
| `request_id` | string, optional | Echoed on the `runs_list` reply (see [Correlating a reply with its request](#correlating-a-reply-with-its-request)). |

Run statuses are `pending`, `running`, `paused`, `waiting`, `completed`, `failed`, `cancelled` and
`incomplete`.

```json
{ "type": "runs.list", "project_id": "<project id>", "statuses": ["running", "waiting"], "page_size": 50 }
```

Reply: `{"type": "runs_list", "runs": [...], "page": 0, "page_size": 50, "has_more": false}`, plus the request's
`request_id` when it carried one. Each run
has the shape of a `runs.get` run object without its node runs, with `usage_total` (see [Run usage
total](#run-usage-total)). In the project-wide form (no `pipeline_id`) each run also carries
`pipeline_name`, the name `list_pipelines` reports for the run's `pipeline_id`, so a caller needs no
second lookup; the single-pipeline form does not add the member. A project-wide request is refused with
`code: not_authorized` for a caller who may not see the project, like `list_pipelines` with a
`project_id`. A request without `project_id`, or with an invalid `page`, `page_size` or filter value, is refused with
a `field` naming the member. A server that predates the project-wide form answers a request without `pipeline_id` with
`Missing required field: pipeline_id`; a client falls back to one request per pipeline.

### Run DAG and sub-pipeline drill-down (`runs.dag`)

REQ-UI-113. Request: `{"type": "runs.dag", "project_id": "...", "run_id": "...", "variable_scope": "<run_id>/<invocation_key>/..."}`.
`variable_scope` is optional. Omitted, the reply is the run's own pipeline DAG (scope = the bare
`run_id`). Given, the reply is the DAG of the callee pipeline that ran under exactly that scope,
annotated only with that scope's node runs. The reply echoes the resolved `variable_scope`.

#### DAG edges (`edges`)

Each entry of the reply's `edges` list, and of every embedded callee DAG, is one edge of the
pipeline's declared structure (REQ-BUG-038):

| Field | Meaning |
| --- | --- |
| `source` | The node the edge leaves |
| `target` | The node the edge enters |
| `kind` | `data`, `conditional` or `retry` |
| `when` | On a `conditional` edge only: the `when:` expression of the `input:` entry that reads `source` |
| `max_attempts` | On a `retry` edge only: the `retry.max_attempts` as declared, an integer or the `{"setting": ..., "offset": ...}` mapping; the run's resolved value is in its `retry_budgets` (`runs.get`) |

A `data` or `conditional` edge enters a node from every node the engine orders it after: each
`${nodes.<id>...}` reference in its `input:` map (a plain entry, or the `from:` of a `{from:, when:}`
entry), in `additional_context` and in an `agent` node's inline `prompt`, and each `converge:` entry of a merge node.
A `type: pipeline` node also gets a `data` edge from each node its `inputs:` map reads, although the
engine does not order on `inputs:`. There is at most one such edge per `source` and `target` pair; it
is `conditional`, with the first `when:` in declaration order, when any entry reading `source` declares
a `when:`. A `retry` edge goes from the node that declares `retry:` back to its `retry.from` node: it is
a back-edge of the loop, not part of the forward ordering, so a client lays out the graph from the
`data` and `conditional` edges alone. A snapshot taken before these fields existed carries edges with
only `source` and `target`; read them as `data`. The edges are recomputed whenever the pipeline is
snapshotted again (registration, `pipeline.write`, server rescan).

Every node with `type: "pipeline"` carries three extra fields, in both scoped and unscoped replies:

| Field | Meaning |
| --- | --- |
| `sub_run_scopes` | Direct child scopes (`<scope>/<invocation_key>`), one per fan-out branch; `[]` before the node starts |
| `variable_scope` | The single child scope when `sub_run_scopes` has exactly one entry, otherwise `null` |
| `sub_run_urgency` | Most urgent state anywhere in the sub-run subtree: `waiting_for_input` over `waiting_for_batch` over `failed` over `running`, else `null` |

A node inside a fan-out branch has one node run per item, so it carries `item_runs` (REQ-BUG-021): one
entry per item execution, `{"node_run_id", "node_id", "item_key", "attempt", "status", "failure_reason",
"start_timestamp", "end_timestamp", "elapsed_seconds"}`, in item order and by `attempt` within an item
(`[]` for every other node). `attempt` is the 1-based execution number of the node in that branch: a
`retry:` block inside the branch adds one entry per attempt (REQ-BUG-044).
`node_run_id` and `node_id` address the execution's own row in `runs.get`, which carries its output and
usage. The node's `run_state` is then the aggregate over the latest attempt of each item: `failed` if any
item failed, `running` if any item is running, `completed` if every executed item completed, and `skipped`
only when every item skipped it. `failure_reason` follows the same attempts; `elapsed_seconds` is the
total across all executions, earlier attempts included.

Every node also carries `run_state` (its latest node run's status, `recovering` included), its
`failure_reason`, and `recovery` (REQ-UI-114): the latest node run's Agent Watchdog recovery object,
same shape as on `runs.get`, or `null`. A `recovering` node in a sub-run rolls its `sub_run_urgency`
up as `running`.

A node of the run's own pipeline whose configuration the run's project overlay changed carries
`overlay` (REQ-UI-119, optional: absent on every other node, on every node of a sub-run scope and on a
run recorded before the field existed), the overlay the run **applied**, frozen when the run started and
unaffected by a later edit of the file. See
[Overlay marker](#overlay-marker-overlay-and-node_overlays).

Every node carries `group` and the reply carries `groups`, the named groups of the pipeline. See
[Node groups](#node-groups-group-and-groups).

An unknown scope is answered with `{"type": "error", "code": "scope_not_found", "message": "...", "variable_scope": "<requested scope>"}`.
Pass a value taken from a pipeline node's `sub_run_scopes`; the callee DAG is served from the snapshot
stored beside the parent's nodes (`sub_dags`); writing a callee through `pipeline.write` re-snapshots every
registered pipeline that embeds callees, so an edit shows in the next snapshot a run is started from.

#### Agent Watchdog repair runs (`repair_runs`)

REQ-UI-116. When a `watchdog:` block binds a repair `pipeline:`, each recovery attempt runs that
pipeline as a nested run under the failed node. Every node in a `runs.dag` reply, whatever its type, carries
`repair_runs`: one entry per attempt, ordered by `attempt`, `[]` when the watchdog never ran a repair
pipeline for it.

| Entry field | Meaning |
| --- | --- |
| `kind` | Always `"agent_watchdog_repair"`, so a client can tell a repair run from a sub-run |
| `scope` | The `variable_scope` that opens the repair run: `<parent scope>/<failed storage key>__agent_watchdog_recovery` for attempt 1, `..._recovery_<N>` for attempt N; the storage key is the node's declared `uuid` when it has one, else its id, and is branch-qualified inside a fan-out |
| `attempt` | The 1-based recovery attempt |
| `item_key` | The fan-out item path of the failed node run, or `null` outside a fan-out |
| `urgency` | The roll-up over the repair run's subtree, same values as `sub_run_urgency`, else `null` |

A repair run is never listed in `sub_run_scopes`, so a pipeline node's sub-run list and its repair runs
stay apart. Pass an entry's `scope` as `variable_scope` to read the repair pipeline's own DAG with that
attempt's node states. The repair pipeline's DAG is embedded in the snapshot under the reserved
`sub_dags` key `__agent_watchdog_repair__` at each level whose `watchdog:` block binds a pipeline, and a
recovery scope resolves to it only when the failed node actually ran in the parent scope; any other
scope answers `scope_not_found`. A run whose snapshot predates the field has no embedded repair DAG, so
its repair scopes also answer `scope_not_found`.

For a skill-bound watchdog, each node run in `runs.get` carries `recovery_outputs`: `[{"attempt":
<int>, "output": "<final output of that recovery invocation>"}]`, ordered by attempt, `[]` when none
was recorded. The output is kept apart from the node run's own `output`, and each entry is truncated at
100000 characters with a marker.

#### Node groups (`group` and `groups`)

REQ-UI-131. A pipeline node may name the group it belongs to (`group: <name>`), and a pipeline may put
one group inside another (`groups: {<name>: {parent: <name>}}`). A `runs.dag` reply carries both, for the
run and for a sub-run scope:

| Field | Meaning |
| --- | --- |
| `nodes[].group` | The name of the node's group, or `null` when it has none |
| `groups` | Every group of the DAG in the reply, `{<name>: {"parent": <name or null>}}`: each group that a node, a `groups` entry or a `parent` names; `{}` when there is none |

```json
{
  "type": "run_dag",
  "dag": {
    "run_id": "<run_id>",
    "variable_scope": "<run_id>",
    "nodes": [
      {"id": "fetch", "group": null, "run_state": "completed"},
      {"id": "compile", "group": "Build", "run_state": "completed"},
      {"id": "publish", "group": "Delivery", "run_state": "running"}
    ],
    "edges": [
      {"source": "fetch", "target": "compile"},
      {"source": "compile", "target": "publish"}
    ],
    "groups": {
      "Build": {"parent": "Delivery"},
      "Delivery": {"parent": null}
    }
  }
}
```

The example leaves out the other fields of `dag` and of its nodes. A sub-run scope carries the groups of the callee pipeline
only. Both fields are always present: a run whose snapshot was stored before they existed is served with
`group: null` on every node and `groups: {}`. A client that reads an older server treats a missing field the
same way. Group names are display names: they are trimmed, compared exactly and unique within one pipeline.
A name that is not a string or is blank is served as no group, and startup validation refuses the run.

The server sends no status for a group, because it changes with every `node_run_state_changed` frame. A
client that follows the rules below draws the same view as the run monitor.

**Which nodes read as skipped.** A node is skipped when its `run_state` is `skipped`. A node whose
`run_state` is `null` has not started while the run is active. It reads as skipped once the run has ended
(`completed`, `failed`, `cancelled` or `incomplete`), unless the run was refused at startup: its
`failure_kind` is `configuration_error` and no node has a `run_state`. The nodes of a refused run stay not
started. The run's status and `failure_kind` come from `runs.get`.

**Group status.** A group has the first status in this table that applies to a node in it:

| Group status | Applies when |
| --- | --- |
| `failed` | A node is `failed` |
| `running` | A node is `running`, `hitl_needed` (waits for a person), `recovering`, `paused` or `waiting_for_batch` |
| `cancelled` | A node is `cancelled` |
| `completed` | A node is `completed` |
| `skipped` | Every node reads as skipped |
| not started | None of the above |

**Counting.** The status and the number of nodes per status cover every node below the group, the nodes of
nested groups included. A `pipeline` node counts once, whatever its sub-run holds. It counts as `running` when
its `sub_run_urgency` is `waiting_for_input`, `waiting_for_batch` or `running`, unless the node itself is
`failed`. A group with no node below it is not drawn.

**Parent cycles.** Startup validation refuses a parent cycle, but the refused run can still be opened and its
`groups` are served as written. Follow the parents from each group in the order of `groups`, and treat a parent
that leads back to a group already on that walk as absent.

**Folding skipped nodes.** By default the monitor draws no card for a skipped node:

- Skipped nodes connected by `edges`, in either direction, form one marker that states how many they are. A
  skipped node with no skipped neighbor is a marker of its own.
- A marker may join nodes of several open groups. It is drawn in the innermost open group that holds all of its
  nodes, or at the top level when there is none.
- A node inside a closed group is represented by that group and joins no marker. A group whose nodes were all
  skipped stays drawn as a `skipped` group.
- An open group whose nodes all folded into a marker outside it keeps its frame, its counts and a line that says
  so.

**Open groups.** When a run or a scope is opened, the monitor opens every group that holds, at any depth, a
node that counts as `failed` or `running`. Later state changes open or close no group.

#### Overlay marker (`overlay` and `node_overlays`)

REQ-UI-119. A project overlay (REQ-PIPELINE-120) changes a node's effective `mcp_servers`,
`instruction_files`, `context_sources` or `tools` in memory, so the pack's own YAML does not show why
the node behaves as it does. `overlay` on a `runs.dag` node and each value of `node_overlays` on a
`pipeline.read_ok` reply carry one object per marked AI-invoking node:

| Field | Meaning |
| --- | --- |
| `file` | The overlay file, workspace-relative (`.artalized/overlays/<pack>/<pipeline>.yaml`) |
| `changes` | One entry per changed field, in the order `mcp_servers`, `instruction_files`, `context_sources`, `tools` |

Each `changes` entry:

| Entry field | Meaning |
| --- | --- |
| `field` | The overlaid field |
| `entry` | The overlay entry that set the value: the bare field name for the pipeline level, `nodes.<id>.<field>` for the node level |
| `scope` | `"pipeline"` or `"node"`, the level of `entry`; a node that declares the field nowhere itself and inherits a pipeline-level entry is marked with `scope: "pipeline"` |
| `base` | The value the pack declared for the node before the overlay, a list of strings, or `null` when the pack declared nothing |
| `effective` | The value the node runs with, a list of strings (`[]` when the overlay set an empty list) |

A node whose effective value for none of the four fields changed has no marker, even when the overlay
file names it. The monitor shows the overlay the run applied (the engine records it on the run row at
run start); the editor shows the overlay on disk now. Both are read-only: no message writes an
overlay, and the marker data is never written into a pipeline by `pipeline.write`.

### Run token ledger (`runs.usage`)

REQ-PIPELINE-090. Returns every node invocation in a run's usage ledger, in execution order.
It is the single export surface for token economics: the CLI (`artalized runs usage --json`)
and the UI Tokens tab consume this exact message. Token-only -- no cost and no rendering fields.

Request: `{"type": "runs.usage", "project_id": "...", "run_id": "...", "node_ids": ["..."], "models": ["..."]}`.
`node_ids` and `models` are optional string lists that narrow the result.

Response:

```json
{
  "type": "run_usage",
  "run_id": "...",
  "invocations": [
    {
      "node_id": "plan",
      "item_key": null,
      "attempt": 1,
      "served_model": "claude-sonnet-5",
      "input_tokens": 12,
      "output_tokens": 480,
      "cache_write_tokens": 9000,
      "cache_read_tokens": 0,
      "cache_status": "cold_start_expected"
    }
  ]
}
```

An invocation the engine ended carries `"partial": true` and `"partial_cause"` (see
[Partial usage of an ended agent call](#partial-usage-of-an-ended-agent-call-req-bug-034)) beside
its figures; every other invocation carries neither.

`item_key` (REQ-BUG-021) is the fan-out branch the invocation belongs to (`by_language/1`), `null` for
a node outside any fan-out branch, so cost per item reads straight from the ledger: group by `node_id`
and `item_key`.

Each invocation belongs to exactly one model, its `served_model`; tokens of helper agents Claude
Code spawned inside the node are summed into it. `cache_status` is `cold_start_expected` for a node
that opens its own session, `miss` for a `context: shared`/`fork` node whose measured cache-read
tokens are zero, and `hit` otherwise (an invocation that reported no usage is never flagged a miss).

### Run audit verdicts (REQ-PIPELINE-107)

Runs launched before REQ-PIPELINE-152 with the removed per-run `audit` option keep their recorded
verdicts, served as below; no new per-run audit is started. That audit read the recorded evidence,
settled what needed no judgment itself and ran the first-party `artalized/run-auditor` pipeline as
a run of its own for the rest, so its token cost stayed out of the audited run's totals. Verdicts are served through the existing run and node-history verbs; there is
no audit verb.

`runs.get` -- the `run` object gains `audit`, `null` when the run has no audit option:

```json
{
  "scopes": ["intent", "fit"],
  "agent_sample": 3,
  "status": "completed|failed|unavailable",
  "status_reason": "<text>|null",
  "audit_run_id": "<uuid>|null",
  "progress": { "done": 2, "total": 5 },
  "token_cost": { "input": 70, "output": 15, "cache_creation": null, "cache_read": null,
                  "thinking": null, "total": 85 },
  "verdicts": [ <verdict>, ... ]
}
```

`unavailable` means the audit never ran (`status_reason` says why). An audit that was still `pending`
or `running` when the per-run audit was removed is reported `unavailable` too: nothing resumes it; `failed` means the auditor run did not complete (verdicts already
recorded stay). `progress.total` counts the items sent to the auditor: one item per node execution,
carrying every scope that execution still needs judged, so one auditor session judges all of them.
Scopes the server settled itself (cache hits, `unauditable`) are not sent, and an execution with
none left sends no item. `token_cost` is the measured total of the auditor run's own usage; a kind
nobody reported is `null`, never 0, and `total` is `null` when nothing was reported -- as on the
mock binding, which reports no usage. `verdicts` is ordered by node start, then scope (`intent`, `correctness`, `efficiency`,
`fit`, `robustness`).

A verdict:

```json
{
  "node_run_id": "<uuid>", "node_id": "<storage-key>", "short_id": "<alias>",
  "sub_run_depth": 0,
  "scope": "intent|correctness|efficiency|fit|robustness",
  "scope_version": 1,
  "verdict": "pass|finding|unauditable|cached",
  "severity": "info|warn|fail|null",       // set on a finding; a cached verdict keeps its source's
  "reason": "<text>",
  "origin": "assistant_base|workspace_or_framework_context|projection_or_topology|engine|null",
  "handbook_rule": "<heading slug of doc/pipeline-authoring.md>|null",
  "proposal": "<text>|null",               // fit findings only; advice, the audit never edits
  "evidence": [ {"kind": "node_run", "id": "...", "fields": ["inputs", "output", "duration", "status"]},
                {"kind": "node_run_turns", "ids": ["..."]},
                {"kind": "offered_context", "node_run_id": "...", "attempt_number": 1},
                {"kind": "engine_incidents", "run_id": "...", "node_id": "..."},
                {"kind": "node_run_usage", "invocation_kind": "watchdog_recovery", "ids": ["..."]},
                {"kind": "runs", "ids": ["..."], "fields": ["status", "failure_reason"]},
                {"kind": "audit_cache", "definition_hash": "...", "inputs_digest": "...", "source_node_run_id": "..."} ],
  "cached_from_node_run_id": "<uuid>|null",
  "cached_verdict": "pass|finding|null",   // on a cached verdict: the verdict it reused
  "inputs_digest": "<sha256 hex>|null"
}
```

`unauditable` carries the missing evidence or the reason in `reason` ("node type not recorded",
"insufficient history: ...", "missing recorded evidence: ...", "auditor returned an invalid
verdict: ...", "auditor returned an invalid verdict: the auditor returned no verdict for the
requested <scope> scope"). A scope the auditor's answer leaves out is recorded `unauditable`, never
dropped; a verdict for a scope the item did not ask for is not stored. `cached` references the
audited execution whose verdict it reuses in `cached_from_node_run_id`, and `cached_verdict` says
which verdict that was: a `cached` verdict with `cached_verdict: "finding"` is still a finding (it
keeps its source's severity, origin, rule and proposal) and clients list and count it as one. `inputs_digest` is the sha256 of the sorted-key JSON of the audited
execution's recorded resolved inputs; it is set for deterministic nodes (a deterministic verdict is
reused only when the definition hash **and** this digest match) and `null` for agent nodes, whose
cache is per definition hash.
Every `efficiency` or `fit` finding names an `origin` and a `handbook_rule` the auditor pack lists
for the scope; the server stores `unauditable` instead when the auditor omitted or invented either.

Every entry of `run.node_runs` (sub-run nodes included, they are rows of the same run) gains
`audit_verdicts`: a compact `[{"scope", "verdict", "severity", "cached_verdict"}]` list, `[]` when
the node run has no verdict, so a DAG can badge a node without reading the findings list; and
`audit_tokens`: the audit's measured token cost of that execution (the same per-kind block as
`token_cost`), or `null`. The cost belongs to the execution, not to a verdict: one auditor session
judged every scope of it, so the figure is never split across scopes. It is `null` when no session
judged the execution (every verdict cached or settled as `unauditable`) or the binding reported no
usage.

`node_history.get` carries the same full verdict entries for one execution under `audit_verdicts`,
and the execution's audit cost under `audit_tokens`.

`run_audit_changed` is pushed to project, pipeline and run subscribers (the same tiers as
`run_state_changed`) whenever an audit's `status` or `progress` changes, once per change, and not
repeated while it is unchanged. It is additive: clients that do not know it ignore it. Reading
verdicts needs exactly the access `runs.get` and `node_history.get` already need.

### Node run integration

REQ-PIPELINE-123. A pipeline whose `watchdog:` block names an `integration` pipeline records
`repair_finding` in the `output_detail` of a node run it recovered with a proven repair. After the
recovering run has ended, the server claims that finding once and either starts the integration
pipeline as a run of its own (`trigger_source: "watchdog_integration"`, input `finding_path`) or
records why it did not. The result is the node run's `integration` object, carried by every
`runs.get` and `runs.dag` node (`null` when there is none):

| Field | Meaning |
| --- | --- |
| `status` | `started`, `not_started` or `starting` (claimed, outcome not yet recorded). |
| `pipeline` | The `<pack>:<id>` integration pipeline the watchdog block names. |
| `integration_run_id` | The started run's id, `null` unless `status` is `started`. |
| `reason` | Why it was not started (the `watchdog_integration` setting is off, the finding is gone, the pipeline is not registered, the concurrency cap dropped it, the server stopped first), otherwise `null`. |
| `finding_path` | The absolute path of the repair finding. |

The row is decided after the recovering run's terminal transition, which no run-state change
announces, so `node_run.integration_changed` is pushed to run subscribers once per decision with the
node run's ids and the same object. It is additive: clients that do not know it ignore it, and a
client that refetches `runs.get` reads the same value. The setting that gates starting the run is
[`watchdog_integration`](configuration.md#watchdog-integration-watchdog_integration).

### Node execution history (`node_history.list`, `node_history.get`, `node_history.storage`)

REQ-SERVER-039. A node-centered history of every execution of one node identity
(`<pack>:<pipeline>/<node_id>`) across runs. One execution is one node-run row (each retry
attempt is its own row). Each `runs.get` node run carries its `node_identity` so a client can open a
node's history without composing the key.

`node_history.list` -- request `{"type": "node_history.list", "project_id": "...", "identity": "...",
"filters": {...}, "cursor": "...", "limit": 50}`. Newest first; `limit` defaults to 50 (max 200);
pass the previous response's `next_cursor` as `cursor`. Optional `filters`: `started_after`,
`started_before`, `status`, `definition_hash`, `pack_revision`, `served_model`, `binding_profile`,
`run_id`, `sub_run_depth`, `min_duration_seconds`, `max_duration_seconds`, `min_tokens`,
`max_tokens`, `include_replays`. `definition_hash` matches as a prefix, so the short hash a client
displays filters like the full one; `binding_profile` is the profile each execution resolved,
declared or overridden. Replay runs (see [Node replay](#node-replay-node_historyreplay-node_historyreplay_comparisonget-node_historyreplay_comparisonslist)) are
experiments, not production executions, so the listing and every analytics scope leave them out
unless `include_replays` is `true`. An unknown filter or malformed cursor answers `{"type": "error", "code":
"invalid_request"}`. Response: `{"type": "node_history", "node_identity", "executions": [...],
"next_cursor"}`; each execution carries identity, definition hash, execution-root commit, sub-run
depth, status, timestamps, duration, attempt, pack revision, served model, binding profile, token
usage and `detail_pruned`.

Pipeline node run `output_detail` (REQ-PIPELINE-135): a `pipeline` node that declares
`capture_ending` records, on its own node-run row of each execution, an `output_detail` JSON string
`{"kind": "pipeline", "captured_ending": {"end_status": "halted", "end_message": "<resolved message>"}}`
when its callee ended the run with a captured status, and `{"kind": "pipeline", "captured_ending":
null}` when the callee completed, so a reader tells a captured ending from a completed callee.
`end_status` is `completed`, `halted` or `failed`. A retry attempt is its own row with its own
`captured_ending`. A `pipeline` node without `capture_ending` carries no `output_detail`. `runs.get`,
`node_history.get` and `artalized runs status` (`callee ended: <end_status> (<end_message>)` beneath the
node) read it; no new message type, table or column carries it.

Agent router node run `output_detail`: `{"kind": "agent_router", "selected_channel": "<branch key>",
"criteria": "<resolved additional_context>"}`, `criteria` only when the node had one. The stored
`output_detail` and `failure_diagnostic` of a run recorded before REQ-PIPELINE-132 name the node type
`logic`; the server reports `kind` and `node_type` as `agent_router` when it reads them, so a client
only has to know the new name. The stored rows are unchanged. The ledger's `invocation_kind` is not
translated: those runs keep `logic_node`.

`node_history.get` -- request `{"type": "node_history.get", "project_id": "...", "node_run_id":
"..."}`. Response `{"type": "node_history_execution", ...}`: the list fields plus `inputs`
(resolved from the run variable store; values of keys named like a secret, token, password,
api key or credential are `"***"`; `null` once pruned), `output`, `output_detail`, `retries`
(attempt minus one), `watchdog_recoveries` (sum of `engine_incidents.attempts` for the node in the
run, 0 when none), `watchdog_not_attempted` (the structured reason an enabled Agent Watchdog did not
attempt recovery, see [Incident wire object](#incident-wire-object); `null` otherwise),
`failure_reason`, `failure_diagnostic` and `turns` (per-turn token breakdown
from `node_run_turns`; each turn also carries `sub_agent`, see
[Node interactions](#node-interactions-runsinteractions)), `prefix_composition` and
`audit_verdicts` (the run audit's verdicts for this execution, see
[Run audit verdicts](#run-audit-verdicts-req-pipeline-107); `[]` when it was never audited) with
`audit_tokens` (the audit's measured cost of this execution, `null` when none was measured). Unknown or out-of-project ids answer
`code: "not_found"`.

`prefix_composition` (REQ-PIPELINE-111) is the prefix the execution's latest attempt started with,
or `null` when none was recorded or retention pruned it:

```json
{
  "attempt_number": 1,
  "source": "claude_code.init",
  "total_tokens": 41234,
  "assistant_base_tokens": null,
  "mcp_tool_schema_tokens": null,
  "instruction_file_tokens": 3120,
  "listing_tokens": 410,
  "node_prompt_tokens": 655,
  "unattributed_tokens": 37049,
  "derivation": {
    "total": "measured:turn0.input+cache_write+cache_read",
    "mcp_tool_schemas": "unknown:schemas_not_reported_by_backend"
  },
  "instruction_sources": [
    {
      "source": "preset:project_memory",
      "level": "workspace",
      "tokens": 3120,
      "files": [
        {"path": "CLAUDE.md", "tokens": 3120, "attributed_to": null}
      ],
      "skipped": []
    }
  ]
}
```

`instruction_sources` (REQ-PIPELINE-124) splits `instruction_file_tokens` per declared context
source (`preset:<name>`, `file:<entry>` or `optional:<entry>`, canonical order); its `tokens` sum to
`instruction_file_tokens`. `level` is where the declaration came from (`node`, `overlay:node`,
`pipeline`, `overlay:pipeline`, `workspace`). A file reached by an earlier source is listed with
`tokens: 0` and `attributed_to` naming that source; `skipped` lists preset and optional-entry
matches left out (`resolves_outside_workspace`). Each `optional_instruction_files` entry
(REQ-PIPELINE-150) has its own `optional:<entry>` source with the level it was declared at; an
absent entry lists no files and `tokens: 0`. `null` when the node declared no context sources or
instruction files.

A component that could not be determined is `null`, never 0; `unattributed_tokens` carries what
the known components do not explain. `derivation` names the method of each figure: `measured:`
(taken from the tool's report), `estimated:chars/4` (characters of the exact text divided by 4),
`residual:` (total minus the other components), `reported_empty` (the tool reported none) or
`unknown:<reason>`. A row recorded before per-component derivations decodes as `{"total":
"<label>"}`. The raw invocation transcript is stored for post-run analysis but is not served over
this API.

`node_history.storage` -- request `{"type": "node_history.storage", "project_id": "..."}`.
Response `{"type": "node_history_storage", "cap_bytes", "current_bytes", "blob_bytes"}`.

Retention: history is kept until state.db, its WAL and the blob directory together reach the cap
(`history_size_cap_bytes`, default 1 GiB, in `~/.artalized/config.toml` under `[server]`). Past it
the oldest executions' inputs, output, output detail, turns and unreferenced blobs are pruned
while their aggregate columns are kept. Node inputs, outputs and output detail at or above
`history_blob_threshold_bytes` (default 64 KiB, same table) are stored by reference as
content-addressed blobs beside state.db, deduplicated and counted against the cap.

### Node analytics (`node_history.analytics`, `node_history.compare`, `pipeline_analytics.rollup`)

REQ-UI-112. Aggregates, a trend series, a before/after comparison of two definition hashes and a
per-pipeline ranking over the executions described in the node-history section above. All three
requests are `PUBLIC` stability, `read` capability, scoped by `project_id`. One execution is one
node-run row, and rows whose detail was pruned still count, because every aggregated column
survives retention pruning.

`node_history.analytics` -- request `{"type": "node_history.analytics", "project_id": "...",
"identity": "...", "filters": {...}}`. `filters` takes exactly the names `node_history.list`
accepts and selects exactly the executions the listing returns for them, so an aggregate always
describes the listed set. Response:

```json
{
  "type": "node_history_analytics",
  "node_identity": "pack:pipeline/node",
  "filters": {"status": "completed"},
  "aggregates": {"...": "the metric block below"},
  "series": [
    {
      "node_run_id": "...",
      "run_id": "...",
      "start_timestamp": "2026-10-01T09:00:00+00:00",
      "status": "completed",
      "duration_seconds": 3.2,
      "attempt": 1,
      "definition_hash": "<full hash>",
      "hash_changed": false,
      "total_tokens": 50,
      "usage": {
        "input_tokens": 50,
        "output_tokens": null,
        "cache_creation_tokens": null,
        "cache_read_tokens": null,
        "thinking_tokens": null
      },
      "reported_cost": null,
      "watchdog_recoveries": 0
    }
  ],
  "series_truncated": false
}
```

`series` holds one point per execution in ascending start order, capped at the newest 500
executions; `series_truncated` is `true` when older executions were left out (the aggregates
still cover all of them). `hash_changed` is `true` on a point whose `definition_hash` differs
from the previous returned point, so a client can draw a marker where the node definition
changed; the first point is never flagged and a single-hash set flags none. A token kind or cost
the execution did not report is `null`, not 0.

The metric block (`aggregates`) has the same shape in every message below:

```json
{
  "execution_count": 24,
  "status_counts": {"completed": 20, "failed": 4, "cancelled": 0, "skipped": 0, "other": 0},
  "failure_rate": 0.1667,
  "duration_seconds": {"p50": 3.2, "p95": 4.3, "max": 4.4, "sample_count": 24},
  "tokens": {
    "input": {"total": 1200, "mean": 50.0, "reported_count": 24},
    "output": {"total": 0, "mean": null, "reported_count": 0},
    "cache_creation": {"total": 0, "mean": null, "reported_count": 0},
    "cache_read": {"total": 0, "mean": null, "reported_count": 0},
    "thinking": {"total": 0, "mean": null, "reported_count": 0},
    "total": {"total": 1200, "mean": 50.0, "reported_count": 24}
  },
  "cost": {"total": null, "mean": null, "reported_count": 0},
  "retry_rate": 0.1667,
  "watchdog_recovery_rate": 0.0,
  "watchdog_recoveries": 0
}
```

| Metric | Definition |
| --- | --- |
| `failure_rate` | `failed / (completed + failed)`; `null` when that denominator is 0. Other statuses are counted in `status_counts` (`other` holds every status that is not completed, failed, cancelled or skipped, such as `running`) and stay out of the rate. |
| `duration_seconds` | Over `completed` and `failed` executions that have both timestamps. `p50` and `p95` use the nearest-rank method (the value at rank `ceil(fraction * n)` of the sorted durations); `max` is the plain maximum; `sample_count` is the number of durations used. All `null` (count 0) when there are none. |
| `tokens.<kind>` | Per kind (`input`, `output`, `cache_creation`, `cache_read`, `thinking`): `total` and `mean` over executions that reported the kind, and `reported_count`. A NULL is "not reported" and is excluded, never counted as 0; `mean` is `null` when nothing reported it. |
| `tokens.total` | Sums the five kinds per execution, over executions that reported at least one kind. |
| `cost` | Total and mean of the verbatim `reported_cost` over executions that reported one, with `reported_count`; `total` and `mean` are `null` ("not reported") when none did. No pricing is applied. |
| `retry_rate` | Share of executions with `attempt > 1`; `null` for an empty set. |
| `watchdog_recovery_rate`, `watchdog_recoveries` | Share of executions whose run and node have an engine incident with `attempts > 0`, and the summed attempts. This is the predicate behind `watchdog_recoveries` in `node_history.get`, so the rate and the detail never disagree. |

Rates and means are floats rounded to 4 decimals; durations are rounded to 3 decimals.

`node_history.compare` -- request `{"type": "node_history.compare", "project_id": "...",
"identity": "...", "hash_a": "...", "hash_b": "...", "filters": {...}, "min_sample": 5}`.
`filters` and `min_sample` are optional; `filters` takes the `node_history.list` names except
`definition_hash` (the two hashes select the sides). Each of `hash_a` and `hash_b` is a full
hash or a prefix, resolved within the identity and project; a prefix that matches more than one
distinct hash is rejected as ambiguous. `min_sample` defaults to the server's
`analytics_min_sample` (5; see [configuration](configuration.md#node-history-retention-server))
and must be a positive integer. Response:

```json
{
  "type": "node_history_comparison",
  "node_identity": "pack:pipeline/node",
  "min_sample": 5,
  "a": {"hash_prefix": "demo-hash-a", "definition_hash": "<full hash>", "aggregates": {"...": "metric block"}},
  "b": {"hash_prefix": "demo-hash-b", "definition_hash": "<full hash>", "aggregates": {"...": "metric block"}},
  "delta": {
    "failure_rate": {"absolute": -0.0833, "relative": -0.5},
    "duration_seconds.p95": {"absolute": -0.4, "relative": -0.0899}
  },
  "reason": null
}
```

`definition_hash` is the resolved full hash, or `null` when nothing matched the prefix; a hash
with no executions is a side with `execution_count` 0. `delta` maps a metric path to
`{"absolute", "relative"}` for `failure_rate`, `duration_seconds.p50`, `duration_seconds.p95`,
`duration_seconds.max`, `tokens.input.mean`, `tokens.output.mean`, `tokens.cache_creation.mean`,
`tokens.cache_read.mean`, `tokens.thinking.mean`, `tokens.total.mean`, `cost.mean`, `retry_rate`
and `watchdog_recovery_rate` (the example above shows two of them). `absolute` is B minus A and
`relative` is `absolute / A`, `null` when A is 0; a metric that is `null` on either side has
`{"absolute": null, "relative": null}`.

When either side has fewer executions than `min_sample`, `delta` is `null` and `reason` is a
sentence naming the short side(s), their execution counts and the minimum, for example `side B
has 3 executions, below the minimum sample of 5`, or `side A has 2 executions and side B has 3
executions, below the minimum sample of 5` when both are short. A client shows both sides'
values and the reason verbatim, with no delta. `reason` is `null` whenever `delta` is present.

`pipeline_analytics.rollup` -- **deprecated**: superseded by
[`pipeline_audit.get`](#pipeline-audit-pipeline_auditget) and removed once the client requirement
ships; it still answers until then. Request `{"type": "pipeline_analytics.rollup", "project_id":
"...", "pipeline_id": "...", "started_after": "...", "started_before": "...", "sort_by":
"total_tokens"}`. `started_after`, `started_before` and `sort_by` are optional; the two bounds
are strings compared inclusively against each execution's start timestamp, as the listing's
filters of the same name are. Response:

```json
{
  "type": "pipeline_analytics_rollup",
  "pipeline_id": "...",
  "sort_by": "total_tokens",
  "nodes": [
    {"node_identity": "pack:pipeline/node", "sub_run_depth": 0, "aggregates": {"...": "metric block"}}
  ]
}
```

The rollup covers the runs whose pipeline is `pipeline_id`, at every sub-run depth: a node of a
sub-pipeline is a row of its root run, so it appears with the lowest `sub_run_depth` observed for
that identity. `runs.parent_run_id` is not walked, so a run linked to the pipeline only through
watch-handoff lineage is not folded in; executions without a node identity are skipped. `nodes`
is sorted descending by `sort_by` -- `total_tokens` (the default; `aggregates.tokens.total.total`),
`failure_rate` or `p95_duration` (`aggregates.duration_seconds.p95`) -- with rows that have no
value last and ties broken by `node_identity`. A `pipeline_id` that is not registered in the
project, or a range whose `started_after` is later than `started_before`, answers an empty
`nodes` list rather than an error, so a client cannot probe another project's pipelines.

Errors: a missing `project_id`, `identity`, `hash_a`, `hash_b` or `pipeline_id`, or a `filters`
that is not an object, answers `{"type": "error", "message": "...", "field": "<name>"}`, as the
node-history listing does. An invalid value (an unknown filter name, an ambiguous hash prefix,
`definition_hash` inside comparison `filters`, a non-positive or non-integer `min_sample`, an
unknown `sort_by`, a non-string `started_after` or `started_before`) answers `{"type": "error",
"code": "invalid_request", "message": "..."}` and computes nothing.

### Pipeline audit (`pipeline_audit.get`)

REQ-PIPELINE-151. Audits one pipeline over its last terminal runs from the recorded node-run
history alone: it starts no model and stores nothing. `PUBLIC` stability, `read` capability,
scoped by `project_id`. Request `{"type": "pipeline_audit.get", "project_id": "...",
"pipeline_id": "...", "last_runs": 20, "started_after": "...", "started_before": "..."}`.
`last_runs`, `started_after` and `started_before` are optional. Without a window the newest 20
terminal runs are audited; with a window the window selects the runs and `last_runs`, when given,
only caps it. Replay runs are excluded, and a pipeline that is not in the project audits as zero
runs. Response:

```json
{
  "type": "pipeline_audit",
  "pipeline_id": "...",
  "min_sample": 5,
  "thresholds": {"shift_relative": 0.5, "overlap_margin": 0.25, "low_variation_share": 0.5},
  "runs": [{"run_id": "...", "run_number": 7, "start_timestamp": "...", "status": "completed"}],
  "nodes": [{"node_identity": "pack:pipeline/node", "sub_run_depth": 0, "...": "per-node block"}],
  "findings": [
    {"kind": "no_op_unread_output", "category": "no_earn_place", "node_identity": "...",
     "summary": "...", "figures": {}, "node_run_ids": ["..."], "run_ids": ["..."]}
  ],
  "suspects": [
    {"rank": 1, "kind": "...", "category": "inconsistency", "node_identity": "...",
     "node_run_ids": ["..."], "run_ids": ["..."], "total_cost": 0.0}
  ]
}
```

Each node carries its metric aggregates, every execution (retry attempts of one node are listed
under one identity), a pack-revision trend with the shifts across revision boundaries, and the
declared nodes that never executed. Finding kinds, by category: `inconsistency` --
`same_inputs_different_result`, `failure_passed_on_retry`, `overlap_failure_rate`; `no_earn_place`
-- `no_op_unread_output`, `low_output_variation`, `never_executed`. A check that needs a sample
stays silent below `min_sample`. `suspects` ranks the findings: inconsistency before no-earn-place,
then by executions cited (descending), the node's total cost (descending) and the node identity.
`thresholds` echoes the constants the checks used.

Errors: a missing `project_id` or `pipeline_id` answers `{"type": "error", "message": "...",
"field": "<name>"}`; a non-positive or non-integer `last_runs`, or a non-string `started_after` or
`started_before`, answers `{"type": "error", "code": "invalid_request", "message": "..."}`.

### Deep audit (`deep_audit.plan`, `deep_audit.approve`, `deep_audit.get`, `deep_audit.list`)

REQ-PIPELINE-152. A deep audit has an auditor model judge chosen nodes of a pipeline across their
recorded executions, and it spends tokens only once a person approved a stored plan. The four
verbs are `PUBLIC` stability and scoped by `project_id`: `deep_audit.get` and `deep_audit.list` need
the `read` capability, `deep_audit.plan` (every call stores a plan) and `deep_audit.approve` (the one call that
starts a paid run) the `trigger` capability. The `artalized deep-audit` command and add-ons use the same verbs.

`deep_audit.plan` -- request `{"type": "deep_audit.plan", "project_id": "...", "pipeline_id":
"...", "nodes": ["pack:pipeline/node"], "suspects": false, "rejudge": ["pack:pipeline/node"],
"last_runs": 20}`. Name the `nodes` to judge, or set `suspects` to take the ranked suspects of the
pipeline audit; naming neither is refused. `nodes` and `rejudge` are lists of non-empty strings; any
other value answers `invalid_request` with the `field`. `rejudge` plans a node whose current definition already
has a verdict. The plan is built from recorded history, calls no model, starts nothing and is
stored as `proposed`. Reply `{"type": "deep_audit_plan", "plan": {...}}`; the record carries `id`
(the `deep_audit_id`), `status`, `cap_tokens` (the estimate, in measured tokens), `plan` (per node:
the executions chosen and why, each with `missing_evidence` (what it should have recorded and lacks),
the evidence sources, the `scopes` to judge, the `withheld_scopes` and `estimate_tokens` with its
basis, plus the nodes `already_judged` with their `verdict_ids`, `withheld_scopes` and
`in_progress_deep_audit_ids` (the approved deep audits still judging them); a withheld scope is
`{"scope", "reason"}` and cannot be judged yet, such as efficiency below `analytics_min_sample`
recorded executions; a source carries `size`, the characters the auditor reads, `full_size`, its
`digest` and `changed_since_run`, which is `null` when that cannot be determined),
`evidence_fingerprint` and `not_covered` (a requested node with no executed run in the window,
whose executions all lack recorded evidence, a node type or a definition hash, or that is a
`pipeline` call node).

`deep_audit.approve` -- request `{"type": "deep_audit.approve", "project_id": "...",
"deep_audit_id": "...", "drop": ["pack:pipeline/node"], "cap_tokens": 1500}`. `drop` and
`cap_tokens` are optional; the cap can only be lowered from the plan's estimate and defaults to the
estimate of the nodes that remain. Replies `{"type": "deep_audit_approval", "status": "running" |
"superseded", "plan": {...}}`. `running` means the auditor run started with the approved cap. When
the audited runs, a node definition, an evidence source or the judged state of a node changed since
the plan was built, nothing is dispatched: the old plan becomes `superseded` and the reply is `superseded` with a rebuilt `proposed` plan (a new
`id`) for the person to approve again. A refusal -- an unknown plan or one of another project, a
plan that is not `proposed`, a `drop` that is not a list of non-empty strings, an unknown `drop` node, nothing left to judge, or a `cap_tokens` that
is not a non-negative integer or is above the estimate -- answers `{"type": "error", "code":
"invalid_request", "message": "...", "field": "..."}`; an auditor pipeline that cannot be started
answers `code: "unavailable"` and marks the plan `failed`. During a server upgrade the answer is
`code: "upgrade_in_progress"` and the plan stays `proposed`.

`deep_audit.get` -- request `{"type": "deep_audit.get", "project_id": "...", "deep_audit_id":
"..."}`. Reply `{"type": "deep_audit", "deep_audit": {...}}`: the stored record plus `costs` (the
measured tokens per auditor session), `measured_tokens` (their total, `null` when no session
reported usage), `verdicts` (the deep verdicts written, each with its `verdict_id`, its `node_identity` and the
executions it judged) and `not_covered` (every planned node that was
dropped, skipped by the engine, without a readable result, without storable verdicts or not reached, with the reason). `status` is one of `proposed`,
`approved`, `running`, `completed`, `failed`, `superseded`.

`deep_audit.list` (REQ-UI-138) -- request `{"type": "deep_audit.list", "project_id": "...",
"pipeline_id": "...", "limit": 20}`. It only reads: it plans, approves and starts nothing. `limit` is
optional and bounds `deep_audits` alone; it defaults to 20, and more than 100 is taken as 100.
Response:

```json
{
  "type": "deep_audit_list",
  "pipeline_id": "...",
  "deep_audits": [
    {"id": "...", "status": "completed", "status_reason": null, "superseded_by": null,
     "cap_tokens": 1800, "approved_cap_tokens": 1500, "node_count": 2,
     "created_at": "...", "updated_at": "...", "measured_tokens": 1320}
  ],
  "standing_verdicts": [
    {"node_identity": "pack:pipeline/node", "definition_hash": "...",
     "verdicts": [{"scope": "fit", "scope_version": 1, "verdict": "finding", "severity": "warn",
                   "deep_audit_id": "..."}]}
  ]
}
```

`deep_audits` holds the pipeline's plans and audits, newest first, without their content: read one
with `deep_audit.get`. `node_count` counts the planned nodes, also those dropped at approval, and
`measured_tokens` is `null` when no session reported usage.

`standing_verdicts` has one entry per node whose current definition has a deep verdict, whatever
deep audit wrote it and however old that is. The current definition is the one the node ran with last
in the runs `pipeline_audit.get` reads by default, so a node leaves the list once a finished run
executed a changed definition. Per scope it is the verdict a new plan would reuse, at the scope's current
version; an `unauditable` verdict only shows where no deep audit judged that scope. A pipeline that
is not in the project answers with two empty lists. A missing `project_id` or `pipeline_id` answers
as in `pipeline_audit.get`, and a `limit` that is not a positive integer answers
`code: "invalid_request"`.

### Audit patches (`audit_patches.plan`, `audit_patches.approve`, `audit_patches.get`, `audit_patches.list`)

REQ-PIPELINE-109. Turns findings of a deep audit into patched copies of their nodes and proves each
one by replaying the executions the finding rests on, original against patched. Tokens are spent
only once a person approved a stored plan. The four verbs are `PUBLIC` stability and scoped by
`project_id`: `audit_patches.get` and `audit_patches.list` need the `read` capability,
`audit_patches.plan` (every call stores a plan) and `audit_patches.approve` (the one call that starts
paid runs) the `trigger` capability. The `artalized audit-patch` command and add-ons use the same
verbs.

`audit_patches.plan` -- request `{"type": "audit_patches.plan", "project_id": "...",
"deep_audit_id": "...", "verdict_ids": ["..."]}`. The verdict ids are those of the `verdicts` that
`deep_audit.get` returns. It calls no model and starts nothing. Reply `{"type": "audit_patch_plan",
"plan": {...}}`; the record carries `id` (the `plan_id`), `status` (`proposed`), `cap_tokens` (the
estimate) and `plan`:

- `findings`: per finding that can be patched, its `patchable_files`, the `estimate` per step with
  its basis, `estimate_tokens`, and its `executions`, each with a `preflight` of the replay.
  `can_be_proven` is false when a `preflight.outcome` is not `ready` (`refused`, `mock_substitute`
  or `definition_differs`): such a patch can only end `unproven`, so consider dropping it.
- `not_patched`: the findings that cannot be patched, each with its `reason`. They cost nothing.

`audit_patches.approve` -- request `{"type": "audit_patches.approve", "project_id": "...",
"plan_id": "...", "drop": ["<verdict id>"], "cap_tokens": 9000}`. `drop` and `cap_tokens` are
optional; the cap can only be lowered from the plan's estimate and defaults to the estimate of the
findings that remain. Reply `{"type": "audit_patch_approval", "plan": {...}}` with the `running`
plan. The work goes on after the reply; read its outcome with `audit_patches.get`.

`audit_patches.get` -- request `{"type": "audit_patches.get", "project_id": "...", "plan_id":
"..."}`. Reply `{"type": "audit_patch_plan", "plan": {...}}`: the stored record plus `patches`, one
per approved or not patched finding. Each is the entry `audit_patches.list` returns, with two more
fields:

- `patch`: what the author returned, `null` before that. `assets` maps a file name to its new text;
  `reason`, `regression_test`, `absent_reason` (why there is no test) and the test `results` go with it.
- `costs`: per paid step its `kind` (`author`, `replay` or `judge`), `state`, `run_id`,
  `comparison_id`, `estimate_tokens`, `measured_tokens` and `charged_tokens` (what counts toward the
  cap).

The plan's `status` is one
of `proposed`, `approved`, `running`, `completed`, `failed`. A patch is `authoring`, `replaying` or
`judging` while it is in progress and ends as `proven`, `unproven` or `not_patched`.

`audit_patches.list` -- request `{"type": "audit_patches.list", "project_id": "...",
"deep_audit_id": "..."}`, or `run_id` instead of `deep_audit_id`. A run's patches are those whose
finding rests on one of its executions. It only reads. Response:

```json
{
  "type": "audit_patches_list",
  "deep_audit_id": "...",
  "run_id": null,
  "audit_patches": [
    {"patch_id": "...", "plan_id": "...", "deep_audit_id": "...", "verdict_id": "...",
     "node_identity": "pack:pipeline/node", "scope": "correctness", "status": "proven",
     "reason": null, "comparison_ids": ["..."], "decision": {"...": "the figures compared"},
     "finding_path": "...", "execution_node_run_ids": ["..."],
     "integration": {"status": "merged", "reason": null, "run_id": "...",
                     "run_status": "completed", "commit": "...", "merged_at": "..."},
     "definitions": {"before_hash": "...", "after_hash": "...", "before": {}, "after": {},
                     "delta": {}, "reason": null},
     "created_at": "...", "updated_at": "..."}
  ]
}
```

- `decision` holds, per execution, the samples, failures, `median_tokens` and verdict of the
  `original` and the `patched` side. It is `null` for a patch that was never compared, and a figure
  that was not measured is `null`. Read a comparison itself with
  `node_history.replay_comparison.get`.
- `integration` is `null` when there is nothing to report. Its `status` is `merged`, `starting`,
  `started` or `not_started` (with the `reason`). A merge started by hand is found too.
- `definitions` is `null` until the patch is merged. It then compares the judged definition with the
  newest one the node ran under in a run started after the merge. `delta` stays `null`, with the
  `reason`, until such a run exists and both sides have `analytics_min_sample` executions. Another
  change to the node installed in the same period is part of the delta.

Errors: a missing `project_id`, `deep_audit_id` (of `plan`) or `plan_id` answers as in
`pipeline_audit.get`. Any other refused argument answers `{"type": "error", "code":
"invalid_request", "message": "...", "field": "..."}`: an unknown id, a verdict that already has a
patch that is proven or in progress, a plan that is not `proposed`, nothing left to patch, a malformed
`drop` or `cap_tokens`, or a `list` that names both ids or neither. A plan or deep audit of another
project answers like an unknown one, and `list` answers an unknown id with an empty list. An author
pipeline that cannot be started answers `code: "unavailable"` and marks the plan `failed`. During a
server upgrade `approve` answers `code: "upgrade_in_progress"` and the plan stays `proposed`.

### Node replay (`node_history.replay`, `node_history.replay_comparison.get`, `node_history.replay_comparisons.list`)

REQ-PIPELINE-108. Re-runs one recorded node execution with its recorded inputs, against the
installed definition (side A) and against the same definition with an optional patch overlay
(side B), in an isolated replay run, and stores the comparison. The three verbs are `PUBLIC`
stability, scoped by `project_id`: `node_history.replay` needs the `trigger` capability, the other
two `read`. The `artalized replay` command and the UI launch dialog use the same verbs.

`node_history.replay` -- request:

```json
{
  "type": "node_history.replay",
  "project_id": "...",
  "node_run_id": "...",
  "samples": 3,
  "patch": {"prompt": "Summarise in one sentence.", "assets": {"scripts/check.sh": "echo ok"}}
}
```

`samples` is the number of samples per side for a node that samples (`agent`, `review` and an
`agent_router` node whose binding invokes an AI tool); it defaults to `replay_default_samples` (3) and
must be an integer from 1 to `replay_max_samples` (20), both in `~/.artalized/config.toml` under
`[server]`. A value outside that range is rejected, never clamped. A deterministic node (`script`,
an in-process `agent_router` node) takes one sample per side whatever `samples` says.
`patch` is optional: `prompt` replaces the node's inline prompt and `assets` maps a pack-relative
path of the node's script, `prompt_file`, `context.md`, `contract.json` or helper script to replacement text. The
installed pack is never written; the patch is stored as a history blob owned by the comparison and
gives side B its own definition hash. Response:

```json
{
  "type": "node_history_replay",
  "replay_run_id": "...",
  "comparison_id": "...",
  "samples_per_side": 3,
  "dispatch_class": "sampled",
  "definition_hash_a": "<full hash>",
  "definition_hash_b": "<full hash>"
}
```

The replay run is an ordinary run row with `trigger_source: "replay"`; `runs.list`, `runs.get` and
the `run_state_changed` frames carry `replay_of: {"node_run_id", "node_identity", "run_id"}` and, once
created, `replay_comparison_id` for it (and for no other run). `runs.cancel` cancels it like any run.
Without a patch `definition_hash_b` equals `definition_hash_a`.

Errors reply `{"type": "error", "code": "<code>", "message": "...", "field": "<name>"}` (`field` only
for an input error) and create no run and no comparison row:

| `code` | Meaning |
| ------ | ------- |
| `invalid_input` | `samples` is not an integer from 1 to the configured maximum; the message names the maximum |
| `not_found` | the execution does not exist in the project |
| `node_not_replayable` | the node is not a node of the pipeline as installed now, or the pipeline no longer starts |
| `no_replay_snapshot` | the execution predates replay-snapshot capture |
| `snapshot_pruned` | retention pruned the execution's replay snapshot |
| `structural_node` | a `start`, `watch`, `merge`, `fan_out` or `pipeline` node |
| `source_not_terminal` | the execution is still running |
| `external_without_recorded_responses` | an `external` node with neither recorded tool results nor a `mock` binding profile |
| `workspace_diff_not_applicable` | the recorded uncommitted diff does not apply at the recorded commit (worker-side) |
| `workspace_commit_unavailable` | a `workspace` node recorded no execution-root commit, or the checkout no longer knows it (the first is caught before launch) |
| `patch_not_applicable` | a malformed patch, a prompt patch on a node with no inline prompt, or an asset the node may not replace |

A refusal that only the worker can detect is stored instead: the comparison ends `refused` (or
`failed`) with its `refusal_reason` and the replay run fails with the same text.

`node_history.replay_comparison.get` -- request `{"type": "node_history.replay_comparison.get",
"project_id": "...", "comparison_id": "..."}`. Response `{"type": "node_history_replay_comparison", ...}`:

```json
{
  "type": "node_history_replay_comparison",
  "id": "...",
  "project_id": "...",
  "replay_run_id": "...",
  "source_node_run_id": "...",
  "node_identity": "pack:pipeline/node",
  "definition_hash_a": "<full hash>",
  "definition_hash_b": "<full hash>",
  "patch_blob": "blob:sha256:...",
  "dispatch_class": "sampled",
  "samples_per_side": 3,
  "status": "completed",
  "refusal_reason": null,
  "fidelity": {"served_model": {"status": "exact", "detail": "served model 'claude-...'"}},
  "distribution": {
    "a": {
      "sample_count": 3,
      "total_tokens": {"min": 90, "median": 100, "p95": 110, "max": 110},
      "duration_seconds": {"min": 1.0, "median": 1.2, "p95": 1.9, "max": 1.9},
      "outcomes": {"completed": 3}
    },
    "b": {"...": "same shape"}
  },
  "output_diff": null,
  "created_at": "2026-11-09T10:00:00.000000Z",
  "completed_at": "2026-11-09T10:00:09.000000Z",
  "samples": [
    {
      "side": "a",
      "sample_index": 0,
      "node_run_id": "...",
      "outcome": "completed",
      "total_tokens": 100,
      "reported_cost": 0.002,
      "duration_seconds": 1.2,
      "output": "..."
    }
  ],
  "source_execution": {"...": "the node_history.get detail of the source, or null once it is gone"}
}
```

`status` is `pending`, `running`, `completed`, `failed` or `refused`. `fidelity` reports, per snapshot
part (`rendered_prompt`, `resolved_inputs`, `offered_context`, `served_model`, `session_transcript`,
`workspace`, `external_responses`, `hitl_replies`), whether it was reproduced `exact`ly, `substituted`
or `not_reproduced`. A sampled node has `distribution` and no `output_diff`; a deterministic node has an
`output_diff` (unified diff of side A against side B) and no `distribution`. A sample's `outcome` is
`completed`, `failed`, `hitl_diverged` (it asked a human more questions than the recording holds) or
`refused`. Each sample is also a node-run row under the replay run, so its tokens and cost are attributed
to that run. An unknown or out-of-project id answers `code: "not_found"`.

`node_history.replay_comparisons.list` -- request `{"type": "node_history.replay_comparisons.list",
"project_id": "...", "identity": "...", "hash_a": "...", "hash_b": "..."}`; `hash_a` and `hash_b` are
optional exact filters. Response `{"type": "node_history_replay_comparisons", "node_identity",
"comparisons": [...]}`, newest first, each comparison as above without `samples` and
`source_execution`.

`node_history.compare` also answers `replay_comparisons`: the stored comparisons whose pair of
definition hashes equals the compared pair in either order, so the before/after view shows the replay
next to the measured executions. The aggregate comparison itself still leaves replay runs out.

### Node interactions (`runs.interactions`)

REQ-PIPELINE-090. Returns the ordered per-turn timeline of one node invocation.
Request: `{"type": "runs.interactions", "project_id": "...", "run_id": "...", "node_id": "...", "attempt": 1}`;
`attempt` defaults to the node's latest attempt.

Response: `{"type": "run_interactions", "run_id", "node_id", "attempt", "turns": [...]}` where each
turn is `{"turn_index", "turn_kind", "prompt_source", "tool_name", "cache_read_tokens",
"cache_write_tokens", "input_tokens", "output_tokens", "sub_agent"}`. `turn_kind` is `human_prompt`
(the node prompt, `prompt_source: "node_prompt"`, or a HITL reply, `"hitl_reply"`) or
`tool_round_trip` (labeled by `tool_name`, the MCP fully-qualified name as emitted).

REQ-PIPELINE-119. A turn's tokens are the final figures of its own message, so the output,
cache-read and cache-write figures of all the turns sum to the invocation's own usage. A helper
agent (a sub-agent dispatched through the Agent or Task tool) is never folded into the turn that
dispatched it: each of its messages is a turn of its own whose `sub_agent` is
`{"tool_use_id", "type", "parent_turn_index"}` (the dispatching tool use, the sub-agent's type, and
the `turn_index` of the main-agent turn that dispatched it). `sub_agent` is `null` on a main-agent
turn, including on a turn recorded before the marker existed. A sub-agent's turns number their own
`turn_index` from 0 and are listed after every main-agent turn, so main-agent turn 0 stays the node
prompt turn. Clients that describe the node's own agent read the turns whose `sub_agent` is `null`;
the UI turn table instead lists each sub-agent turn directly under its `parent_turn_index` turn,
labeled `sub-agent: <type>`. When the sub-agent's own transcript cannot be read, its turns carry
only the messages the stream surfaced and the engine warns on stderr.

### Run failure fields

`failure_reason` and `failure_kind` accompany every `run_state_changed` broadcast and
appear on the run object returned by `runs.get` and `runs.list`. Both are `null` unless
the run reached the terminal `failed` status or, with kind `verdict_failed`, the terminal
`incomplete` status; a client must not assume a non-null value just because a broadcast arrived.

`failure_reason` is operator-facing text naming the actual cause — the failing node and
its captured error output, or a startup-validation message. It is redacted for
secret-shaped fragments and capped at 4000 characters with a `... [truncated]` marker, so
it is safe to render verbatim but is not a complete log.

`failure_kind` is the machine-readable classification. Clients should switch on it rather
than pattern-matching `failure_reason` prose:

| Value | Meaning |
|-------|---------|
| `configuration_error` | The pipeline refused to start — startup validation rejected the configuration. Nothing executed. |
| `node_failure` | A node failed during execution. `failure_reason` names the node and carries its error output. |
| `timeout` | The runner terminated the run for exceeding its execution time budget. No node reported a failure. |
| `subprocess_died` | The engine subprocess crashed without producing any captured reason. Reserved for exactly this case. |
| `verdict_failed` | The run ended `incomplete` (REQ-PIPELINE-112): every node ran without an error, but the node the pipeline declares through `delivery_verdict:` reported `fail`. `failure_reason` reads `<node>: <reason>`. |
| `halted` | The run ended `incomplete` (REQ-PIPELINE-126): a node declaring `ends_run: {status: halted, message}` ended it, a deliberate stop that delivers nothing. `failure_reason` is the node's message. |
| `worktree_locked` | The run was refused because another active run holds its git worktree. `failure_reason` names the holding run id. Not retried. |

Treat the set as open: a client encountering an unrecognized value should surface it
rather than discard it, since new kinds may be added without a breaking API change. A
`null` kind means the run predates the classification or was failed by a path that does
not classify.

#### `validation_errors`

A run refused at startup (`failure_kind: configuration_error`) also carries the refusal as
structured data, so a client never parses `failure_reason` to show a fix next to a reason.
The field is on the run object returned by `runs.get` and `runs.list`:

```json
"validation_errors": [
  {
    "reason": "node 'classify': model 'fast' is not among the platform default tiers ...",
    "remedy": "use one of haiku, sonnet, opus or add the alias to .artalized/llm_model_mapping.json"
  }
]
```

- It is a list with one `{reason, remedy}` object per startup validation error, in the order
  the engine collected them. `reason` is the same text that appears in `failure_reason`;
  `remedy` is the action that fixes it. An error with no specific remedy carries the generic one
  ("Fix the pipeline configuration named in the error; for a pack pipeline, update or reinstall
  the pack.").
- It is `[]` for every run that was not refused at startup, and for a run recorded before the
  field existed; the field is always present on those two responses.
- Each `reason` and `remedy` is redacted for secret-shaped fragments and capped like
  `failure_reason` before it is stored, so it is safe to render verbatim.
- `failure_reason` stays the joined message, for clients that predate the field.

### Run ending fields

A node that declares `ends_run: {status, message}` (REQ-PIPELINE-126) ends the run with a declared
`status` (`completed`, `halted` or `failed`) and a `message`. The run object returned by `runs.get`
and `runs.list`, and every `run_state_changed` broadcast, carries both as `end_status` and
`end_message`; both are `null` for a run no node ended. A `halted` ending settles the run as the
terminal `incomplete` status with `failure_kind: halted`; a `failed` ending fails the run with
`failure_reason` equal to the message. Clients display `end_message` as the run's outcome line.

### Run resolved configuration

A run of a pipeline that declares config settings (REQ-PIPELINE-055) carries `resolved_config`
(REQ-PIPELINE-141) on the run object returned by `runs.get` and `runs.list` and on every
`run_state_changed` broadcast: `{"<pipeline id>": {"<setting id>": {"value": "<text>", "origin":
"override" | "workspace" | "default" | "engine"}}}`, one entry per pipeline of the run tree that
declares settings or resolved an assistant backend. `workspace` means the value came from a file the
pack's `config_sources` names. `engine` marks a setting only the engine provides (REQ-PIPELINE-144):
`engine.assistant`, the assistant backend name (`ai_tool`) of the binding the pipeline resolved,
recorded for a pipeline that resolved one. The key is
absent for a run that resolved none. The values are stored and returned as **plain text**: a pack
must not map a secret in `config_sources`, because every client that can read the run reads the
value.

A run whose pack declares `config_sources` also carries `config_source_files`
(REQ-PIPELINE-141): `{"<pack>": [{"file": "<path>", "status": "included" | "excluded" | "absent",
"reason": "<text>", "scope": "<label>"}]}`, one entry per declared file in overlay order. `excluded`
means a condition of the file did not hold (the reason names it and the value it saw), so the file was
never read; `absent` means the file does not exist; `scope` appears only when the pack states one. A file
the pack declares with `locations` also carries `path` (the file it was read from: workspace-relative for
an in-tree location, an absolute path for a companion one) and `kind` (`in-tree` or `companion`) once it
is `included`. The key is absent for a run of a pack that declares no sources.

A node's retry budget taken from a setting (`retry.max_attempts: {setting, offset}`,
REQ-PIPELINE-145) is returned beside it as `retry_budgets`: `{"<pipeline id>": {"<node id>":
{"setting": "<setting id>", "offset": 1, "value": "<the setting's text for the run>",
"max_attempts": 3}}}`, where `max_attempts` is the number of additional attempts the engine
resolved when the run started. The key is absent for a run with no such budget.

### Node run prompt resolution

Each node run in `runs.get` carries `prompt_resolution` (REQ-PIPELINE-143): `null` when the AI
node's instruction text carried no config region and no config site, otherwise
`{"regions": [...], "substitutions": [...], "warnings": [...]}`, as the engine resolved them from the
run's resolved settings when the node started.

- `regions` has one entry per arm of every region at every level, in text order: `{"source":
  "prompt" | "additional_context" | "bundle" | "reference", "region": 1, "parent": null | {"region": 1, "branch":
  "if"}, "branch": "if" | "elif" | "else", "condition": "<upstream condition text>" | null,
  "kept": true, "reason": null | "condition_false" | "earlier_arm_kept" | "enclosing_arm_dropped",
  "reads": {"<setting id>": "<value>"}}`. `reads` holds the value of each key the condition read
  (empty for an arm that was not evaluated).
- `substitutions` has one entry per substituted site: `{"source": ..., "setting": "<setting id>",
  "reference": "${config.<id>}", "value": "<text, at most 512 characters>", "truncated": false}`.
- `warnings` holds upstream's unbalanced-fence diagnostic when one applies.

A `script` node's `reference:` text (REQ-PIPELINE-143) resolves when the Agent Watchdog's repair
reads it, after the node failed, so the failed node run's record gains entries with `source:
"reference"`; each repair cycle replaces them rather than adding to them.

The values are plain text: a pipeline must not reference a setting that holds a secret. A node run
a continuation reuses carries its source's record.

### Run supervision fields

Two additive fields on the `runs.get` run object let a client supervise a run without reading engine
logs. Both were added in public API version `1.10.0-alpha`, and both keys are always present.

| Field | Type | Meaning |
|-------|------|---------|
| `node_runs[].last_output_at` | string (ISO-8601, UTC) or `null` | When the node run last wrote an output chunk, headline chunks included. `null` when the node run has written none, and for a node that produces no streamed output (a script node, a completed `begin`). A supervisor treats a running node whose `last_output_at` has not moved for its threshold as having made no progress. It is the newest chunk of the whole node run, not of the bounded `output_chunks` list the same entry carries. |
| `watchdog` | object or `null` | The run's recorded Agent Watchdog state: `{"enabled": <bool>, "active": <bool>, "inactive_reason": <string>\|null}`. `enabled` is whether the pipeline declares an enabled `watchdog:` block, `active` whether the engine could run it for this run, and `inactive_reason` names why not (for example the pack that carries the recovery skill is absent). `null` for a pipeline with no `watchdog:` block and for a run recorded before the state was persisted. |

```json
// Captured from a real server: runs.get of a running run paused at a dialog, and of a run
// whose pipeline declares a watchdog (trimmed to the new fields)
{ "type": "run", "run": { "status": "running",   "watchdog": null,
    "node_runs": [ { "short_id": "begin",    "status": "completed",  "last_output_at": null },
                   { "short_id": "converse", "status": "hitl_needed", "last_output_at": null } ] } }

{ "type": "run", "run": { "status": "completed",
    "watchdog": { "enabled": true, "active": true, "inactive_reason": null },
    "node_runs": [ { "short_id": "narrate", "status": "completed",
                     "last_output_at": "2026-12-01T17:19:16.650752Z" } ] } }
```

## Run Pause and Resume (`runs.pause` / `runs.resume`)

Run-scoped pause: stops the pipeline engine's dispatch loop from starting any new node and
suspends every currently-running node's subprocess, without cancelling the run. Distinct from
[Debug Pause/Restart Messages](#debug-pauserestart-messages) below, which suspends ONE node in
debug mode and is not affected by `runs.resume` — a node paused via `debug.pause_node` stays
suspended until `debug.patch_and_resume` continues it, even while the rest of its run is paused
and resumed by these verbs. Both `PUBLIC` stability, `trigger` capability, scoped by `project_id`
+ `run_id` (the same addressing as [`runs.cancel`](#pipeline-messages)).

```json
// Request
{ "type": "runs.pause", "run_id": "<uuid>", "project_id": "<uuid>" }

// Response
{
  "type": "runs.pause_ok",
  "run_id": "<uuid>",
  "status": "paused",
  "suspended_node_run_ids": ["<uuid>", "..."]
}
```

```json
// Request
{ "type": "runs.resume", "run_id": "<uuid>", "project_id": "<uuid>" }

// Response
{
  "type": "runs.resume_ok",
  "run_id": "<uuid>",
  "status": "running",
  "resumed_node_run_ids": ["<uuid>", "..."],
  "respawned": false
}
```

`runs.pause` writes `runs.status = "paused"` FIRST, so the engine's own dispatch-loop gate (which
polls this same status) stops starting new nodes before any subprocess is signaled, then suspends
every `running` node's process group with the same `SIGSTOP` primitive `debug.pause_node` uses
(REQ-PIPELINE-073) — a pid-less node (agent_router/merge, which executes in-process) is skipped, and it
does not create a `paused_nodes` record, which is how `runs.resume` tells a run-paused node apart
from a debug-paused one. `runs.resume` continues every run-paused node (`SIGCONT`) before writing
`runs.status = "running"`, which releases the engine's gate.

`paused` appears on `runs.get` and in `run_state_changed` exactly like any other run status; a
run-scope subscriber sees the push the moment either verb takes effect. Both verbs are idempotent:
pausing an already-`paused` run, or resuming an already-`running` one, replies `_ok` without
changing anything, mirroring how `runs.cancel` treats an already-terminal run as a no-op.

HITL behavior (AC-004): a node in `hitl_needed` is left alone by `runs.pause` — its open turn
stays answerable while the rest of the run is paused. An accepted reply is held rather than
dispatched until the run is resumed.

Agent Watchdog behavior (REQ-UI-114): a node in `recovering` is left alone by `runs.pause` the
same way -- its recovery cycle runs to its end and the node then takes its terminal state. A
restart-resume resets a node left `recovering` like any other in-flight node, and the startup
recovery sweep fails one left `recovering` by a crashed server, exactly as it fails a `running` one.

Restart behavior: if the server restarts while a run is paused, the startup recovery sweep leaves
it untouched (mirroring the `paused_nodes` survivability above); `runs.resume` respawns the engine
for the run (`"respawned": true`) rather than assuming a live process, completed nodes are skipped
on replay, and the node that was in flight when the server stopped re-executes.

Error responses:

| `code` | Meaning |
|--------|---------|
| `missing_field` (with `field`) | `run_id` or `project_id` was not supplied. |
| `not_found` | No run exists with the given `run_id`, or it does not belong to `project_id`. |
| `invalid_status` (with `run_id` and `status`) | `runs.pause` on a run that is not `running`, or `runs.resume` on a run that is not `paused` (excluding the idempotent no-op cases above). |
| `process_not_found` | A `runs.resume` target node's recorded pid has no live process (it died, or the server restarted before this run's engine respawned). The run is left `paused`. |

## Continuing a Failed or Cancelled Run (`runs.continue`)

`runs.continue` starts a new run, the **continuation**, from a run that ended `failed`,
`cancelled` or `incomplete`. The continuation reuses the recorded result of every node the platform can show is
still valid and runs the failed node and everything after it, also inside called pipelines. It is
a `PUBLIC` verb with the `trigger` capability, scoped by `project_id` + `run_id` (the addressing of
`runs.cancel`); the pack a pack-qualified grant must cover is the pack of the source run's
pipeline, as for `trigger_pipeline`. The continuation runs with no client connected.

```json
// Request
{
  "type": "runs.continue",
  "project_id": "<uuid>",
  "run_id": "<uuid of the failed, cancelled or incomplete run>",
  "rerun": ["<node id>", "..."],
  "dry_run": false,
  "accept_workspace_changes": false
}

// Response
{
  "type": "runs.continue_ok",
  "source_run_id": "<uuid>",
  "continuation_run_id": "<uuid>",
  "plan": [
    { "node_id": "first",  "decision": "reuse", "reason": null,     "source_node_run_id": "<uuid>" },
    { "node_id": "second", "decision": "rerun", "reason": "failed", "source_node_run_id": null },
    { "node_id": "call/inner", "decision": "rerun", "reason": "upstream_rerun", "source_node_run_id": null }
  ],
  "workspace_differences": [],
  "dry_run": false,
  "reused_existing": false
}
```

`rerun`, `dry_run` and `accept_workspace_changes` are optional. A run that ended `failed`
includes one failed by the startup recovery sweep. Any other status, `incomplete` included (such a
run has no failed node), is answered `invalid_status`.

**The continuation.** It is a new `runs` row with `parent_run_id` set to the source run and
marked as a continuation (`continuation_of` on `runs.get` and in run summaries); the source row
and its node runs are never modified. It inherits the source run's inputs, invocation context,
execution directory, resolved binding profile (the source run's `binding_profile`, so the chain
stays on one profile; a source run created before the profile was stored resolves like a fresh
launch and records the result), non-interactive flag and run options (`max_retries`,
`timeout_seconds`, audit), and the workspace origin of the chain's first run. Packs and the pipeline
are resolved as for a new run: startup validation runs again and a generated pack is generated from
the present workspace. A continuation that fails startup validation ends `failed` with
`configuration_error`, executes no node and can itself be continued. It runs on the source run's
branch and counts toward its pipeline's concurrency cap.

**The reuse plan.** A node's recorded result is reused only when its node run ended `completed`
in the source run (or was reused there), its definition hash equals the recorded one, its resolved
inputs equal the recorded ones, every node it reads from is reused and `rerun` does not name it.
Every other node runs, and a skipped node is decided again. A reused node executes nothing (no
subprocess, agent call, human interaction or usage row); `runs.get` shows it `completed` with
`reused_from_node_run_id` naming the source node run. Each plan entry carries one reason code
(`reason` is `null` for `reuse`; `node_id` is qualified `<node>/<inner>` inside a called pipeline):

| Reason | The node runs again because |
|--------|------------------------------|
| `failed` | its node run failed in the source run, or it declared the `ends_run` ending that failed the run. |
| `cancelled` | its node run was cancelled or still in flight when the source run ended. |
| `not_run` | the source run never ran it (or it was skipped). |
| `definition_changed` | its definition hash differs from the recorded one. |
| `input_changed` | its resolved inputs differ from the recorded ones. |
| `upstream_rerun` | a node it reads from runs again, or a node that the call of its pipeline reads from does. |
| `ended_run` | the source run ended `incomplete` and the ending left the node unrun. |
| `session_unavailable` | it owns a session a rerun node resumes (`context: shared`, `context: fork`, `base_session`) and the kept session store is gone; a node never starts a new session in place of a recorded one. |
| `region_incomplete` | it belongs to a fan-out region with a member that runs again; an incomplete region runs whole. |
| `requested` | the request names it in `rerun`. |
| `no_record` | the source run recorded no definition hash for it. |

When the failed node is inside a called pipeline, at any depth, the continuation enters the callee
again, applies the rule in the callee's scope, runs from its failed node and continues the callers;
a completed `pipeline` node is reused as one result; a callee `ends_run` ends the continuation as it
ends a first run. When a node that the calling node reads from runs again, nothing recorded inside
the called pipeline is reused (`upstream_rerun`): it works on what that node leaves behind, such as
a commit, which its inputs do not show. Recorded results hold for the first round of a `retry:`
region only: when the region goes round again in the continuation, every node of it executes,
called pipelines included. A bounded `retry:` region continues with the retries the source run left unused, except after an
`incomplete` source run, where a region that runs again starts with its full budget. A script node reads
which run's budget it spends from `ARTALIZED_RETRY_BUDGET_RUN_ID`.
`plan_unavailable` carries the startup-validation message when the pipeline no longer validates
(the plan is then empty).

**Session stores.** The session store of a `failed`, `cancelled` or `incomplete` run is kept after the engine
exits under `<config_root>/runs/<run_id>/`, without the copy of the operator's credentials. It is
removed when the chain ends `completed` and when the source run's history is pruned.

**The workspace.** When a run ends `failed`, `cancelled` or `incomplete`, the platform records the HEAD commit,
the branch and a digest of the uncommitted changes of every working directory its node runs used,
the execution directory included. `runs.continue` compares that with the present state. A
difference, a missing directory or a missing record is refused with `workspace_changed`, naming each
directory and what differs (`commit`, `branch`, `uncommitted_changes`, `missing_directory`,
`missing_record`), and creates no run. With `accept_workspace_changes: true` the request proceeds and
the acceptance (who accepted, when, and the differences) is recorded on the continuation row and
shown by `runs.get` as `workspace_acceptance`. An add-on never sets the flag on its own initiative:
the decision belongs to the user.

**Repeating the request.** The status check and the row creation are one transaction, so two
concurrent requests create one continuation. A request for a run whose continuation is `pending`,
`running` or `paused` answers `runs.continue_ok` with that continuation (`reused_existing: true`).
A request for a run whose continuation ended is refused with `superseded`, naming the latest run of
the chain. The chain is the `parent_run_id` lineage of continuation rows and run-level retry rows;
a run a watch or an edge started is not part of it.

**The settings.** A continuation uses the settings its source run recorded, so a value changed since
then has no effect on it. `runs.continue_ok` says so in one of two optional fields, which never
appear together:

- `setting_differences` lists each setting, of the pipeline and of the pipelines it calls, whose
  current value differs from the one the continuation uses. Launching a new run applies the current
  value. Settings with the same two values in several pipelines share one entry, and `pipelines`
  holds the ids of those pipelines.
- `settings_not_compared` is a string of one line with the reason when the current settings cannot
  be resolved, for example because a configuration file does not parse, a value is not allowed or
  the pack's settings command fails. Secret-shaped parts are redacted, as in a run's failure
  reason. The request proceeds as it otherwise would.

```json
"setting_differences": [
  { "setting": "mode", "carried": "slow", "current": "fast", "pipelines": ["build", "publish"] }
]
```

Both fields are absent when nothing differs. A dry run and an answer with `reused_existing: true`
carry them too.

`dry_run: true` returns the plan, the workspace comparison (`workspace_differences`) and the settings
comparison and creates nothing; `continuation_run_id` is `null`.

**Usage stays per attempt.** The continuation's `node_run_usage` rows are its own invocations only;
no source row is copied or changed. `runs.get` and `runs.usage` report its own usage, and `runs.get`
adds `attempt_chain`: each earlier run of the chain, oldest first, with its `run_id`, `status` and
`usage_total`. This documentation states no saving figure: what a continuation spends is read from
those ledgers.

How it differs from the neighboring ways to run work again:

| Verb or mechanism | What it does | `runs.continue` instead |
|-------------------|--------------|--------------------------|
| `runs.resume` | Continues a `paused` run of the same row (or respawns its engine after a restart). | Never reopens a row: a terminal run is immutable and the continuation is a new one. |
| Agent Watchdog repair | Repairs a failing node inside the live run, as a repair run attached to it. | Starts after the run ended, from the recorded results, once the cause was fixed. |
| `node_history.replay` | Re-executes one recorded node execution as an experiment, outside node history. | Continues the whole run, in order, so downstream nodes read the results. |
| Run-level retry (`max_retries`) | Starts a new row from the first node after a transient failure. | Reuses what is still valid instead of starting over (a run-level retry of a continuation still starts from the first node). |

Error responses:

| `code` | Meaning |
|--------|---------|
| `missing_field` (with `field`) | `run_id` or `project_id` was not supplied. |
| `invalid_input` (with `field`) | `rerun` is not a list of node ids, or `dry_run` / `accept_workspace_changes` is not a boolean. |
| `not_found` | No run exists with the given `run_id`, or it does not belong to `project_id`. |
| `invalid_status` (with `run_id` and `status`) | The run did not end `failed`, `cancelled` or `incomplete`. |
| `superseded` (with `latest_run_id`) | The run was continued and that continuation ended. |
| `deep_audit_run` (with `deep_audit_id`) | The run is the auditor run of a deep audit, which closed with it. Plan a new deep audit instead. |
| `audit_patch_run` (with `plan_id`) | The run is the author run or a judging run of an audit-patch plan, which no longer reads its results. Plan the finding again instead. |
| `workspace_changed` (with `differences`) | The workspace is not as the run left it; no run was created. |
| `worktree_locked` (with `worktree_path` and `holding_run_id`) | The execution directory's worktree lock is held by another run. |
| `concurrency_cap_reached` | The pipeline's cap policy dropped the continuation of an unkeyed run; no run was created. |
| `concurrency_key_held` (with `concurrency_key` and `holding_run_id`) | The source run's concurrency key is at the cap under `drop`; no run was created. A keyed run is never refused with `worktree_locked`. |

## Asking an AI Helper to Explain a Failed Run (`runs.fix`)

`runs.fix` hands a run that ended `failed` to the first-party `artalized/run-fix-helper`
pipeline, which explains the cause in plain language and proposes at most one remedy. The
helper is a run of its own, so its token usage is recorded on its run and never on the failed
run. Nothing in the workspace changes until the person approves the remedy at the helper's
review gate. The verb needs the `trigger` capability and is `public`.

```json
{ "type": "runs.fix", "project_id": "...", "run_id": "...", "node_id": "build" }
```

`node_id` is optional when the run has exactly one failed node. The answer names the helper run:

```json
{ "type": "runs.fix_ok", "run_id": "...", "node_id": "build", "helper_run_id": "..." }
```

The helper receives the node's id and type, every incident recorded for it (failure
signature, failure reason, suggested fix), its captured output and exit code, the run's input
values, and the pipeline YAML and script the node ran, as a workspace file under
`.artalized/run-fix/`.

| `code` | Meaning |
|--------|---------|
| `missing_field` (with `field`) | `run_id` or `project_id` was not supplied. |
| `not_found` | No such run in the project. |
| `invalid_status` | The run is not `failed`. |
| `node_not_failed` | The named node did not fail in this run. |
| `node_required` (with `failed_nodes`) | No `node_id` was given and the run has none or more than one failed node. |
| `helper_not_offered` | The run is itself a run of the helper pipeline. |
| `helper_unavailable` | The helper pipeline is not registered in the workspace, or its run was refused or dropped. |
| `upgrade_in_progress` | The server is being upgraded; ask again once the upgrade has ended. |

A refusal starts no run.

## Starting From Existing Work (`runs.enter`, entry plans and the state probe)

An **entry plan** names the nodes a run starts at and supplies the outputs of every node before
them, each with the evidence that shows the work is done. A node before the entry that is neither
reused from a recorded run nor run is **assumed**: it executes nothing, spends no tokens, and its
node run reads `assumed: true` with `reused_from_node_run_id: null`. The engine validates the plan
before any node runs, and a refused plan creates no run.

Three sources can supply a plan, consulted in this order: the recorded results of a source run
(the cheapest), then the pipeline's **state probe**, then the caller's own plan. When the sources
disagree about a node, the caller's plan wins for the nodes it names; the answer lists the
differences. The probe is consulted for a continuation only for the nodes the record cannot decide
(`no_record`, `definition_changed`, `session_unavailable` and the nodes that follow from them), and
for every node when `from_state` is true. A node its own configuration `when:` gate skips executes
nothing, so a node the probe reports done may read from it: that is neither a `state_contradiction`
nor `not_closed`.

### The state probe

A pipeline declares at most one pipeline-level `state_probe:` block: a `script` or a `command`
with its `capabilities`. The probe is a script, never an agent. It runs through the sandboxed
script path, read-only, with no usage row and a time limit the server publishes as
`state_probe_timeout_seconds` (in `server.info`, `runs.enter_ok` and `runs.continue_ok`). It must
not change the workspace: a run that did is refused as `probe_changed_workspace`. It prints one JSON
document, schema `state-probe-result.schema.json` (version 1):

```json
{
  "schema_version": 1,
  "nodes": {
    "spec":  { "state": "done", "outputs": { "path": "spec.md" },
               "evidence": [ { "kind": "file", "locator": "spec.md", "note": "the written spec" } ] },
    "build": { "state": "not_done" },
    "test":  { "state": "undecided" }
  },
  "contradictions": [ { "nodes": ["spec", "build"], "statement": "the build exists but the spec does not" } ]
}
```

A node is `done` (outputs plus at least one evidence item), `not_done` or `undecided`; a node the
probe does not list is `undecided`. The engine verifies the evidence of kind `file`, `git_ref` and
`commit`; other kinds are kept as unverified. `list_pipelines` reports `declares_state_probe` per
pipeline.

### `runs.enter`

`runs.enter` starts a run of a pipeline that has no run record to continue, or whose record is
missing. It is a `PUBLIC` verb with the `trigger` capability, scoped by `project_id` and
`pipeline_id`; it accepts the options of `trigger_pipeline` and runs with no client connected.

```json
// Request
{ "type": "runs.enter", "project_id": "<uuid>", "pipeline_id": "<id>", "inputs": {},
  "entry_plan": { "entry_nodes": ["build"], "assumed": { "spec": { "outputs": { "path": "spec.md" },
                  "evidence": [ { "kind": "file", "locator": "spec.md" } ] } } },
  "dry_run": false }

// Response
{ "type": "runs.enter_ok", "pipeline_id": "<id>", "run_id": "<uuid>", "dry_run": false,
  "entry_plan": { "entry_nodes": ["build"], "assumed": { "spec": { "origin": "caller" } }, "origin": "caller" },
  "probe_result": null, "plan_decisions": [], "entry_plan_differences": [],
  "state_probe_timeout_seconds": 3600 }
```

Without an `entry_plan` the probe decides every node. A pipeline with no probe is refused as
`no_state_probe` unless the caller's plan decides every node before the entry nodes. `dry_run: true`
answers the plan and the probe result and creates nothing (`run_id` is `null`).

`runs.continue` gains `entry_plan` (the same object) and `from_state` (a boolean); its answer
carries `entry_plan`, `probe_result` and `plan_decisions` when the probe was consulted or the plan
assumes nodes. A run that ended `incomplete` is continued like a failed one: its nodes get the
reason `ended_run` when the ending left them unrun, and a retry region that contains a rerun node
starts with its full retry budget.

`trigger_pipeline` of a pipeline that declares a probe runs the probe first. When it reports a done
node or a contradiction the request is refused as `work_exists`, naming `runs.enter` in `verb` and
carrying the `probe_result`. `fresh: true` starts at the first node anyway and marks the run
`fresh_over_existing_work`. Scheduled, watched and edge-triggered runs never consult the probe.

### What a run started from a plan reports

`runs.get`, `runs.list` and the `run_state_changed` push of such a run carry
`started_from_entry_plan: true` and `entry_plan`: per node the decision, origin (`recorded`,
`probe` or `caller`), reason, supplied outputs and evidence (with `verified`), the probe's result
with its contradictions and undecided nodes, and the differences between the sources. A run started
`fresh` over reported work carries `fresh_over_existing_work: true`. Every other run keeps its
shape. Secret-shaped fragments are redacted and the record is capped as `failure_reason` is.

### Refusal codes

| `code` | Meaning |
|--------|---------|
| `unknown_node` | The plan names a node the pipeline does not have. |
| `not_closed` | A node before the entry is neither supplied nor reused, so the entry is not closed. |
| `missing_upstream_output` (with `reader` and `key`) | A node that runs reads an output of an assumed node the plan does not supply. |
| `invalid_output` | A supplied output does not satisfy the node's declared output schema. |
| `session_unavailable` | A node needs the session of a node that is assumed. |
| `region_incomplete` | The entry splits a retry region. |
| `probe_failed` | The probe exited non-zero, or was ended for its time limit or its memory limit. |
| `probe_changed_workspace` | The probe changed the workspace. |
| `probe_invalid` | The probe's document does not satisfy the schema, or its evidence does not exist. |
| `state_contradiction` | The probe reports artifacts that contradict each other; decide those nodes with an entry plan. |
| `entry_undecided` | A node is neither decided by a source nor named by the plan. |
| `no_state_probe` | The pipeline declares no probe and the plan does not decide every node before the entry. |
| `work_exists` | `trigger_pipeline` found existing work; use `runs.enter` or `fresh: true`. |
| `pack_permissions_missing` | The run uses a pack from others that lacks permissions. `pack` and `capabilities` name them; `may_allow` says whether the caller, as the owner, can send `pack_grant_add` for each and start again. No run was created. |

These are the refusal codes; a node's reason code in the reuse plan is a separate list. `session_unavailable`
and `region_incomplete` appear in both on purpose: the same fact, stated once per node and once per
request.

How it differs from the neighboring mechanisms: `runs.resume` reopens a paused run of the same
row; Agent Watchdog repair mends a node inside a live run; `node_history.replay` re-executes one
node as an experiment; a run-level retry (`max_retries`) starts again from the first node.
`runs.enter` starts a new run at a node, from what the artifacts show. This documentation states no
saving figure: a started run's spend is read from its own usage ledger.

## Debug Pause/Restart Messages

A debug-mode mechanism for suspending an in-flight node's own subprocess, inspecting its captured
state, and resuming it with a patched config — distinct from the `interactive`/HITL pause
(`hitl_needed`), which pauses a node awaiting a human turn. All three verbs are `PUBLIC`
stability, versioned under `public_api_version` (see [Governed Add-on Access](#governed-add-on-access)
and [doc/public-addon-api.md](public-addon-api.md)), and are capability-gated deny-by-default: a
caller without the matching grant receives `{"type": "error", "code": "not_authorized", ...}`.

The suspend/resume mechanism is POSIX `SIGSTOP`/`SIGCONT`, sent to the node subprocess's own
process *group* (`os.killpg`) rather than its bare pid — under sandbox enforcement the recorded
pid is the `bwrap` wrapper root, and a signal sent to the bare pid does not propagate to the
children it manages. This is a Linux/macOS-only mechanism; a Windows-hosted engine does not
support pause/restart.

A paused node's own wall-clock budget is suspended for as long as it stays `paused`, exactly like
an `interactive`/HITL wait — a configured wall-clock limit exists to bound how long an extension may
*run*, not how long an operator takes to inspect a frozen one, so a pause held longer than the
node's configured budget is never killed by it. Both a debug pause and a restart survive
independently: the node's `paused_nodes` record and `paused` status persist across a server
restart (the startup recovery sweep leaves a run with a live `paused_nodes` record untouched), so
`inspect_paused_node` and `patch_and_resume` keep working regardless of which server process
originally paused the node.

### Pause a running node

```json
// Request
{ "type": "debug.pause_node", "node_run_id": "<uuid>" }

// Response
{
  "type": "debug.pause_node_ok",
  "node_run_id": "<uuid>",
  "run_id": "<uuid>",
  "status": "paused",
  "paused_at": "<ISO-8601>"
}
```

Targets a node in `running` status only. The subprocess's process group is signaled with
`SIGSTOP` and a `paused_nodes` record is created in SQLite capturing the node's current inputs
(a snapshot of its `variable_scope`'s run variables), outputs (`node_runs.output` /
`output_detail`), config (a fresh re-parse of the node's own mapping from the pipeline's YAML
file — the authoritative source, not the lossy DAG-snapshot projection `runs.dag` serves), and
run-state (status/start_timestamp/pid). The node run's `status` transitions to `paused` and a
`node_run_state_changed` broadcast is pushed to the run's subscribers.

Error responses:

| `code` | Meaning |
|--------|---------|
| `missing_field` | `node_run_id` was not supplied. |
| `not_found` | No node run exists with the given `node_run_id`. |
| `hitl_needed_conflict` | The node is already paused awaiting human input (`hitl_needed`) — a distinct lifecycle state; `pause_node` does not double-pause it. |
| `invalid_status` | The node run's status is neither `running` nor `hitl_needed` (e.g. already `completed`, `failed`, `paused`, or `recovering` -- a node under Agent Watchdog recovery is never paused, REQ-UI-114). |
| `pid_unavailable` | No subprocess pid is recorded for this node run (it never spawned a real OS process, or hasn't yet). |
| `process_not_found` | The recorded pid has no live process (it already exited or was killed). |

### Inspect a paused node

```json
// Request
{ "type": "debug.inspect_paused_node", "node_run_id": "<uuid>" }

// Response
{
  "type": "debug.inspect_paused_node_ok",
  "node_run_id": "<uuid>",
  "run_id": "<uuid>",
  "node_id": "<storage-key>",
  "inputs": { "<variable-name>": "<value>", "...": "..." },
  "outputs": { "output": "<string \| null>", "output_detail": "<string \| null>" } ,
  "config": { "type": "<node-type>", "...": "the node's own YAML mapping" },
  "run_state": { "status": "running", "start_timestamp": "<ISO-8601>", "pid": 12345 },
  "schema_version": 1,
  "paused_at": "<ISO-8601>"
}
```

Read-only. Returns the `paused_nodes` row verbatim, keyed by `node_run_id`. `schema_version` is
this record shape's own version, independent of `public_api_version` and the platform release
version — it lets a reader that saved an older record shape recognize a future change to what a
`paused_nodes` row carries. The record lives in SQLite, not the engine's in-memory state, so this
query returns the same result whether or not the engine process that paused the node is still
running (survives an engine restart).

Error responses: `missing_field` (`node_run_id` not supplied), `not_found` (no `paused_nodes`
record for the given `node_run_id`).

### Patch and resume a paused node

```json
// Request
{
  "type": "debug.patch_and_resume",
  "node_run_id": "<uuid>",
  "config_patch": { "<config-field>": "<new value>", "...": "..." }
}

// Response
{
  "type": "debug.patch_and_resume_ok",
  "node_run_id": "<uuid>",
  "run_id": "<uuid>",
  "status": "running",
  "config": { "type": "<node-type>", "...": "the merged config, patch applied" }
}
```

`config_patch` may change only the node's own config fields. A patch containing any of `id`,
`type`, `input`, or `converge` — the fields that determine this DSL's DAG structure (there is no
literal `next:`/`branches:` field; edges are inferred from a node's own `input:`/`converge:`
referencing its upstream) — is rejected with `structural_change_rejected`, keeping DAG-structure
changes supervised-and-proposal-only. A valid patch is merged onto the stored config and persisted
as the node's current config (observed by a subsequent `inspect_paused_node`, and applied to any
later re-execution of the node); the already-suspended process group is resumed via `SIGCONT` with
its original invocation — SIGSTOP/SIGCONT has no facility to inject new argv/env into an
already-forked process, so a patch never rewrites the live process's own command line. On success
the `paused_nodes` record is deleted, `node_runs.status` transitions back to `running`, and a
`node_run_state_changed` broadcast is pushed to the run's subscribers.

Error responses:

| `code` | Meaning |
|--------|---------|
| `missing_field` | `node_run_id` or `config_patch` was not supplied (`config_patch` must be an object). |
| `not_found` | No `paused_nodes` record for the given `node_run_id`. |
| `structural_change_rejected` | `config_patch` touches a structural field; `fields` in the response names which one(s). The paused record and process are left untouched. |
| `process_not_found` | The recorded pid died while paused (e.g. killed externally). The paused record and `paused` status are left untouched so the operator can still inspect or cancel the run. |

## Pack Capability Messages

A workflow pack can expose its own server-side logic to clients by declaring named
*capabilities*. Clients reach every one of them through a single generic verb family — the
platform provides transport, addressing and governance, the pack provides the logic. Adding a
capability is a pack change: no verb is registered per capability and no engine or server code
is involved in serving one.

A capability has one of two kinds:

| Kind | Verb | Semantics |
| --- | --- | --- |
| `query` | `pack.query` | Request/response. One handler invocation produces one result. |
| `subscribe` | `pack.subscribe` | A live feed: an initial snapshot, then updates driven by the capability's declared watch condition. |

A capability is addressed by three fields together: `project_id` (the workspace), `pack` and
`capability`. Invoking a capability with the wrong verb for its kind is refused with
`capability_kind_mismatch` rather than silently coerced.

### Versioning

The verb family carries a wire version, reported by `server.info` as
`pack_capability_api_version`. A request may name the version it was built against; a version
this server does not implement is refused with `unsupported_api_version` and the supported
number. Omitting the field accepts whatever the server implements. Every reply and pushed frame
echoes `api_version`.

### Query a capability (`pack.query`)

```json
// Request
{
  "type": "pack.query",
  "api_version": 1,                     // optional; omit to accept the server's version
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph",
  "params": { "include_remote": false } // optional; capability-defined, defaults to {}
}

// Response
{
  "type": "pack.query.result",
  "api_version": 1,
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph",
  "result": { }                         // whatever the pack's handler returned
}
```

`result` is opaque to the platform — its shape is the capability's own contract, documented by
the pack that declares it.

Errors: `missing_field` when `project_id`, `pack` or `capability` is absent;
`not_found` when the project is unknown; `capability_not_declared` when the pack declares no
such capability (or is not installed in that workspace); `capability_kind_mismatch` when the
capability is a `subscribe` one; `invalid_params` when `params` is not an object;
`invalid_declaration` when the installed pack's declaration is malformed;
`unsupported_api_version` for an unimplemented version. A handler that fails surfaces the
engine's own classification — `handler_failed`, `handler_timeout`, `handler_missing`,
`invalid_handler_output` or `sandbox_unavailable` (the host cannot confine the handler, and the
engine refuses to run untrusted pack code unconfined) — alongside `pack` and `capability`.

### Subscribe to a capability (`pack.subscribe`)

```json
// Request
{
  "type": "pack.subscribe",
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph-live"
}
// A subscribe capability is parameterless, so `params` is normally omitted. An
// empty object (`"params": {}`) is also accepted, since it asks for nothing;
// any non-empty object is refused with `invalid_params`.

// Acknowledgement
{
  "type": "pack.subscribed",
  "api_version": 1,
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph-live"
}

// Unsubscribe
{
  "type": "pack.unsubscribe",
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph-live"
}

// Acknowledgement
{
  "type": "pack.unsubscribed",
  "api_version": 1,
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph-live"
}
```

The acknowledgment is followed immediately by an initial snapshot, and thereafter by an update
each time the capability's watch condition fires. Both are the same frame:

```json
{
  "type": "pack.update",
  "api_version": 1,
  "project_id": "<uuid>",
  "pack": "reference",
  "capability": "branch-graph-live",
  "result": { }                         // same shape the capability's query would return
}
```

A snapshot and an update are indistinguishable by design: both are produced by an ordinary
handler invocation with the same (empty) parameters, so a client needs one code path for the
first frame and every later one.

A subscribe capability is parameterless, and a non-empty `params` field is refused with
`invalid_params` rather than accepted and quietly ignored. An empty object asks for nothing, so
it is accepted. One invocation serves every
subscriber of a capability and workspace, so a per-subscriber parameter could shape only that
subscriber's own snapshot and would vanish from every update after it. A capability that needs
parameters is a `query` one; a `subscribe` capability derives everything it reports from the
workspace it watches.

Change detection is server-owned. The pack declares *what* to watch — a workspace-relative glob
(`fs.change`) or the repository's git refs (`git.refs`) — and the server decides *when* it
changed. One detected change costs exactly one handler invocation whose result is delivered to
every current subscriber of that capability and workspace, so additional subscribers are free.

Change detection runs independently of the server's own event polling, and subscriptions are
served concurrently: a handler that blocks delays its own subscribers only, never another
capability's updates and never the run-state, node-state, output-chunk or incident pushes every
client depends on. That isolation is a property of all pack-handler execution, not of the
subscribe path alone: every invocation the server makes on a pack's behalf -- `pack.query` and
watch-driven alike, together with the filesystem walks a declared watch implies -- runs against a
bounded slice of blocking-work capacity held apart from the platform's own, so no amount of
in-flight pack code can starve the server's polling. Within that slice the watch path holds a
lower ceiling still, applied to a whole subscription serve (its declaration load, its fingerprint
walk and its handler invocation together), so however many subscriptions are being served an
interactive `pack.query` still finds capacity. A subscription whose previous invocation has
not returned is skipped by the next cycle rather than served twice, and a watch-driven invocation
runs on a shorter budget than an interactive `pack.query`, since no caller is waiting on it and
the next cycle retries -- a failed or timed-out invocation leaves the watch un-baselined, so the
detected change is served by a later cycle rather than dropped.

That retry is bounded at **three consecutive failed attempts** for a given subscription. A
transient failure therefore recovers on a later cycle, while a handler that fails every time
settles instead of re-invoking once a second forever. On the third consecutive failure the server
abandons that change -- the watch is baselined forward, so a later change starts with a fresh
budget -- and pushes every current subscriber an `error` frame carrying the same `code` and
`message` the initial snapshot would have returned, plus `project_id`, `pack` and `capability`.
A permanently broken capability is thus distinguishable on the wire from one whose watch simply
never fires. The failure count resets on any successful update.

A watch is bounded: a fingerprint covers at most a fixed number of matched paths, so an
over-broad glob cannot put an unbounded filesystem walk behind every cycle. A watch that exceeds
the bound is served from a truncated sample and logged, so declare the narrowest glob the
capability actually depends on.

A subscription ends on `pack.unsubscribe`, on `logout`, when another person signs in on the
connection, or when the connection closes.
`pack.unsubscribe` succeeds even for a capability the pack no longer declares, so a pack
upgraded underneath a subscriber can still be released.

Errors: as for `pack.query`, except that `capability_kind_mismatch` is returned when the
capability is a `query` one and `invalid_params` when `params` is present and non-empty, or is
not an object at all. An empty object is accepted, because it asks for nothing. Every
rejection happens before the subscription is registered, so a refused request leaves nothing
behind. `pack.unsubscribe` validates only the three addressing fields and returns
`missing_field` when one is absent.

## Incident Messages

Incident query/resolve API (REQ-SERVER-028). Incidents are recorded by the pipeline
engine in its own SQLite state store at the moment of an unrecovered terminal
node failure (and by the `write_feedback_item` MCP tool); the server reads and
updates that store directly — there is no server-side copy. Incidents are
deduplicated per run by `(run_id, node_id, normalized failure signature)`: a
repeat identical failure within one run increments `occurrence_count` and
refreshes `last_occurred_at` instead of creating a new record.

Naming scheme: dot-namespaced requests (`incidents.list`, `incidents.resolve`)
with snake_case response/event types (`incidents_list`, `incident_resolved`,
`incident_created`), mirroring the runs feature.

A consumer that forwards these incidents into an external issue tracker builds
against the [incident escalation contract](#incident-escalation-contract) at
the end of this section, which names the signal, the detail, the stable
identity, and the reconnect catch-up path.

### List incidents (`incidents.list`)

```json
// Request — all filters optional
{
  "type": "incidents.list",
  "run_id": "<uuid>",          // only incidents of this run
  "pipeline_id": "<id>",       // matches the stored pipeline id OR the run's
                               // registered pipeline id (via the runs table)
  "resolved": false,           // boolean; filters by resolved state
  "include_sub_runs": true     // boolean, default false; with "run_id", also the incidents
                               // of the run's nested sub-pipeline runs
}

// Response
{
  "type": "incidents_list",
  "incidents": [ <incident>, ... ]   // newest occurrence first
}
```

A non-boolean `resolved` yields `{ "type": "error", "field": "resolved", ... }`, and a non-boolean
`include_sub_runs` yields the same error with `"field": "include_sub_runs"`.

A node inside a sub-pipeline (a `pipeline` node's callee, or an Agent Watchdog repair pipeline run) records
its incident under a scoped run id, `<run_id>/<scope>` (for example `<run_id>/<node-uuid>#attempt2`), so the
exact `run_id` filter lists only the incidents of the run's own pipeline. `include_sub_runs: true` widens a
`run_id` filter to the run's own incidents plus every scoped one beneath it; the `scope` field of each
incident tells them apart. Without `run_id` the field has no effect, because the listing is not narrowed to
one run. `artalized runs incidents <run_id>` sends it.

`project_id` scopes the list to one project, by the same rule `runs.get` and
`runs.list` use: an incident belongs to the project whose workspace holds the
registered pipeline of the incident's run. A sub-pipeline incident, whose
`run_id` is the composite `<run id>/<invocation node>` scope, is attributed
through its root run (the segment before the first `/`). An incident whose run
row no longer exists (a headless internal-worker run, a deleted run) belongs to
no project: it is absent from every `project_id`-scoped list and still returned
by a request without `project_id`, which keeps returning every incident the
server holds. A non-string `project_id` yields
`{ "type": "error", "field": "project_id", ... }`. The field is also the
authorization scope of the request, so an add-on needs a `read` grant on that
project to use it.

### Resolve incident (`incidents.resolve`)

One resolve action per distinct incident, not per occurrence. The `resolved`
flag survives further occurrences of the same failure signature.

```json
// Request — project_id is optional
{ "type": "incidents.resolve", "incident_id": 42, "project_id": "<id>" }

// Response
{ "type": "incident_resolved", "incident": <incident> }
```

Given a `project_id`, the incident is resolved only when its run belongs to that
project: an incident of another project, or one whose run row no longer exists,
yields `not_found` and nothing changes. Without `project_id` any incident can be
resolved, as before.

An unknown id yields `{ "type": "error", "code": "not_found", ... }`; a missing
or non-integer `incident_id` yields `{ "type": "error", "field": "incident_id", ... }`.

### Resolve several incidents (`incidents.resolve_many`)

Resolves the named incidents of one project in one step. Both fields are
required: the caller names the incidents it shows, so a failure recorded in the
meantime stays open.

```json
// Request
{ "type": "incidents.resolve_many", "project_id": "<id>", "incident_ids": [41, 42] }

// Response: the incidents this call closed
{ "type": "incidents_resolved", "incident_ids": [41, 42] }
```

An unknown id, an incident of another project and one that is already resolved
are left alone and are absent from the response. A missing or malformed field
yields `{ "type": "error", "field": "<name>", ... }`.

### Incidents that close by themselves

The engine resolves an open incident when the step that failed later succeeds:
the same node, at the same place in another run of the same registered pipeline
(or in a retried call of a sub-pipeline), started after the failure and
completed. No client or server has to be running for that. A supplied output, on
an entry into the middle of a pipeline, closes nothing because nothing ran. An
incident raised with the `write_feedback_item` tool is a finding and not a step
failure, so it stays open until someone resolves it. So does an incident whose
run has no run row.

### Incidents closed broadcast (`incidents_closed`)

```json
{ "type": "incidents_closed", "pipeline_id": "<registry id or null>", "incident_ids": [41, 42] }
```

Broadcast to all authenticated connections when open incidents became resolved,
whether by a later success, a person or an add-on; one frame per pipeline. The
top-level `pipeline_id` is the registry id of the incidents' runs, so a `read`
grant on its workspace admits the event. It is `null` when the run row no longer
exists.

### Incident created broadcast (`incident_created`)

```json
{ "type": "incident_created", "run_id": "<uuid>", "incident": <incident> }
```

Broadcast to **all authenticated connections** (subscriber-independent,
mirroring `hitl.pending`) when an incident row is first created. The frame
repeats the incident's `run_id` at the top level: that is the handle add-on
egress filtering resolves the owning workspace from, so a `read` grant on that
workspace admits the event.

The event fires **only on the first occurrence** of a failure signature within a
run — repeat identical occurrences update the existing record (occurrence
count, last-occurred timestamp) without re-emitting the event. On server
restart the poll loop baselines against the store, so pre-existing backlog is
never re-announced.

### Incident wire object

```json
{
  "id": 42,                          // store row id — resolve target, local to one store
  "incident_key": "<sha256 hex>",    // stable content-derived identity — escalation key
  "run_id": "<uuid>[/<scope>]",      // a sub-pipeline run's incident carries its scoped run id
  "scope": "<scope>|null",           // the part of run_id after the first "/"; null for the run's own incident
  "pipeline_id": "<id>",
  "run_pipeline_id": "<id>|null",    // registry pipeline id of the owning run; null when the run row is gone
  "node_id": "<storage-key>|null",   // null for run-level incidents
  "node_type": "script|agent|...|null",
  "failure_signature": "<sha256 hex>", // normalized failure_reason digest — the dedupe signature
  "failure_reason": "<text or JSON envelope>",
  "output_detail": "<captured stdout/stderr JSON>|null",
  "severity": "info|warning|error",
  "resolved": false,
  "suggested_fix": "<text>|null",
  "attempts": 0,                     // Agent Watchdog recovery attempts made; null when no watchdog was involved
  "watchdog_not_attempted": null,    // {reason, failure_class, detail, summary} when an enabled watchdog did not attempt recovery
  "occurrence_count": 3,
  "budget_consumed": null,           // tokens the Agent Watchdog's recovery spent on this failure (int); null when it ran no attempt or the spend was not measured
  "created_at": "<ISO8601>",
  "last_occurred_at": "<ISO8601>"
}
```

`budget_consumed` (integer or `null`, never absent) was added in public API version `1.10.0-alpha`. It
is `null` both when the watchdog made no attempt and when it made attempts whose spend the AI tool did
not report, so a client reads `attempts` beside it: `attempts: 2` with `budget_consumed: null` is
unmeasured spend, not zero spend.

`scope` (string or `null`, never absent) is additive at the current public API version. A client that
does not know it ignores it; `run_id` and `incident_key` are unchanged, so an incident keeps the identity it
already had.

#### `incident_key` — the stable identity

`incident_key` is the identity to key an external record on. It is a sha256 hex
digest over `run_id`, `node_id`, and `failure_signature`, joined by `\x1f` (a
run-level incident hashes an empty `node_id`), so it is derived entirely from
the incident's own content:

- **Stable across occurrences.** A repeat identical failure updates the record
  in place, so its key is the first occurrence's key.
- **Stable across delivery paths.** The broadcast and `incidents.list` render
  the same record through one renderer, so both yield the same key — as does
  the headless `artalized-engine incidents --format json` output, which reads
  the same store without a server in the loop.
- **Stable across restarts and store rebuilds.** Nothing about the key comes
  from the store.

`id` is **not** a substitute. It is an autoincrement row number: local to one
workspace's store, reassigned by a rebuild, and not comparable across servers.
Use `id` as the `incidents.resolve` target and `incident_key` for everything
that outlives the store.

#### `pipeline_id` — the producer's id, not an authorization handle

The `pipeline_id` on the wire object is **always the producing engine config's
id** — the `id` declared in the pipeline YAML — and never the server's registry
id. A server-triggered run is no exception: the server creates the run row under
its registry id but invokes the engine with `--run-id` alone, and the engine
stamps every incident it writes with the config id, so the two ids diverge on
every run, server-triggered ones included. Only a registry id dereferences to a
workspace, so this field is **never** usable as the `pipeline_id` of an
authorization-scoped call. Treat it as a locator for the ticket body; take the
handle a scoped `incidents.list` carries from `list_pipelines`. The incident's
`run_id` is a scoping handle only when its run row itself carries a registry id
— it resolves through the run record *and then through the registry*. See step 2
of the escalation contract below.

#### `run_pipeline_id` — the id a client opens the run with

`run_pipeline_id` is the registry id of the pipeline the incident's run belongs
to, resolved at read time through the run row (a sub-pipeline incident through
its root run). Unlike `pipeline_id`, it is the id `list_pipelines` returns, so a
client navigates to the run with it. It is `null` when the run row no longer
exists.

### Incident escalation contract

The escalation contract is how a workflow pack (or any add-on) gets each
incident into whatever issue tracker its team actually uses. The platform
knows nothing about that destination: it publishes the incident and its
identity, and the consumer owns the tracker, the ticket shape, and its own
configuration. Nothing tracker-specific exists on this side of the boundary,
and none belongs in it.

The contract is exactly the three surfaces above, used together:

| Element | Surface |
| --- | --- |
| Signal | `incident_created` broadcast |
| Detail | the incident wire object |
| Identity | `incident_key` on that object |
| Catch-up | `incidents.list` |
| Close-out | `incidents.resolve` (optional) |

An extension can ship a consumer of this contract; it reads the incident through `incidents.list`
and `incident_created` and hands it to its own feedback workflow.

**Procedure.**

1. **Authenticate.** `incident_created` is broadcast to all authenticated
   connections — subscriber-independent — so a consumer needs no run-scope
   subscription and no per-run bookkeeping. An **add-on** connection is
   filtered further by its own grants: the frame carries the incident's
   `run_id` at the top level, so the event resolves to the workspace owning the
   failing run and a `read` grant on that workspace admits it. An add-on
   holding `read` on some other workspace — or on none — receives nothing, and
   receives no error frame either, because egress filtering is silent by
   design. A first-party connection is not filtered.
2. **Catch up first.** Before (or immediately after) handling live signals,
   call `incidents.list` with `{"resolved": false}` and escalate anything not
   already escalated, keyed on `incident_key`. This is the reconnect and
   cold-start path: the broadcast fires once, at creation, and is not replayed,
   and the server's poll loop baselines against the store at startup, so an
   incident created while you were disconnected arrives **only** through this
   query. A consumer that skips step 2 loses those incidents.

   The catch-up call has two independent axes — **scope** (which
   `pipeline_id` / `run_id` the call carries) and **the `resolved` filter**
   (whether it is applied at all). They are set separately, and the two notes
   below each move exactly one of them.

   *Add-ons: scope the catch-up.* `incidents.list` resolves its authorization
   scope from `pipeline_id` or `run_id`, and an **unscoped** call — one
   carrying neither — fails closed to the global scope. An add-on granted
   `read` on one workspace must therefore catch up per pipeline —
   `{"pipeline_id": "<registry id>", "resolved": false}` — rather than calling
   `incidents.list` unscoped; only a global `read` grant admits the unscoped
   call. The id must be the **server registry pipeline id** — the `id` of a
   `list_pipelines` entry — and *not* the `pipeline_id` read off an incident
   wire object. The two **always diverge**: an incident is stamped with the
   producing engine config's id on every run, server-triggered ones included.
   Only a registry id dereferences to a workspace, so an id the registry does
   not know falls through to the global scope and the call is denied with
   `not_authorized`, even for incidents the add-on is genuinely granted to
   read. First-party connections have no such constraint.

   *What a registry id matches, and what it does not.* The filter matches an
   incident's stored `pipeline_id` *or* its owning run's, so a registry id does
   return incidents whose stored id differs — as long as the incident's `run_id`
   names a run row created under that registry id, which is every run the server
   triggers. Incidents whose `run_id` names no such row are matched by neither
   leg and are **not** returned: a hermetic test run executed by the internal worker
   (the `artalized-engine run --run-id` internal worker) against an isolated database, whose run row
   carries the engine-config id, and a sub-pipeline invocation, whose incidents
   carry the composite `<run id>/<invocation node>` scope in place of a run id.
   Those incidents are outside every workspace-scoped handle rather than lost on
   reconnect — the same resolution gates broadcast egress, so a workspace-scoped
   add-on never received them live either, and the contract is consistent about
   them.

   *Scoping by `run_id`.* A `run_id` resolves through the run record *and then
   through the pipeline registry* — `run_id` to `runs.pipeline_id` to the
   registry — so it is equivalent to registry-id scoping only when the owning run
   itself carries a registry id. A `run_id` that names no run row, or one whose
   `pipeline_id` the registry cannot dereference, falls through to the global
   scope exactly like an unscoped call.

   *The `resolved` filter has a blind spot.* Platform-side resolution is an
   ordinary operator action (the Resolve control in the run monitor), so an
   incident that was created **and then resolved** while you were disconnected
   is in neither path: the broadcast fired while you were away, and
   `{"resolved": false}` excludes it from the catch-up set. The consumer cannot
   detect the miss, because it holds no cursor. A consumer that cannot tolerate
   that window catches up **without the `resolved` filter** (omit `resolved`
   entirely) and reconciles on `incident_key`, skipping the keys it has already
   escalated. This moves the filter axis only — it does *not* mean dropping the
   scope. A workspace-scoped add-on keeps its `pipeline_id` and drops only the
   filter, so its blind-spot remedy is the scoped, `resolved`-less call
   `{"pipeline_id": "<registry id>"}`; dropping the scope as well would produce
   the unscoped call the note above says it is not authorized to make. The
   trade is cost against completeness: the `resolved`-less set is the scope's
   whole incident history, while the filtered set is bounded by what operators
   have not yet closed out — so the filtered call stays the right default for a
   consumer that reads operator resolution as "already handled".
3. **Escalate idempotently.** Record `incident_key` alongside whatever your
   tracker returns, and treat a key you have already escalated as a no-op —
   at most, an update to the existing ticket. Because the key is identical
   across the live and catch-up paths, an incident seen both ways collapses to
   one ticket rather than two, and no de-duplication window or ordering
   guarantee is needed to make that hold.
4. **Escalate on repeat, or do not — your choice.** A repeated occurrence emits
   no new signal; `occurrence_count` and `last_occurred_at` on the record grow
   instead. A consumer that wants to reflect recurrence polls `incidents.list`
   and compares those two fields against what it last escalated.
5. **Resolve, optionally.** `incidents.resolve` marks the platform-side record
   resolved so it drops out of the `{"resolved": false}` catch-up set. Whether
   platform resolution follows tracker resolution is the consumer's policy —
   but note that a human operator resolves records too, which is what opens the
   catch-up blind spot described in step 2.

**Fields to carry into a ticket.** `failure_reason` is the terminal failure
text (plain string or JSON envelope) and `output_detail` the captured
stdout/stderr, which together are the body; `run_id`, `pipeline_id`, `node_id`,
and `node_type` locate the failure; `severity` and `suggested_fix` are
producer-supplied hints. `failure_signature` is the digest the platform dedupes
on — useful to correlate the same failure text across runs, where
`incident_key` (which includes the run id) deliberately differs.

`attempts` is the number of Agent Watchdog recovery attempts the engine made for
the failure (`null` when the pipeline declares no enabled watchdog). When an
enabled watchdog made no attempt, `watchdog_not_attempted` names why:
`reason` is `budget_cap` (the run budget cap was reached before the first
attempt), `environmental_class` (an environmental failure class no code edit can
repair) or `configuration_finding`; `failure_class` and `detail` carry the class
and cause where one applies, and `summary` is the sentence a client shows
verbatim. It is `null` for an incident with one or more attempts, for a pipeline
without an enabled watchdog, and for incidents recorded before it existed
(REQ-UI-115).

## Chat Messages

Run-scoped chat API (`chat.*` namespace). Global thread messages are stored in `chat_messages`; per-node thread messages are read on-demand from `hitl_items` (no projection — single source of truth per TRD).

### chat.list_threads

Request:

```json
{ "type": "chat.list_threads", "run_id": "<uuid>" }
```

Response (`chat.threads`):

```json
{
  "type": "chat.threads",
  "run_id": "<uuid>",
  "threads": [
    {
      "kind": "global",
      "node_run_id": null,
      "label": "Run Notes",
      "last_message_preview": "<first 120 chars of last message or null>",
      "last_activity_at": "<ISO-8601 or null>",
      "unread_count": 3
    },
    {
      "kind": "node",
      "node_run_id": "<uuid>",
      "label": "<node label>",
      "last_message_preview": "<first 120 chars of last hitl item content>",
      "last_activity_at": "<ISO-8601>",
      "unread_count": 0
    }
  ]
}
```

The global thread is always first. Per-node threads follow, ordered by `last_activity_at` descending. `unread_count` is computed per authenticated user from `chat_reads`.

### chat.get_thread

Request:

```json
{
  "type": "chat.get_thread",
  "run_id": "<uuid>",
  "thread_key": "global",
  "cursor": 0,
  "page_size": 50
}
```

`thread_key` is `"global"` for the global thread or a `node_run_id` for per-node threads. `cursor` and `page_size` are optional (defaults: 0 and 50). Cursor-based pagination: `WHERE id > cursor ORDER BY id LIMIT page_size`.

Errors: `missing_field` when `run_id` or `thread_key` is absent; `invalid_field` when `cursor < 0` or `page_size < 1`; `not_found` when the run or node thread does not exist.

Response (`chat.thread`):

```json
{
  "type": "chat.thread",
  "run_id": "<uuid>",
  "thread_key": "global",
  "messages": [
    {
      "id": 1,
      "author_user_id": "<user-sub or null for node threads>",
      "display_name": "<email address of the author, or null>",
      "body": "<message text>",
      "created_at": "<ISO-8601>"
    }
  ],
  "has_more": false
}
```

`display_name` is the address the author last signed in with. It is `null` for a node thread, and once
the author has no sign-in left on this server.

### chat.post_message

Request:

```json
{ "type": "chat.post_message", "run_id": "<uuid>", "body": "<text>" }
```

Writes a row to `chat_messages` with `thread_kind='global'` and the authenticated user as author. Per-node writes still flow via `hitl.respond`.

Response (`chat.message_posted`):

```json
{ "type": "chat.message_posted", "run_id": "<uuid>", "id": 1, "created_at": "<ISO-8601>" }
```

Also broadcasts `chat_message_posted` to all clients subscribed via `runs.subscribe` with `scope="run"` and `scope_id=run_id`.

### chat.mark_read

Request:

```json
{
  "type": "chat.mark_read",
  "run_id": "<uuid>",
  "thread_key": "global",
  "last_seen_message_id": 5
}
```

Upserts the `chat_reads` row for the authenticated user. Only advances the read marker — a lower `last_seen_message_id` than the stored value is ignored.

Errors: `missing_field` when any required field is absent; `invalid_field` when `last_seen_message_id` is not a non-negative integer; `not_found` when the run or node thread does not exist.

Response (`chat.read_marked`):

```json
{
  "type": "chat.read_marked",
  "run_id": "<uuid>",
  "thread_key": "global",
  "last_seen_message_id": 5
}
```

### chat_message_posted broadcast

Emitted to all clients subscribed to the affected run (`runs.subscribe` with `scope="run"`) when a message is posted:

```json
{
  "type": "chat_message_posted",
  "run_id": "<uuid>",
  "thread": {
    "kind": "global",
    "node_run_id": null,
    "label": "Run Notes"
  },
  "message": {
    "id": 1,
    "author_user_id": "<user-sub>",
    "created_at": "<ISO-8601>"
  }
}
```

The full body is omitted from the broadcast payload; clients fetch it via `chat.get_thread`.

## Error Format

All error responses share a common structure:

```json
{ "type": "error", "message": "<human-readable>", "field": "<field-name-if-validation>", "code": "<code-if-applicable>" }
```
