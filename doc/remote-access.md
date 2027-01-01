# Remote Access

The server binds `127.0.0.1` and runs on a developer machine behind NAT. Reaching it
from a second device — a phone, a laptop on a different network — needs something in
between. Artalized operates no relay or other
connectivity service of its own. This document describes how to use an outbound tunnel
or a private mesh instead, end to end.

There are three supported paths. The recommended one is the
[server-managed Cloudflare Tunnel](#server-managed-cloudflare-tunnel), where the server runs
`cloudflared` for you. The [manual tunnel](#manual-tunnel) starts the same tunnel by hand, and
[Tailscale or WireGuard](#alternative-path-tailscale-or-plain-wireguard) gives a private mesh
instead of a public hostname.

## At a glance

1. [Find your Google subject](#find-your-google-subject), once.
2. Start the server with `--remote-access --auth --owner-subject <your-google-subject>` and one of
   the three paths below.
3. On the other device, open the Artalized client, enter the server's `https://` address and sign in
   with the same Google account.
4. To let someone else in, run `artalized people add <email>` on the server's machine. See
   [Choose who may connect](#choose-who-may-connect).

Know this limit before you start:

- **Google sign-in in the client is limited for now.** It works for accounts on Artalized's
  test-user list, or with a Google client of your own. The
  [client's README](https://github.com/Artalized/artalized-ui#running-locally) explains how to set
  that up.

### Find your Google subject

The subject is the number by which Google identifies your account. The server stores it when you
sign in:

1. Start the server without `--remote-access`, and open the client on the same machine. The desktop
   client gets in without Google there, so choose **Sign out** in its settings and then **Sign in with
   Google**.
2. Print the accounts that signed in, on that machine:

```bash
artalized people list --json
```

Use the `subject` of the entry with your email address.

---

## Choose who may connect

Nobody gets in just because they know the address. With remote access on, the server admits you, the
owner, and the Google accounts you add. Run these commands on the server's machine. They also work
while remote access is on, and they take effect at once, without a restart:

```bash
artalized people list                          # who may sign in, and who is connected now
artalized people add colleague@example.com     # let this Google account sign in
artalized people remove colleague@example.com  # refuse it, and disconnect it
artalized people sign-out you@example.com      # end every sign-in, such as on a lost phone
artalized people ignore stranger@example.com   # take a request off the list
```

In Artalized UI, the owner does the same under **Settings**, **People**: see who is connected, add and
remove accounts, and sign them out. The page is there for the owner only.

### When someone else tries to sign in

Someone who signs in with a Google account that is not on your list is refused, and their address waits
for your decision. Artalized UI tells you with a notice and a number at **Settings**; the request is on the
**People** page, where you allow or ignore it. `artalized people list` shows it too, and `artalized people add`
lets the person in. A request gives no access: nobody gets in until you allow it.

An ignored address gives no new notice when it tries again, and a removed account cannot ask again. At
most 50 requests wait, each until 30 days after the last attempt.

### What the list shows

`artalized people list` prints one line per account:

```text
account                access   connected now                           last sign-in
---------------------  -------  --------------------------------------  --------------------
you@example.com        owner    1 (remote), since 2026-12-30 21:28 UTC  2026-12-30 21:28 UTC
colleague@example.com  allowed  no                                      2026-12-29 09:12 UTC
former@example.com     removed  no                                      -
```

- **`access`** is `owner`, `allowed`, `removed`, or `this computer` for a program or an account that
  got in on the server's machine without being on a list.
- **`connected now`** counts open connections. `remote` means that the request came from another
  device or through a tunnel. A tunnel that forwards bare TCP leaves no trace, so its visitors count
  as this computer. The command's own connection is left out, and so are add-ons, which
  `artalized addon list` shows.
- After a sign-out, or after `remove` and a later `add`, the person signs in with Google again. A
  sign-in lasts 30 days otherwise.

You can also list accounts under `allowed_accounts` in `.artalized/server.json`. The server reads
that file when it starts. What you decide with `artalized people` counts more than the file, also
after a restart: a removed account stays out although the file still lists it. Capital letters in an
address make no difference.

### Limit who sees a project

An account that may sign in sees every project that has no list of its own. To limit a project, put
the people who may see it on its list. `artalized project list` prints the project ids:

```bash
artalized allowlist add colleague@example.com --project <id>
artalized allowlist list --project <id>
artalized allowlist remove colleague@example.com --project <id>
```

The owner always sees every project. **When you remove the last person from a project's list, the
project is open to every allowed account again**, and the command warns you. To keep a project to
yourself, add your own address to its list.

### See who signed in

The audit trail records every Google sign-in and every change you make with `artalized people`:

```bash
artalized audit list --type account.signed_in
```

The other types are `account.allowed`, `account.removed` and `account.signed_out`.
`artalized audit show <id>` names the account. A refused sign-in is a line in the server's log.

---

## Server-managed Cloudflare Tunnel

The server can start, watch and stop `cloudflared` itself, so one command exposes it remotely
and stopping the server also stops the tunnel.

### Prerequisites

Install `cloudflared` from
[Cloudflare's official packages](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/).
The server never downloads or installs it. For a named tunnel, also set it up once with your
Cloudflare account and a domain you control:

```bash
cloudflared tunnel login
cloudflared tunnel create <name>
cloudflared tunnel route dns <name> <hostname>
```

### Start

```bash
artalized-server --remote-access --auth --owner-subject <your-google-subject> \
  --tunnel cloudflare --tunnel-name <name> --tunnel-hostname <hostname>
```

For an ephemeral `trycloudflare.com` hostname with no account, opt in explicitly with
`--tunnel-quick` instead of `--tunnel-name`/`--tunnel-hostname`. A named tunnel is the default
because a quick tunnel's address changes on every start.

The same settings can live in `.artalized/server.json` (`tunnel`, `tunnel_name`,
`tunnel_hostname`, `tunnel_quick`, `tunnel_credentials_file`); a CLI flag overrides the file. See
[configuration](configuration.md#remote-access).

### Where the address appears

- The startup banner prints `Remote access tunnel: wss://<hostname>` once the tunnel is up, and
  below it the `https://` address to enter in the client.
- `server.info` reports `tunnel_status` (`disabled|starting|up|down|stopped`) and `tunnel_url`
  (see [the WebSocket API](server-websocket-api.md#server-info-serverinfo)).

In the client, enter that address with `https://` in front instead of `wss://`: the client accepts
only `http://` and `https://` addresses. Then sign in as the owner subject, as in
[Connect a client](#3-connect-a-client-on-the-second-device).

### Crash and restart behavior

If `cloudflared` exits unexpectedly the server logs a warning, reports `tunnel_status: down`, and
restarts it with bounded exponential backoff; the server itself keeps running. A quick tunnel gets
a new hostname after a restart. On shutdown (SIGINT or SIGTERM) the server terminates the child
so no `cloudflared` process is left behind.

### Troubleshooting

Every check below runs before the server binds a socket, and the server exits non-zero with the
message named here:

- `cloudflared was not found on PATH`: install it (see Prerequisites) or fix `PATH`.
- `no cloudflared credentials found: cert.pem is missing`: run `cloudflared tunnel login`, or
  pass `--tunnel-credentials-file`.
- `tunnel credentials file not found`: the path given to `--tunnel-credentials-file` does not
  exist.
- `--tunnel cloudflare needs a tunnel name or an explicit quick tunnel`: pass `--tunnel-name` with
  `--tunnel-hostname`, or opt in with `--tunnel-quick`.
- `--tunnel-name requires --tunnel-hostname`: a named tunnel's public hostname comes from its DNS
  route.
- `--tunnel-name and --tunnel-quick are mutually exclusive`: choose one.
- `--tunnel requires --remote-access`: add `--remote-access` and `--owner-subject`.

The managed tunnel changes none of the [security properties](#security-properties) below: it
forwards to loopback exactly like a manual tunnel, so every caller must still authenticate and
match the owner subject.

---

## Manual tunnel

[`cloudflared`](https://github.com/cloudflare/cloudflared) dials outbound from your
machine to Cloudflare and receives a public hostname that forwards to a local port. No
inbound port needs to be opened, and no infrastructure is operated by this project.

### 1. Start the server in remote-access mode

Remote access changes the server's trust model (see
[Security properties](#security-properties) below), so it must be started with
authentication enabled and an owner identity configured:

```bash
artalized-server --remote-access --auth --owner-subject <your-google-subject> \
  --host 127.0.0.1 --port 8765
```

The server refuses to start if either flag is missing — see
[Fail-fast startup guards](#fail-fast-startup-guards).

[Find your Google subject](#find-your-google-subject) says where the subject comes from.

### 2. Install and run `cloudflared`

```bash
# Debian / Ubuntu
curl -L --output cloudflared.deb \
  https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64.deb
sudo dpkg -i cloudflared.deb

# Quick tunnel (no Cloudflare account needed, hostname is ephemeral):
cloudflared tunnel --url http://127.0.0.1:8765
```

`cloudflared` prints a `https://<random-name>.trycloudflare.com` hostname. Enter
that address in the Artalized client. The `--url` value starts with `http://`, because `cloudflared`
refuses a `ws://` address; WebSocket connections pass through all the same.

For a stable, reusable hostname instead of an ephemeral one, use a
[named tunnel](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/get-started/)
tied to a Cloudflare account and a domain you control. That setup is entirely
Cloudflare's own product surface — nothing in this project participates in it beyond
pointing the tunnel at the server's loopback address.

### 3. Connect a client on the second device

Point the Artalized client (mobile, or the Flutter UI on another desktop) at the
tunnel's `https://` address. Sign in with the Google account whose subject matches
`--owner-subject` to operate with owner privileges from the remote device. Any other
account is refused at sign-in, unless you [let it in](#choose-who-may-connect).

Instead of typing the address, you can pair by QR code: run
`artalized pair --url https://<tunnel-host>` (or open Settings > "Pair a device" in
the desktop client), then press "Scan to connect" on the phone's login screen and
point the camera at the code. The QR carries the server address only -- no
credentials -- so you still sign in as described above. The manual Settings
server-URL field keeps working unchanged.

---

## Alternative path: Tailscale or plain WireGuard

Tailscale (or a hand-configured plain WireGuard tunnel) puts your phone and your
developer machine on one private mesh. Once both devices are joined to the mesh, the
client reaches the machine by its mesh name. There is no public hostname.

```bash
# On the developer machine (once):
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up

# On the phone/second device: install the Tailscale app and join the same tailnet.
```

Start the server the same way as for the Cloudflare Tunnel:

```bash
artalized-server --remote-access --auth --owner-subject <your-google-subject> \
  --host 127.0.0.1 --port 8765
```

The server listens on `127.0.0.1` only, so the machine's mesh IP address does not reach it by itself.
Let [Tailscale Serve](https://tailscale.com/docs/reference/examples/serve) forward to it:

```bash
tailscale serve --bg 8765
```

It prints an address such as `https://<machine>.<tailnet>.ts.net`. Enter that address in the client.
`tailscale serve reset` stops the forwarding.

With plain WireGuard there is no such forwarder. Start the server with `--host <wireguard-ip>`
instead, and enter `http://<wireguard-ip>:8765` in the client. The client warns that the address is
not encrypted; WireGuard encrypts the traffic between the two devices.

Tailscale is
strictly more private than a public hostname (traffic never leaves the mesh, no address
is ever publicly resolvable), at the cost of installing and maintaining a VPN mesh on
every device involved — a heavier ask than a single tunnel binary, which is why
Cloudflare Tunnel is the primary recommendation.

---

## Security properties

Remote-access mode is a server-wide trust decision, not a per-connection one — see
[why](#why-a-server-wide-toggle) below. With `--remote-access --auth --owner-subject
<sub>` active:

- **Who can reach the server**: anyone who has the tunnel's published address — the
  Cloudflare Tunnel hostname, or a device joined to the Tailscale mesh — can open a
  WebSocket connection and attempt to authenticate. The tunnel/mesh layer controls network
  reachability; it does not by itself grant any access to Artalized.
- **What authenticates them**: a verified Google identity presented at the WebSocket
  auth handshake. Remote-access mode disables the offline loopback-trust sign-in bypass
  entirely (see [why](#why-a-server-wide-toggle)), so every connection —
  including one from the server's own machine — must present a real
  `id_token` and have it verified. The only exception is the `artalized` command, described below. The token must have been issued to the Artalized client, or to an
  app that you listed in `additional_google_client_ids` of `server.json`: a token that another app
  received when you signed in there is refused.
- **What an address-holder without a matching identity can and cannot do**: they can
  open a connection and attempt to authenticate. They cannot obtain workspace-owner
  status merely by connecting or by arriving over loopback (the tunnel forwards every
  remote connection to `127.0.0.1` server-side, which is exactly the ambiguity
  remote-access mode closes). Without a Google identity whose `sub` claim matches
  `--owner-subject`, or whose email address you [added](#choose-who-may-connect), they cannot
  sign in at all.
- **What an account you added can and cannot do**: it sees and uses the projects that are
  open to it, and nothing outside a registered project. It can follow runs, write in the team
  chat of a run and start a registered pipeline. It cannot administer the server, write
  pipelines or skills, or register anything under the default owner-only policy.
  **It cannot answer a run's questions by default**: in `oauth-personal` mode only the owner can. To
  let a colleague answer, use [`api-key` mode](authentication.md), run
  `artalized workspace multi-user-write enable` and give the colleague `read-write` access to the
  project in its allowlist. A project without an allowlist (`artalized allowlist`) is open to every
  account you added. Removing an account also ends its saved sign-ins and its open connections.
- **How the `artalized` command gets in on the server's machine**: the server writes a new random
  credential to `~/.artalized/local-access/<port>` at every start, readable by your account only, and
  removes it when it stops. The command presents it. The server accepts it only from a program that
  runs under your account on this computer, not from a request that a tunnel or a website passed on,
  and not from a sandboxed step.
- **What a website can do**: nothing. A connection that a browser makes for a web page is
  refused, unless you listed that website in `allowed_origins`.

### Why a server-wide toggle

Every tunnel and mesh mechanism above forwards the remote connection to loopback on the
server's own side — from the server's point of view, the socket's peer address is
always `127.0.0.1`, whether the caller is the operator sitting at the machine or a
stranger who found the tunnel's hostname. Per-connection address-based distinction is
therefore not possible in principle. `--remote-access` is the operator's explicit
declaration that this is the situation: it disables the loopback-implies-owner shortcut
everywhere the server consults it, so ownership is decided the same way for every
caller — a verified identity matching the configured owner subject — regardless of
which socket the bytes arrived on.

Without `--remote-access` the server still refuses to trust a request that shows it was passed on:
one with a forwarding header (`X-Forwarded-For`, `CF-Connecting-IP` and the like) or with a `Host`
that is not a name of this computer. That catches a tunnel you started and forgot the option for. It
is a safety net and not a replacement for the option: a tunnel that forwards bare TCP adds no header,
and its visitors choose the `Host` themselves.

### Fail-fast startup guards

`--remote-access` refuses to start in three situations, all before any socket is bound:

- Combined with `--no-auth`: no-auth mode grants every connection an anonymous session
  with no credential check at all, which would defeat the entire purpose of disabling
  loopback trust — anyone reaching the tunnel would have unauthenticated access.
- Without `--owner-subject` configured: with loopback trust disabled and no owner
  subject to match against, no caller — including the operator connecting locally —
  could ever be recognized as the workspace owner.
- Combined with `--dev-identities`: anyone who reaches the tunnel could present one of the
  fixture identities.

A managed `--tunnel` adds its own refusals, also before any socket is bound: without
`--remote-access`, with neither a tunnel name nor `--tunnel-quick`, with both, a name without a
hostname, a missing `cloudflared` binary, and missing named-tunnel credentials. See
[Troubleshooting](#troubleshooting). A tunnel combined with `--no-auth` or without an owner
subject hits the two guards above.

---

## Verifying the auth gate without a real tunnel

The property this document depends on — that remote-access mode never grants owner
status to a connection merely for arriving on loopback — is exercised directly in the
server's own test suite (`server/tests/test_api.py`, `server/tests/test_server.py`,
search for `remote_access`/`trust_loopback`), which authenticates over the real loopback
WebSocket transport with `trust_loopback` disabled and asserts the offline sign-in
bypass no longer applies. Run it locally with:

```bash
cd server && uv run pytest tests/test_api.py tests/test_server.py -k "remote_access or trust_loopback"
```

This is the same authentication mechanism a real Cloudflare Tunnel or Tailscale
connection carries traffic for; it needs no tunnel binary or external account to verify.

To exercise the full startup surface (the CLI flag, the fail-fast guards, and the
startup banner) locally, without creating any externally visible resource:

```bash
cd server
# Refused: no-auth defeats the point of disabling loopback trust.
uv run python -m artalized_server --remote-access --no-auth
# Refused: no way to ever prove ownership once loopback trust is disabled.
uv run python -m artalized_server --remote-access
# Starts: both required flags present.
uv run python -m artalized_server --remote-access --auth --owner-subject test-owner-sub
```
