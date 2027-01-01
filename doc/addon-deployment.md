# Deploying an add-on into a target project

This document describes the intended operator experience for getting a third-party add-on —
Branch Atlas is the worked example — running against a real project. It is a design target,
not a description of current behavior: the last section states plainly which steps work today
and which are not built yet.

Branch Atlas is the first add-on. It is in development and not yet released: no manifest or
download of it is published. Its identifiers, commands and file names below are worked examples —
replace them with your own add-on's, and supply your own manifest, written as the developer
guide's [Declare a manifest](addon-developer-guide.md#2-declare-a-manifest) step shows.

The guiding constraint is that an operator should never have to read source code, transcribe a
secret by hand, or discover a missing piece by hitting an error at runtime.

## Three things have to arrive, and they arrive separately

An add-on is not one artifact. Three independent things converge on a target project, each
distributed by whoever owns it:

- **The pack** — server-side logic the add-on reads: capability handlers and any pipelines it
  triggers. Published by the pack author, installed into the project's workspace.
- **The add-on application** — the client the user actually opens. Released by the add-on
  author through their own channel (web bundle, mobile store, desktop installer). The platform
  never distributes it.
- **The admission** — the operator's decision to let that add-on connect to *this* deployment,
  and what it may reach. Never shipped by anyone; it is data the operator creates on their own
  server.

Keeping them separate is deliberate. It is what lets a pack, an add-on and the platform release
on their own cadences, and it is why admission can never be bundled into a download.

### An add-on and its pack are normally one product in two halves

This is the part the three-lane picture hides. Branch Atlas is inert on its own: it reads a branch
graph, and something has to serve one. That something is a pack, installed into the workspace by a
different mechanism, usually published by the same author. "Install Branch Atlas" is therefore not
one act, and there is no single artifact by that name.

The two halves stay separate on purpose, because they are different trust decisions. A client
executes no code on the host and is bounded by what the operator granted it. A pack runs on the
host. Letting the first pull in the second would mean a third party's manifest could cause code to
be fetched and executed on your machine, so registering an add-on installs nothing, and never
writes to a workspace's dependency declaration.

What the platform should do instead is tell you: an add-on declares the pack capabilities it
depends on, and admitting it reports which of them the packs in each scoped workspace actually
serve. Declared, reported, never installed automatically. Until that exists, the mismatch surfaces
as an error on the add-on's first query, naming a capability nobody told the operator was expected.

## The path

```mermaid
flowchart TD
    subgraph ship["Authors ship — own repos, own release cadence"]
        subgraph pair["usually one author, released twice"]
            pack["branch-ops pack<br/>capabilities<br/>scripts<br/>pipelines"]
            app["Branch Atlas app<br/>+ manifest.json<br/>declaring the pack<br/>capabilities it needs"]
        end
    end

    subgraph run["Operator runs — once, in the target project"]
        deps[".artalized/dependencies.json<br/>name · origin URL · sha256"]
        step1["step 1<br/>artalized-engine<br/>install-packs .<br/>fetch · verify digest · install"]
        step2["step 2<br/>artalized addon install<br/>branch-atlas"]
        confirm{"Grant what the<br/>manifest requests?"}
        profile["atlas-profile.json<br/>endpoint · credential<br/>public api major · addon"]
    end

    subgraph gains["Target project gains"]
        pack[".artalized/packs-fetched/<br/>branch-ops/<br/>capability handlers served<br/>pipelines registered"]
        store["addon_identities<br/>addon_grants<br/>addon_credentials"]
        waiting["add-on connected,<br/>holding nothing"]
        working["step 3<br/>Branch Atlas reads<br/>the profile, connects,<br/>reads the branch graph,<br/>triggers pipelines"]
    end

    pack -->|"declared in, committed"| deps
    deps --> step1
    step1 --> pack

    app -->|"manifest submitted at"| step2
    step2 --> confirm
    step2 --> profile
    confirm -->|"granted"| store
    confirm -->|"declined"| waiting
    waiting -.->|"addon grant"| store

    step2 -.->|"reports: is each declared<br/>capability served here?"| pack

    profile --> working
    pack --> working
    store --> working
```

Two things in that picture carry most of the design.

The **dotted edge from step 2 back to the installed pack** is the only thing that connects the two
channels before the very end. Without it an operator completes both steps, is told nothing, and
discovers on the add-on's first query that no installed pack serves what it calls. It reports; it
never installs.

The **two solid edges into the final state** are why that report matters: the add-on works only
where both channels have landed. A granted add-on in a project with no pack has nothing to read; an
installed pack with no grant is unreachable. Both are silent failures, which is why the last
section tracks them as separate rows.

## Step 1 — declare the pack, then install

The project states what it needs in a committed file. This is workspace-owned: hand-authored,
version-controlled, never rewritten by a deploy tool, so what the project depends on is visible
in review and travels with the repository.

```json
{
  "packs": [
    {
      "name": "branch-ops",
      "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
      "sha256": "9f2c8a1d…"
    }
  ]
}
```

Then one command, with no arguments to remember:

```bash
artalized-engine install-packs .
```

It reads the declaration, fetches anything missing, verifies it, and installs it into
`.artalized/packs-fetched/branch-ops/`. Capabilities are live immediately. Registering the pipelines the
pack ships, so they appear in the pipeline list without the operator enumerating files, is the one
part of this step still outstanding — see the status table at the end of this page.

Everything that can go wrong here is caught at install, not at first use: an unreachable origin, a
digest that does not match, a platform version the pack does not support, a malformed capability
declaration. Each failure names the pack, what was wrong, and leaves already-installed packs
untouched.

### An entry is a bare name or a name with an origin

A `packs` entry stays a bare string when the pack ships with the platform, and the two
forms mix freely in one list:

```json
{
  "packs": [
    "noop",
    {
      "name": "branch-ops",
      "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
      "sha256": "9f2c8a1d…"
    },
    {
      "name": "release-notes",
      "git": "https://github.com/example/release-notes-pack.git",
      "ref": "4f1c0e2b9a7d5c3e8b6a4f2d0c9e7b5a3f1d8c6e"
    }
  ]
}
```

An artifact origin is a `.tar.gz` reachable over HTTPS, and its `sha256` is mandatory — the digest
is what a curated index would otherwise have to vouch for, so an entry without one is refused
before anything is fetched. HTTPS is the only transport an artifact origin speaks: `http://` and
`file://` origins are refused, because the digest proves the bytes are the right ones but says
nothing about which host was read or who else read along, and a `dependencies.json` committed in a
registered repository drives this fetch on the server host. A git origin is pinned to a **full
40-character commit SHA**, which is itself the content address; a branch or a tag is refused,
because either can move under the pack after the declaration was reviewed. An entry names exactly
one of the two.

HTTPS is the only transport a **git** origin speaks either, for the same reason: the commit SHA
proves which tree was cloned but not which host was read, and the declaration that drives the clone
lives in a registered repository. So `file:///srv/other/.git`, a bare path like `/srv/other`, and
the scp-style `git@github.com:example/p.git` are all refused — a local repository is not an origin.
`ssh://` is refused too: a fetch inherits none of the engine's environment and no key material, so
it could not authenticate in any case.

A pack name is a single directory name — `branch-ops`, not `../branch-ops` or `vendor/branch-ops`.
The name is where the pack is installed, so a name carrying a path is refused rather than allowed
to reach outside `.artalized/packs-fetched/`.

An origin-bearing entry may add two more keys, `publisher` and `signature`, together or not at
all — a detached Ed25519 signature over the declaration itself, attributing it to a named
publisher:

```json
{
  "name": "branch-ops",
  "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
  "sha256": "9f2c8a1d…",
  "publisher": "acme",
  "signature": "<base64 Ed25519 signature>"
}
```

The signature is verified against the consuming workspace's own
`.artalized/trusted-publishers.json` — a file the operator, not the pack author, controls:

```json
{
  "version": 1,
  "require_signatures": false,
  "publishers": {
    "acme": {
      "name": "Acme Packs",
      "public_key": "ed25519:<base64 raw 32-byte key>"
    }
  }
}
```

Absence of this file means the workspace accepts unsigned packs and trusts no one by name. Setting
`require_signatures: true` refuses any declaration with no `publisher`/`signature` pair
(`signature_missing`); a signature naming a publisher the file does not list is refused too
(`publisher_not_trusted`), and one that fails to verify against the trusted key is refused as
`signature_invalid` — all three refusals happen before the origin is ever fetched, the same
digest-before-unpack ordering the rest of this section relies on. `install-packs` reports a
verified pack's publisher by name and id; an unsigned pack in an accepting workspace installs with
no publisher claim at all, never a false checkmark.

### What a fetch is allowed to consume

Fetching a third-party origin pulls content the platform does not trust yet, so it is bounded
before the digest can say anything about it — the digest is only knowable once the whole body has
arrived. A git origin runs through the extension sandbox under the CPU and memory limits the
operator configured, if any (`ARTALIZED_SANDBOX_CPU_SECONDS`, `ARTALIZED_SANDBOX_MEMORY_MB`); an
artifact origin is streamed by the engine. Both are bounded in time and in bytes by the same
operator knobs, so tightening one transport tightens the other with it:

| Ceiling | Default | Environment variable | What it bounds |
| --- | --- | --- | --- |
| Artifact size on the wire | 256 MB | `ARTALIZED_PACK_FETCH_MAX_ARTIFACT_MB` | An artifact origin's body |
| Total size written to disk | 512 MB | `ARTALIZED_PACK_FETCH_MAX_EXTRACTED_MB` | An artifact's downloaded archive and extracted files together, and a git origin's cloned tree |
| Archive entry count | 10000 | `ARTALIZED_PACK_FETCH_MAX_ENTRIES` | An artifact origin's archive |
| Wall-clock budget for one fetch | 300 s | `ARTALIZED_PACK_FETCH_DEADLINE_SECONDS` | Either origin kind, end to end |

Passing a ceiling fails the install the same way an unreachable origin does, naming the pack and
the origin, with every already-installed pack untouched. The extracted-size and entry ceilings are
checked against the archive's own member table before extraction, so a compression bomb is refused
rather than written out and then discovered; the downloaded archive counts toward that total too,
since it stays on disk while extraction reads it. A clone has no such table to read in advance, so its
tree is measured while git runs and the fetch is stopped as soon as it passes the ceiling; the
half-written clone is then discarded, so a refused fetch gives the disk back.

The wall-clock budget covers the whole fetch, not one socket read and not one command: an artifact
origin's download and extraction share it, and a git origin's clone and checkout share it too, each
step getting what is left rather than a fresh copy. So an origin that drips a byte at a time fails
instead of holding registration open, and a pack fetch gets a pack fetch's budget regardless of
which origin kind it is. Where the extension wall clock
(`ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS`) is tighter than the one-fetch deadline, it wins.

### Worked example: publish a pack, declare it, install it

This is the whole path an author and an operator walk, with nothing hidden. It needs no
infrastructure beyond a directory the author can upload to and a URL a consumer can fetch.

**The author publishes.** A pack is a directory holding `manifest.json` and whatever it ships —
capability handlers, node contracts, pipelines, scripts. The manifest declares the platform range
the pack supports:

```bash
cat branch-ops/manifest.json
```

```json
{
  "name": "branch-ops",
  "version": "1.2.0",
  "supported_artalized_version": ">=0.1.0, <1.0.0"
}
```

Archive that directory and take the digest of the archive — the digest is over the bytes that
travel, not over the directory:

```bash
tar czf branch-ops-1.2.0.tar.gz branch-ops/
sha256sum branch-ops-1.2.0.tar.gz
# 9f2c8a1d... branch-ops-1.2.0.tar.gz
```

Upload the archive wherever the author already hosts files — object storage, a release asset, an
FTP drop, a static web host. The upload path and the download path are unrelated; the engine only
ever speaks the latter, so any host that serves the file over HTTPS works. Publish the URL and the
digest together: the two are the whole pack identity.

**The operator declares.** In the target project, add the entry to the committed declaration:

```bash
cat .artalized/dependencies.json
```

```json
{
  "packs": [
    {
      "name": "branch-ops",
      "origin": "https://packs.example.com/branch-ops-1.2.0.tar.gz",
      "sha256": "9f2c8a1d..."
    }
  ]
}
```

**The operator installs.** One command, run in the project:

```bash
artalized-engine install-packs .
```

```text
Installed packs into /srv/projects/acme: branch-ops
```

The pack is now in the workspace, and it never passed through the platform's own tree:

```bash
ls .artalized/packs-fetched/branch-ops/
# manifest.json  pipelines/  scripts/
```

**What a wrong digest looks like.** Change one byte at the origin, or transcribe the digest wrong,
and the install refuses before unpacking anything:

```text
artalized-engine install-packs: Pack 'branch-ops' from
https://packs.example.com/branch-ops-1.2.0.tar.gz failed digest verification:
declared sha256 9f2c8a1d..., fetched sha256 41b7de90.... The artifact was not
unpacked and the workspace is unchanged.
```

**The author signs, optionally.** Generate a keypair once and hand the operator the public half;
sign each declaration with the private half:

```bash
artalized-engine publisher-keygen --out acme-publisher.key
# Wrote private key to acme-publisher.key (mode 0600).
# Public key: ed25519:M9OuviRzIL6hhwNDqibJCs5czub2Z1xpKPDTHNmgkz0=

artalized-engine sign-pack --key acme-publisher.key --publisher acme --name branch-ops \
  --origin https://packs.example.com/branch-ops-1.2.0.tar.gz --sha256 9f2c8a1d...
```

`sign-pack` prints the whole entry, `publisher` and `signature` included, ready to paste into
`.artalized/dependencies.json`. The operator adds `acme`'s public key to
`.artalized/trusted-publishers.json` once; every future `branch-ops` release the author signs with
the same key installs as verified with no further trust decision.

**What an untrusted or tampered signature looks like.** The refusal happens before the origin is
fetched, the same way a missing digest does:

```text
artalized-engine install-packs: Pack 'branch-ops' from publisher 'acme' was
refused: signature does not verify against the trusted public key. Nothing
was fetched or unpacked.
```

An origin that cannot be reached fails the same way — naming the pack and the origin — and every
pack already installed in the workspace is left byte-identical.

**Upgrading.** Point the entry at the new archive, update the digest, and name the pack explicitly
so the install does not skip it as already present:

```bash
artalized-engine install-packs . --packs branch-ops
```

The pack namespace is replaced with what the new archive ships, so a file the pack no longer
carries does not survive the upgrade. The origin still comes from the declaration, which is why
`--packs` needs the name and nothing else.

**What an unsafe upgrade looks like.** Naming the pack is deliberate, but it is not informed: a
pack can move a version, stay inside the `supported_artalized_version` range it declares, and still
delete an output field every pipeline downstream of that node reads. So when the recorded version
and the incoming one differ, the install diffs both revisions' node contracts and refuses a
breaking one before the pack namespace is touched:

```text
artalized-engine install-packs: Cannot update pack 'branch-ops' from 1.0.0 to
2.0.0: the incoming pack changes node contracts the workspace's pipelines
resolve against.
  review: output_field_removed -- output 'score' is no longer declared
The workspace is unchanged. Update the pipelines that consume these nodes
first, or install anyway with --allow-breaking-update, which applies only to
the packs named in that invocation.
```

Breaking means one of six things, and the summary says which for every affected node: a node whose
contract is gone, a removed output field, an output type that accepts less than it did, an output
field that may no longer be omitted, a changed `input` declaration, or a contract that changed and
can no longer be parsed, so nothing about it could be compared. Every other difference is
compatible and installs with no flag and no announcement: a reworded description, an output field
that arrives optional, an enum relaxed into a type that still admits every value it permitted or
given another permitted value, an added node, a change to a file that is not a contract.

The last kind is the fail-closed case rather than a difference of its own — the engine will not call
a replacement safe when it cannot read what is being replaced. Repair the malformed `contract.json`
in the pack source and republish the revision, or install it as it stands with
`--allow-breaking-update`. A contract that is equally unparseable before and after did not change
and refuses nothing.

The command exits non-zero, which is what makes the refusal reach a server-driven or UI-driven
install: a zero exit would have arrived as a stderr line logged as a warning. When the breakage is
expected, `--allow-breaking-update` applies it and reports the same summary it would have refused
with. The opt-in covers the packs that invocation names and nothing else in the workspace.

### Discovery exists; resolution still does not go through it

An origin is a location, not a name looked up somewhere. Nothing **resolves** through a central
index — that remains true, and is still deliberate — because a central index deciding what an
install fetches would make whoever runs it the gatekeeper of the ecosystem and saddle them with
availability, moderation and takedown duties the project has no intention of taking on.

Publishing needs no infrastructure beyond ordinary file hosting. A pack author uploads a tarball
over FTP, SFTP or whatever their host offers, and consumers fetch it over HTTPS — the upload path
and the download path are unrelated, and the engine only ever speaks the latter. A git repository
at a pinned commit works equally well for an author with no hosting at all, and is cloned over
HTTPS for the same reason.

What a curated index would have provided is a reason to trust the artifact. The digest provides it
instead, and provides it better: a pinned `sha256` fails closed if the file is swapped at the
origin, truncated mid-upload, or tampered with in transit, none of which an index entry would have
caught. It is also what makes the transport a non-decision.

What a curated index also would have provided — and what neither the digest nor an origin URL
provides — is a way to *find* a pack or add-on you do not already know the origin of. That gap is
now closed by the [marketplace catalog](catalog.md): a self-service discovery index a publisher
registers with directly, with no pull request against this repository. It is discovery only.
Nothing above changes because it exists: an install still reads only the workspace's own
declaration, the catalog is never consulted while installing, and it can be unreachable, withdrawn,
or shut down permanently without breaking a single existing or new install. See
[catalog.md](catalog.md) for what it stores and what it deliberately does not.

## Step 2 — admit the add-on and get a pairing profile

The add-on ships a manifest declaring what it needs. The manifest is **a request, never a
grant** — the server stores it so the operator can read what was asked for next to what is
actually held. `branch-atlas.manifest.json` below stands for the add-on's own manifest, which the
add-on's author supplies, written as the developer guide's
[Declare a manifest](addon-developer-guide.md#2-declare-a-manifest) step shows; the profile file is
written by the command itself.

```bash
artalized addon install branch-atlas --manifest branch-atlas.manifest.json \
    --output branch-atlas.profile.json
```

The operator sees exactly what they are agreeing to before anything is granted:

```text
Branch Atlas (branch-atlas) requests:
    read on this workspace
    trigger on this workspace

Grant these? [y/N]
```

One informed confirmation, not one command per grant, and not a silent auto-grant. Deny-by-default
stays a real review gate; what changes is that reviewing it costs one prompt instead of three
commands and a manual diff. Declining leaves nothing changed: no registration, no grant, and no
profile file — the confirmation is rendered from the manifest alone, so a decline never touches
the server at all.

**Signed manifests.** A manifest may carry a top-level `publisher_signature`, a detached Ed25519
signature over the manifest attributing it to a named publisher — the same signing story as a pack
declaration (see [Step 1](#an-entry-is-a-bare-name-or-a-name-with-an-origin)), verified server-side
against the trust file in the server's own anchor workspace before anything is stored:

```json
{
  "manifest_version": 1,
  "addon": "branch-atlas",
  "name": "Branch Atlas",
  "version": "1.0.0",
  "description": "Git branch overview and integration control",
  "api_major": 1,
  "capabilities": [
    { "capability": "read", "scope": "*" },
    { "capability": "trigger", "scope": "*" }
  ],
  "publisher_signature": {
    "publisher": "acme",
    "signature": "<base64 Ed25519 signature>"
  }
}
```

An author signs a manifest with `artalized-engine sign-addon --key acme-publisher.key --publisher
acme --manifest branch-atlas.manifest.json --out branch-atlas.manifest.signed.json`, where
`branch-atlas.manifest.json` is the author's own manifest (see
[Declare a manifest](addon-developer-guide.md#2-declare-a-manifest)) and the signed file is the
command's output. The signature
covers the whole manifest by canonical-JSON digest, so any edit after signing — including one
capability added silently — invalidates it; verification then refuses the manifest with the same
`signature_invalid` / `publisher_not_trusted` / `signature_missing` reason codes a pack declaration
uses, and nothing is stored. `artalized addon list` shows the resulting publisher status
(`verified` with the publisher's name and id, or `unsigned`) next to each registered add-on.

On confirmation the command writes the profile the add-on needs to `branch-atlas.profile.json`:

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

This is the [connection profile](public-addon-api.md#the-connection-profile). `endpoint` is
loopback by default, as shown above, for an add-on running on the server host; an add-on running
elsewhere needs the reachable address named explicitly — either `--endpoint
wss://artalized.example:8443` on the command line, or at the interactive prompt when the flag is
omitted. The command never derives a remote endpoint on its own; a platform-aware tunnel mechanism
that would make naming it unnecessary is a separate, still-open concern (REQ-PLATFORM-045).

This is the only moment the credential exists in readable form — the server keeps a digest, so it
cannot be printed again. Writing it to a file the add-on can consume, rather than a line the
operator must transcribe, is what keeps the secret off clipboards and out of shell history.
Re-running the command for an add-on that is already registered and active does **not** rotate the
credential or write a fresh profile: the command checks for the existing pairing first and reports
it instead, so a repeated invocation can never silently strand a live add-on with a credential that
just stopped authenticating. Rotating the credential on purpose is a separate, explicit step —
`artalized addon credential-revoke branch-atlas` followed by re-running `addon install`.

## Step 3 — point the add-on at the profile

The add-on reads the profile and connects. Nothing further is typed: the endpoint, the credential
and the API major all came from the one document the previous step produced.

If the operator skipped the grant prompt, the add-on connects successfully and can do nothing —
that is deny-by-default working as designed, not a failure. The add-on shows what it declared
against what it holds, and the exact command to close the gap:

```text
Connected to artalized.example as branch-atlas.
Waiting on:  read on this workspace

    artalized addon grant branch-atlas --capability read --scope <project-id>
```

## Who publishes what

The pack and the client are usually the same author's work, released twice. Branch Atlas the
application and the pack serving its branch graph are one product; nothing in the platform ties
them together, so the author publishes each through its own channel and the operator installs each
through its own mechanism. An add-on author therefore needs a place to publish a pack as well as a
place to publish an app.

The alternative — the platform bundling companion packs for popular add-ons — is not on the table.
It would put third-party code in the core tree, which is the one placement Extensions Ship
Independently forbids, and it would make the platform maintainer responsible for code they did not
write and cannot vouch for.

## Versions, and what each one actually checks

Four independent version concepts are in play, checked at four different moments. They do not
compose into a single number, and no one place reports them together.

| Concept | Declared in | Checked when | Failure |
|---|---|---|---|
| Platform version | the running engine and server | — | it is the thing others are checked against |
| Pack version | the pack's `manifest.json` | pack install | an installed pack that declares none is refused |
| Pack platform compatibility | the pack's `manifest.json` | pack install | the pack is refused, naming both versions |
| Public API major | the client, pinned; the server advertises its own | client discovery, before any connection | the client fails closed and can say why |
| Add-on `api_major` | the add-on manifest | registration | rejected as an incompatible major |
| Artifact digest | the workspace's dependency declaration | pack fetch, before unpacking | the artifact is refused as tampered or truncated |
| Verifying who published a pack/add-on | the declaration's `publisher`/`signature`, or the manifest's `publisher_signature` | pack fetch (before unpacking) / add-on registration (before storing) | refused unverified, untrusted, or (if required) missing |

A pack declares a `version` of its own, and it is what an operator reads and what an upgrade report
is phrased in — never what decides an install. Identity stays the digest of what arrived, which is a
stronger identity than a number an author can reuse: changed bytes reinstall however the version
reads, and an unchanged digest never reinstalls however the version moved. A pack also declares
which platform releases it works with, as a **range** in `supported_artalized_version`
(`>=0.1.0, <1.0.0`) rather than a single version — so a platform release the range already covers
does not force the author to re-release the pack. The canonical rules live in
[Pack manifest: declaring platform compatibility](artifacts.md#pack-manifest-declaring-platform-compatibility).

The checks fail closed independently, each naming what it rejected, so a wrong combination is
always caught before anything runs — but an operator assembling a deployment has to reason about
them one at a time.

## Why it is three steps and not one button

Each step is a different party's decision, and collapsing them would take a decision away from
someone who should be making it:

- **Installing a pack** puts code in the project that runs on the host. That is the project's
  choice, recorded in version control where reviewers see it.
- **Admitting an add-on** grants a third party reach into a running deployment. That is the
  operator's choice, and it is why a manifest can only ever request.
- **Opening the add-on** is the user's choice, and it must work on a machine that has neither of
  the other two permissions.

What can honestly be made friendlier is the cost of each decision — one command, one prompt, one
file — not the number of decisions.

## Where this stands today

| Step | Today |
|---|---|
| Declaring packs in `dependencies.json` | Works. A bare name resolves against the platform's own bundled packs; an object entry carries an origin saying where a third-party pack comes from |
| Installing a pack from an origin URL | Works. An artifact URL or a git repository pinned to a full commit SHA installs a pack that exists nowhere in the platform's tree |
| Verifying a pack's digest before unpacking | Works. An artifact origin's `sha256` is mandatory and checked against the fetched bytes before anything is unpacked |
| A pack surviving a platform minor release | Works. A pack declares a [range](artifacts.md#pack-manifest-declaring-platform-compatibility) in `supported_artalized_version`, so a platform release the range still covers installs the unchanged pack with no re-release |
| Seeing that a declaration has moved ahead of what is installed | Works. `install-packs` with no `--packs` compares each declaration against the workspace's recorded revision and reports every upgrade and downgrade; naming the pack applies it |
| An update not silently breaking the pipelines that use the pack | Works. A version change triggers a node-contract diff; a breaking one is refused before any byte is written, names every affected node, and exits non-zero. `--allow-breaking-update` applies it anyway, per pack |
| An add-on declaring which pack capabilities it needs | Works. A manifest's `pack_dependencies` array is reported on, never granted; registration and the on-demand `list_addon_pack_dependencies` verb name, per scoped workspace, which declared capabilities are served and by which pack (REQ-SERVER-032) |
| Registering the pipelines a pack ships | Works. Installing a pack into a registered project registers every pipeline it ships; a pipeline that fails validation is reported individually without failing the rest, and re-installing reconciles the registered set |
| Admitting an add-on, granting and revoking | Works, one command per grant |
| The pairing profile | Works. `artalized addon install <identity> --manifest <path> --output <path>` registers, confirms the manifest's requested grants, grants them, and writes the connection profile to the named file in one reviewed operation. `endpoint` is loopback by default; `--endpoint` (or the interactive prompt) names an external one for an add-on that does not run on the server host. Re-running it for an already-paired, active identity reports the existing pairing rather than rotating the credential |
| An add-on reading the profile | **Not built.** The document's shape is published and the [developer guide](addon-developer-guide.md) shows an add-on consuming it, but no first-party client implements the seam |
| Discovering a pack or add-on without already knowing its origin | Works. The [marketplace catalog](catalog.md) is a self-service, metadata-only discovery index, decoupled from install |

The pack channel now runs end to end for a pack published outside the platform's tree: an author
uploads an archive, an operator declares its URL and digest, and `install-packs` fetches, verifies
and installs it. What remains open is on the add-on side of the picture — no first-party client
reads the pairing profile it is handed.
