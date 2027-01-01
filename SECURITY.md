# Security Policy

This policy covers the Artalized platform (server, pipeline engine, CLI, UI client) and the
marketplace catalog (`catalog/`), including packs and add-ons listed on a catalog deployment.

## Reporting a vulnerability

**Primary channel — GitHub Security Advisories.** Use the "Report a vulnerability" button on this
repository's [Security tab](https://github.com/Artalized/artalized/security/advisories/new) for
a private report. This keeps the report confidential until a fix is available and is the
preferred channel for anything affecting the platform itself (server, pipeline engine, CLI, UI
client) or the catalog service's own code.

**Secondary channel — email.** For a reporter who cannot use GitHub, or for a vulnerability found
in a *listed* pack or add-on rather than the platform itself, email
`security@artalized.com`.

Please include:

- What you found and where (component, file/endpoint, version or commit).
- Steps to reproduce, or a proof of concept.
- The impact you believe it has.

Please do not open a public GitHub issue for a security report.

## Response commitment

- **Acknowledgment**: within 3 business days of a report reaching either channel above.
- **Initial triage** (severity assessment, whether it is accepted as a vulnerability): within 10
  business days of acknowledgment.
- **Resolution target**: a fix, mitigation, or documented risk-acceptance decision within 90 days
  of triage for a confirmed vulnerability, sooner for anything actively exploitable. A reporter is
  kept informed of progress against this target.

## Scope: the catalog and listed entries

The marketplace catalog (`catalog/`) is a self-hostable, metadata-only discovery index — see
[doc/catalog.md](doc/catalog.md). It performs no review of what is submitted (every entry carries
a constant self-submitted/no-review/no-endorsement disclosure), so two different kinds of report
apply to it:

- **A vulnerability in the catalog's own code** (the HTTP service, its storage, its
  authentication) — report it here, through either channel above.
- **Abuse or a vulnerability in a *listed* pack or add-on** — file an abuse report directly
  against the catalog entry: `POST /v1/entries/<entry_id>/reports` (no publisher account
  required — see [doc/catalog.md § Abuse reporting](doc/catalog.md#abuse-reporting)). Use this
  channel's email instead when the report needs to stay private before the listing is acted on
  (for example, a vulnerability in the pack's code that should not be disclosed publicly by
  filing a plainly-readable report against it).

A catalog deployment's operator reviews filed reports and can suspend or remove the affected
entry. Moderation authority is delegated to whoever operates that catalog deployment, not
centralized in a single Artalized-run instance — see
[doc/catalog.md § Moderation](doc/catalog.md#moderation-suspend-and-remove).

## Compromised publisher account recovery

If a catalog publisher's token is lost or compromised, the account holder does not need to
regain access to their old token to recover: contact the operator of the specific catalog
deployment the account is registered on (or `security@artalized.com` if that operator cannot be
reached directly), and once the operator has verified the request out-of-band (for example,
against the email address the account was registered with), the operator invalidates the old
token and issues a new one via a moderator-authenticated action that needs no cooperation from
the old token at all — see
[doc/catalog.md § Publisher account recovery](doc/catalog.md#publisher-account-recovery).

## Supported versions

Artalized is in public beta. Security fixes are made on the `master` branch and released in the next
version, so only the newest release is supported. Upgrade to it to get a fix.
