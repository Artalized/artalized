# Public beta

Artalized is a **public beta**. The platform is at a 0.x version, it has known gaps, and it is
published so developers can use it, build on it and report what breaks. This page states what
the beta promises, what it does not, the limits that are known today, and what has to be true
before Artalized declares 1.0.

Every surface that shows the version shows the label beside it: `artalized --version`,
the server's `--version`, and the client's login screen and Settings About page
(for example `v0.1.0 beta (abc1234) - API major 1`).

## What beta promises

- **The public contracts stay versioned.** The server API, the pack format and the pipeline
  schema each carry a version, and a change to any of them is reflected in that version. See
  [versioning.md](versioning.md) for what each bump means.
- **A breaking change may land in any minor version.** Under the pre-1.0 rule of
  REQ-PLATFORM-056, a `0.x` minor release may
  break a public contract. Every such break is recorded in the
  [changelog](../CHANGELOG.md) under "Breaking Changes", with the manual steps it needs.
- **Nothing else is guaranteed stable.** Internal modules, the on-disk state database layout,
  CLI output formatting, the client's screens and every undocumented behavior may change in any
  release without notice.

## Known limits

A limit links to the place that records it, where there is one.

1. **Watch nodes arm but never fire.** A `watch` node registers and arms, but no handler fires
   it, whatever its condition: not `git.commit`, not `fs.change`, and not a `schedule`
   condition either. The only thing that fires on the clock is a pipeline's own pipeline-level
   `schedule:` block, which the server registers from the pipeline's YAML. Evidence:
   [nodes/watch.md](nodes/watch.md#gotchas--common-misreads) and
   [pipeline-schedule.md](pipeline-schedule.md).
2. **A pipeline can use more tokens than one prompt.** Every AI step starts with its own
   instructions, so a job that is split into many AI steps can use more tokens than the same work in
   one prompt. Steps that need no judgment can be scripts, which use none. Every run records the
   tokens of each step, so you can check this for your own work.
3. **A pipeline cannot push to an `https` address.** The steps run in a sandbox without your logins,
   and the engine pushes for them over SSH. With an `https` origin, `ai commit` makes the commits and
   gives you the push command. An SSH address (`git remote set-url origin git@...`) removes the limit.
   See [the publish capability](configuration.md#the-publish_branch-and-fetch_origin-capabilities).

## Ending beta

Beta ends by changing one declared value, `AppVersionInfo.releaseStage` in the client
repository's `lib/src/config/app_version_info.dart`, from `beta`. That removes the beta label. It
changes nothing about cost: Artalized is open source under Apache 2.0 before and after 1.0.

## Exit checklist for 1.0

Artalized leaves beta and declares 1.0 when every item below is checked:

- [ ] Every known limit listed above is fixed, or documented as a permanent limit.
- [ ] The public contracts (server API, pack format, pipeline schema) are declared stable.
- [ ] A cost figure from a measured run is published.
