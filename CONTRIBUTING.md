# Contributing

Start with [README.md](README.md), [docs/religion.md](docs/religion.md),
[docs/architecture.md](docs/architecture.md), and
[docs/testing.md](docs/testing.md). The workspace targets MSRV Rust 1.96 and
keeps all three library crates (`ramdb`, `ramdb-shard`, `ramdb-tx`) strictly
`libc`-only with zero additional third-party dependencies (enforced in CI).

Contributors without repository write access should fork the repository and
open a pull request against `main`. Repository writers can use feature branches
in this repository. Fork PRs run on GitHub-hosted runners; same-repository PRs,
main pushes, and maintainer workflows use Namespace. Both paths run the same
checks. Outside-contributor workflows may need a repository writer's approval
before running; workflow approval and approval to merge are separate.

Reviewers are chosen manually. Merging normally requires approval from someone
with repository write access. Members of `core-maintainers` may explicitly
bypass review approval when merging a pull request; required CI checks and the
other branch protections still apply.

Describe the concrete problem, resulting behavior, and checks you ran. Include a
regression test when it verifies a meaningful behavior change. Keep unrelated
changes separate, preserve on-disk and wire format compatibility, and keep
`unsafe` isolated to the documented leaf modules (`ramdb-tx` enforces
`#![forbid(unsafe_code)]`).

Use [issues](https://github.com/thruputchain/ramdb/issues) for bug reports and
feature proposals. For a substantial API or architectural change, explain the
intended behavior in an issue before implementing it. Maintainers review
contributions as capacity permits; an open issue does not guarantee a timeline.

Follow the [code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities through
the private channel in [SECURITY.md](SECURITY.md).

Unless explicitly stated otherwise, contributions are submitted under this
repository's [Apache-2.0 license](LICENSE). Submit only material you have the
right to contribute and preserve third-party notices and attribution.

## Dependency updates

[Dependabot](.github/dependabot.yml) checks Rust and GitHub Actions
dependencies weekly. Routine third-party version updates wait until a release
is at least eight days old. First-party packages and shared actions are exempt.

The cooldown controls Dependabot's version selection. Security-update PRs can
open immediately and still need the usual review and CI checks. CI's
`dependency-policy` job enforces `deny.toml` and the 8-day cooldown on
`Cargo.lock`.
