# Security policy

Report suspected vulnerabilities privately through
[GitHub private vulnerability reporting](https://github.com/thruputchain/ramdb/security/advisories/new).
Include the affected version or commit, reproduction steps, expected impact,
and a minimal example. Keep signing keys, access tokens, and personal data out
of reports and attachments.

The `thruputchain/core-maintainers` team handles reports and coordinates fixes
and disclosure. Please use a public issue for ordinary bugs and support
questions, and the private reporting form for vulnerabilities.

## Supported versions

Security fixes target the latest published release and the current default
branch (`main`). Reports affecting older releases are welcome, but maintainers
may ask users to upgrade rather than provide a backport.

## Scope

This repository contains:

- `ramdb`: the embedded persistent RAM-resident key-value store, WAL/snapshot
  storage format, and recovery engine.
- `ramdb-shard`: the zero-2PC multi-process/multi-host sharded cluster layer
  (`shardd`, `Coordinator`, `ShardReadPool`, offline resharding). Note that
  `shardd` speaks an unauthenticated binary TCP protocol intended only for
  trusted private cluster networks or authenticating tunnels (see
  [crates/ramdb-shard/README.md](crates/ramdb-shard/README.md)).
- `ramdb-tx`: the Deuteronomy-style strictly serializable transaction layer
  (`TxEngine`, `TcLog`, `TcOverlay`).

A public source release is not a claim that every component has received an
independent security audit.
