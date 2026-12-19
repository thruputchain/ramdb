# RamDB examples

Run these commands from the repository root with Rust 1.96 or later on Unix.
Each example creates a temporary database, checks the results and cleans up
after a successful run.

## Start with inventory

[Receive a shipment](../crates/ramdb/examples/inventory.rs) with one writer and a stock report.

```sh
cargo run -p ramdb --example inventory
```

The report reads the bolt count before the shipment and the nut count after it.
Both reads use the same `ReadView`, so the report sees 10 bolts and 20 nuts.
A fresh view after reopening sees all 15 bolts and 28 nuts. The log sequence
number (LSN) advances from 1 to 2 when the shipment commits.

## When two customers want the last box

[Reserve stock](../crates/ramdb-tx/examples/transactions.rs) with `ramdb-tx`.

```sh
cargo run -p ramdb-tx --example transactions
```

In the first example, one coordinator decides what to write. Here, two customers
make independent decisions based on the same stock count. A barrier gives both
transactions the same starting snapshot. Only one reservation commits.
`transact` retries the other request, which now sees zero stock. Either customer
can win. Send a confirmation only when `transact` returns `Ok(true)`.

## When many updates belong to one tick

[Advance a game world](../crates/ramdb/examples/game_server.rs) with two teams of 64 players.

```sh
cargo run -p ramdb --example game_server
```

Each team owns a disjoint set of player IDs. `apply_partitions` can update the
teams in parallel. One `sync()` publishes the tick. A spectator can still read
every player's previous position from a pinned view.

## When stock lives on two servers

[Read both counts over TCP](../crates/ramdb-shard/examples/shard_client.rs) with `ramdb-shard`.

```sh
cargo run -p ramdb-shard --example shard_client
```

The client starts two temporary servers in one process, replays the opening
stock and the shipment, then reads both shards at LSN 2. Try the same client
[with separate processes](../crates/ramdb-shard/README.md#running-shardd)
to see how it skips blocks that both shards already have.

## More examples

| Example | What to look for | Run |
| --- | --- | --- |
| [Ledger](../crates/ramdb/examples/ledger.rs) | Workers apply transfers while auditors check total supply. Reopen the ledger at an earlier commit. | `cargo run -p ramdb --example ledger` |
| [Group commit](../crates/ramdb/examples/group_commit.rs) | A server batches independent writes and acknowledges each client after sync. | `cargo run -p ramdb --example group_commit` |
| [Sharded store](../crates/ramdb/examples/sharded.rs) | Eight embedded databases recover from a partial commit and replay the missing block. | `cargo run -p ramdb --example sharded` |

The embedded sharding example can regenerate each block from its height. In a real
application, persist the block in an external log before committing it to the
shards. On restart, align the shards and replay any later blocks before serving
reads. At LSN 10, skip the first ten blocks and replay from `log[10]` (block 11).
For shards on separate hosts, see [ramdb-shard](../crates/ramdb-shard/README.md).

## Embedding with live reads

Host engines that drive their own worker pool and need uncommitted read
visibility can use `ramdb::live` (`Database::put_tagged`,
`Database::apply_parallel`, `Database::sync`, and `Database::latest_reader`)
instead of `Epoch`/`Reader`. Because `LatestReader` reads raw in-memory state
without checking poison status, stop serving reads and reopen immediately if
`Database::is_poisoned()` becomes `true`, keep and reap `SnapshotHandle` (or
monitor `DbStats::snapshot_failures` / `last_snapshot_error`), track memory via
`Database::memory_stats()`, and treat `sync()` I/O errors as uncertain until
reopen. See [AGENTS.md](../AGENTS.md#embedding-with-live-reads).
