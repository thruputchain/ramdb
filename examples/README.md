# RamDB examples

Run these commands from the repository root. Each example creates its own
temporary database, checks the results, and cleans up after a successful run.

## Start with inventory

[Receive a shipment](../crates/ramdb/examples/inventory.rs) with one writer and a stock report.

```sh
cargo run -p ramdb --example inventory
```

The report reads the bolt count before the shipment and the nut count after it.
Both reads use the same `ReadView`, so the report sees 10 bolts and 20 nuts.
A fresh view after reopening sees all 15 bolts and 28 nuts.

## When two customers want the last box

[Reserve stock](../crates/ramdb-tx/examples/transactions.rs) with `ramdb-tx`.

```sh
cargo run -p ramdb-tx --example transactions
```

In the first example, one coordinator decides what to write. Here, two customers
make independent decisions based on the same stock count. A barrier gives both
transactions the same starting snapshot. Only one reservation commits.
`transact` retries the other request, which now sees zero stock. Either customer
can win. Send confirmations only after `transact` returns successfully.

## When many updates belong to one tick

[Advance a game world](../crates/ramdb/examples/game_server.rs) with two teams of 64 players.

```sh
cargo run -p ramdb --example game_server
```

Each team owns a disjoint set of player IDs. `apply_partitions` can update the
teams in parallel. One `sync()` publishes the tick. A spectator can still read
every player's previous position from a pinned view.

## More examples

| Example | What to look for | Run |
| --- | --- | --- |
| [Ledger](../crates/ramdb/examples/ledger.rs) | Workers apply transfers while auditors check total supply. Reopen the ledger at an earlier commit. | `cargo run -p ramdb --example ledger` |
| [Group commit](../crates/ramdb/examples/group_commit.rs) | A server batches independent writes and acknowledges each client after sync. | `cargo run -p ramdb --example group_commit` |
| [Sharded store](../crates/ramdb/examples/sharded.rs) | Eight embedded databases recover from a partial commit and replay the missing block. | `cargo run -p ramdb --example sharded` |

The sharded example can regenerate each block from its height. In a real
application, persist the block in an external log before committing it to the
shards. On restart, align the shards and replay any later blocks before serving
reads. If the shards agree on block 10, replay starts at block 11.
For shards on separate hosts, see [ramdb-shard](../crates/ramdb-shard/README.md).
