//! `ramdb-shard`: zero-2PC multi-process / multi-host sharded state layer on top of `ramdb`.

pub mod coordinator;
pub mod meta;
pub mod proto;
pub mod reshard;
pub mod server;

pub use coordinator::{ClusterConfig, Coordinator, ReadAtError, ShardReadPool};
pub use meta::{PartitionConfig, ShardMeta};
pub use proto::{ErrorCode, ShardStatus, WriteOp};
pub use reshard::{ReshardReport, reshard_offline};
pub use server::{ShardServer, init_shard};
