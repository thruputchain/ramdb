//! Publish one world update per tick while a spectator reads the previous tick.
//! Run with: cargo run -p ramdb --example game_server

mod support;

use ramdb::live::PartitionOp;
use ramdb::{Config, Database, ReadView};

const TEAM_SIZE: u32 = 64;

fn position(world: &ReadView, player: u32) -> i32 {
    let bytes = world.get(&player.to_le_bytes()).expect("player in world");
    i32::from_le_bytes(bytes.try_into().expect("four-byte position"))
}

fn main() -> ramdb::Result<()> {
    let dir = support::TempDir::new("game")?;
    let mut db = Database::open(&dir.0, Config::default())?;
    let spectator = db.reader();

    // Two teams start at opposite ends of the field.
    let spawn = db.begin_epoch();
    for player in 0..2 * TEAM_SIZE {
        let x: i32 = if player < TEAM_SIZE { -10 } else { 10 };
        spawn.put(&player.to_le_bytes(), &x.to_le_bytes())?;
    }
    spawn.sync()?;

    for tick in 1..=3 {
        let previous = spectator.snapshot();

        // Move each team one step toward the center. Keep the bytes alive
        // while the partitions borrow them.
        let mut moves = Vec::new();
        for player in 0..2 * TEAM_SIZE {
            let dx = if player < TEAM_SIZE { 1 } else { -1 };
            let x = position(&previous, player) + dx;
            moves.push((player.to_le_bytes(), x.to_le_bytes()));
        }
        let updates: Vec<_> = moves
            .iter()
            .map(|(key, value)| PartitionOp::Put { key, value, tag: 0 })
            .collect();

        // Each player belongs to one partition. RamDB can apply disjoint
        // partitions in parallel, but the tick stays private until sync.
        let (red, blue) = updates.split_at(TEAM_SIZE as usize);
        db.apply_partitions(&[red, blue])?;
        assert_eq!(spectator.snapshot().lsn(), previous.lsn());
        let lsn = db.sync()?;

        let current = spectator.snapshot();
        assert_eq!(current.lsn(), lsn);
        for player in 0..2 * TEAM_SIZE {
            let side = if player < TEAM_SIZE { -1 } else { 1 };
            assert_eq!(position(&previous, player), side * (11 - tick));
            assert_eq!(position(&current, player), side * (10 - tick));
        }
        println!(
            "Tick {tick}: red at {}, blue at {}",
            position(&current, 0),
            position(&current, TEAM_SIZE)
        );
    }
    Ok(())
}
