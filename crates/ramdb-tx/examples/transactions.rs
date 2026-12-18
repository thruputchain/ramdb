//! Two customers try to reserve the last box of bolts.
//! Run with: cargo run -p ramdb-tx --example transactions

use std::sync::Barrier;
use std::thread;

use ramdb::Config;
use ramdb_tx::{TxConfig, TxEngine};

fn reserve(engine: &TxEngine, customer: &[u8], start: &Barrier) -> ramdb_tx::Result<bool> {
    let mut first_attempt = true;
    engine.transact(|tx| {
        // Demo only: both transactions have pinned the same initial snapshot.
        // A retry runs alone, so it must not wait for the other customer.
        if first_attempt {
            first_attempt = false;
            start.wait();
        }

        let bytes = tx.get(b"bolts")?.expect("bolts in catalog");
        let stock = u32::from_le_bytes(bytes.try_into().expect("four-byte quantity"));
        if stock == 0 {
            return Ok(false);
        }

        // The stock change and the reservation commit together.
        tx.put(b"bolts", &(stock - 1).to_le_bytes())?;
        tx.put(customer, b"reserved")?;
        Ok(true)
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("ramdb-ex-tx-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let engine = TxEngine::open_local(&dir, Config::default(), TxConfig::default())?;
    engine.transact(|tx| tx.put(b"bolts", &1u32.to_le_bytes()))?;

    let start = Barrier::new(2);
    let (alice, bob) = thread::scope(|s| {
        let alice = s.spawn(|| reserve(&engine, b"alice", &start));
        let bob = reserve(&engine, b"bob", &start);
        (alice.join().unwrap(), bob)
    });
    let (alice, bob) = (alice?, bob?);

    // Only notify customers after transact returns. The losing closure ran
    // again on a fresh snapshot and found the box was already gone.
    assert_ne!(alice, bob);
    assert_eq!(engine.stats().tx_conflicts, 1);
    let mut report = engine.begin()?;
    let values = report.get_many(&[b"bolts", b"alice", b"bob"])?;
    report.commit()?;
    assert_eq!(values[0].as_deref(), Some(0u32.to_le_bytes().as_slice()));
    assert_eq!(
        values[1].as_deref(),
        alice.then_some(b"reserved".as_slice())
    );
    assert_eq!(values[2].as_deref(), bob.then_some(b"reserved".as_slice()));
    let winner = if alice { "Alice" } else { "Bob" };
    println!("{winner} reserved the last box. One conflict, one retry, no overselling.");

    drop(engine);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
