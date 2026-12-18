//! Receive a shipment while a stock report is in progress.
//! Run with: cargo run -p ramdb --example inventory

mod support;

use ramdb::{Config, Database, ReadView};

fn stock(view: &ReadView, item: &[u8]) -> u32 {
    let bytes = view.get(item).expect("item in catalog");
    u32::from_le_bytes(bytes.try_into().expect("four-byte quantity"))
}

fn main() -> ramdb::Result<()> {
    let dir = support::TempDir::new("inventory")?;
    let mut db = Database::open(&dir.0, Config::default())?;
    let reader = db.reader();

    let opening = db.begin_epoch();
    opening.put(b"bolts", &10u32.to_le_bytes())?;
    opening.put(b"nuts", &20u32.to_le_bytes())?;
    opening.sync()?;

    // Start a report, then receive a shipment between the two reads.
    let report = reader.snapshot();
    let bolts = stock(&report, b"bolts");

    // The coordinator reads current stock independently of the report.
    let on_hand = db.snapshot();
    let shipment = db.begin_epoch();
    shipment.put(b"bolts", &(stock(&on_hand, b"bolts") + 5).to_le_bytes())?;
    shipment.put(b"nuts", &(stock(&on_hand, b"nuts") + 8).to_le_bytes())?;
    drop(on_hand);
    assert_eq!(stock(&reader.snapshot(), b"bolts"), 10);
    let lsn = shipment.sync()?;
    assert_eq!(stock(&reader.snapshot(), b"nuts"), 28);

    let nuts = stock(&report, b"nuts");
    assert_eq!((bolts, nuts), (10, 20));
    println!(
        "Report at LSN {} saw {bolts} bolts and {nuts} nuts",
        report.lsn()
    );
    drop(report);
    drop(reader);
    drop(db);

    // Both new counts survive a restart.
    let reopened = Database::open(&dir.0, Config::default())?;
    let current = reopened.snapshot();
    assert_eq!(current.lsn(), lsn);
    let bolts = stock(&current, b"bolts");
    let nuts = stock(&current, b"nuts");
    assert_eq!((bolts, nuts), (15, 28));
    println!("Reopened at LSN {lsn} with {bolts} bolts and {nuts} nuts");
    Ok(())
}
