//! Sync cost model: a sync costs a fixed flush plus the part of the epoch's WAL
//! transfer that did not overlap the put phase. An estimate, not an exact model.

/// One `tx_bench` batch: about 16 transfers × 2 puts × 24 B records plus frame overhead.
pub const TX_BATCH_BYTES: f64 = 1024.0;
/// Measured `wal_bytes` of one `qualify` epoch.
pub const QUALIFY_EPOCH_BYTES: f64 = 9_437_184.0;
/// Measured WAL bytes of one `churn` epoch (about 25 MB).
pub const CHURN_EPOCH_BYTES: f64 = 25_000_000.0;

/// Sorts `samples` in place and returns the sample at index
/// `round(p / 100 × (n − 1))`.
///
/// Panics if `samples` is empty.
pub fn percentile(samples: &mut [f64], p: f64) -> f64 {
    assert!(!samples.is_empty(), "percentile of empty sample set");
    samples.sort_by(f64::total_cmp);
    let idx = (p / 100.0 * (samples.len() - 1) as f64).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

/// Commit size at which the transfer time equals the flush cost.
pub fn break_even_bytes(flush_s: f64, bandwidth_bps: f64) -> f64 {
    flush_s * bandwidth_bps
}

/// Sync seconds ≈ flush + max(transfer − put, tail), where transfer = `wal_bytes` ÷
/// bandwidth and tail = (`wal_bytes` − `writeback_bytes`) ÷ bandwidth.
///
/// Early writeback starts moving `writeback_bytes` during the put phase, so at best the put
/// time hides that much transfer. The tail, written after the last writeback call, always moves
/// inside the sync. Without writeback (`writeback_bytes` = 0) this is flush + transfer.
/// `writeback_bytes` counts frame headers and `wal_bytes` does not; the ~0.4% skew is below the
/// model's noise, and the tail clamps at 0.
pub fn predict_sync_s(
    flush_s: f64,
    wal_bytes: f64,
    writeback_bytes: f64,
    put_s: f64,
    bandwidth_bps: f64,
) -> f64 {
    let transfer = wal_bytes / bandwidth_bps;
    let tail = (wal_bytes - writeback_bytes).max(0.0) / bandwidth_bps;
    flush_s + (transfer - put_s).max(tail)
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Class {
    FlushBound,
    Mixed,
    BandwidthBound,
}

impl Class {
    pub fn as_str(self) -> &'static str {
        match self {
            Class::FlushBound => "flush-bound",
            Class::Mixed => "mixed",
            Class::BandwidthBound => "bandwidth-bound",
        }
    }
}

/// Classifies by `r = commit_bytes / break_even`. Both bounds are exclusive:
/// `r < 0.25` is flush-bound, `r > 4` is bandwidth-bound, else mixed.
pub fn classify(commit_bytes: f64, break_even: f64) -> Class {
    let r = commit_bytes / break_even;
    if r < 0.25 {
        Class::FlushBound
    } else if r > 4.0 {
        Class::BandwidthBound
    } else {
        Class::Mixed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn break_even_matches_hog1_devices() {
        assert!((break_even_bytes(5.0e-3, 3.9e9) - 19.5e6).abs() < 1.0e3);
        assert!((break_even_bytes(77.0e-6, 616.0e6) - 47_432.0).abs() < 1.0);
    }

    #[test]
    fn predict_without_writeback_adds_flush_and_transfer() {
        // qualify on md0: 5.0 ms + 9.44 MB / 3.9 GB/s = 7.42 ms
        let s = predict_sync_s(5.0e-3, QUALIFY_EPOCH_BYTES, 0.0, 3.0e-3, 3.9e9);
        assert!((s - 7.42e-3).abs() < 0.01e-3);
    }

    #[test]
    fn predict_with_writeback_hides_transfer_behind_puts() {
        // 25 MB at 500 MB/s = 50 ms of transfer, 24 MB written back early, 1 MB tail = 2 ms.
        let (flush, wal, wb, bw) = (0.1e-3, 25.0e6, 24.0e6, 500.0e6);
        // Puts (13 ms) shorter than the transfer: the rest of the transfer remains.
        let s = predict_sync_s(flush, wal, wb, 13.0e-3, bw);
        assert!((s - (0.1e-3 + 37.0e-3)).abs() < 1.0e-6);
        // Puts (100 ms) longer than the transfer: only the tail remains.
        let s = predict_sync_s(flush, wal, wb, 100.0e-3, bw);
        assert!((s - (0.1e-3 + 2.0e-3)).abs() < 1.0e-6);
        // Written-back count above the payload count: the tail clamps at 0.
        let s = predict_sync_s(flush, wal, wal * 1.01, 100.0e-3, bw);
        assert!((s - flush).abs() < 1.0e-9);
    }

    #[test]
    fn classify_hog1_reference_workloads() {
        let md0 = break_even_bytes(5.0e-3, 3.9e9);
        assert_eq!(classify(TX_BATCH_BYTES, md0), Class::FlushBound);
        assert_eq!(classify(QUALIFY_EPOCH_BYTES, md0), Class::Mixed);
        assert_eq!(classify(CHURN_EPOCH_BYTES, md0), Class::Mixed);
        let plp = break_even_bytes(77.0e-6, 616.0e6);
        assert_eq!(classify(TX_BATCH_BYTES, plp), Class::FlushBound);
        assert_eq!(classify(QUALIFY_EPOCH_BYTES, plp), Class::BandwidthBound);
        assert_eq!(classify(CHURN_EPOCH_BYTES, plp), Class::BandwidthBound);
    }

    #[test]
    fn classify_thresholds_are_exclusive() {
        assert_eq!(classify(25.0, 100.0), Class::Mixed);
        assert_eq!(classify(24.9, 100.0), Class::FlushBound);
        assert_eq!(classify(400.0, 100.0), Class::Mixed);
        assert_eq!(classify(400.1, 100.0), Class::BandwidthBound);
    }

    #[test]
    fn class_labels() {
        assert_eq!(Class::FlushBound.as_str(), "flush-bound");
        assert_eq!(Class::Mixed.as_str(), "mixed");
        assert_eq!(Class::BandwidthBound.as_str(), "bandwidth-bound");
    }

    #[test]
    fn percentile_nearest_rank() {
        let mut v = vec![5.0, 1.0, 3.0, 2.0, 4.0];
        assert_eq!(percentile(&mut v, 50.0), 3.0);
        assert_eq!(percentile(&mut v, 99.0), 5.0);
        assert_eq!(percentile(&mut v, 0.0), 1.0);
    }
}
