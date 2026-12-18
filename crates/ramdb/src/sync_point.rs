//! Test-only deterministic synchronization gates for controlled thread scheduling.
//!
//! Each [`SyncPoint`] is a single `Acquire` bitmask check when unarmed (zero overhead for
//! unrelated tests). Tests serialized under `crate::os::fault::io_test_lock()` arm a point,
//! wait for the target thread to arrive, execute interleaved operations deterministically,
//! and release the gate. Dropping a [`GateHandle`] always disarms and wakes any parked thread
//! so a test failure can never deadlock, and moving a [`GateAbortGuard`] into a worker thread
//! wakes `wait_arrived()` immediately if the worker exits or panics before reaching the gate.

use std::cell::Cell;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

const WAIT_TIMEOUT: Duration = Duration::from_secs(5);

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncPoint {
    PublishBeforeCommitted = 0,
    PublishAfterCommittedBeforeFastGc = 1,
    ReaderAfterShardLockBeforeLsn = 2,
    ReaderAfterLsnBeforeLookup = 3,
    UnpinAfterFastGcBeforeNotify = 4,
    GcAfterWatermarkBeforeSweep = 5,
    GcAfterDirtySwapBeforeShardLock = 6,
    WriteAfterWalAppendBeforeShardLock = 7,
    WriteAfterHeadDropBeforeShardMutate = 8,
    SnapshotMidScan = 9,
    ShardWriteLockBeforeAcquire = 10,
}

impl SyncPoint {
    const COUNT: usize = 11;

    #[inline]
    const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    const fn bit(self) -> u32 {
        1u32 << (self as u8)
    }
}

struct GateSlot {
    id: u64,
    target_worker: Option<u8>,
    arrived: bool,
    aborted: bool,
    released: bool,
}

static ACTIVE_MASK: AtomicU32 = AtomicU32::new(0);
static NEXT_GATE_ID: AtomicU64 = AtomicU64::new(1);
static GATE_STATE: Mutex<[Option<GateSlot>; SyncPoint::COUNT]> =
    Mutex::new([const { None }; SyncPoint::COUNT]);
static GATE_CV: Condvar = Condvar::new();

thread_local! {
    static WORKER_SLOT: Cell<Option<u8>> = const { Cell::new(None) };
}

/// RAII guard tagging the current thread with a logical worker ID for [`arm_worker`].
pub(crate) struct WorkerSlotGuard {
    prev: Option<u8>,
}

impl WorkerSlotGuard {
    pub(crate) fn enter(slot: u8) -> Self {
        let prev = WORKER_SLOT.with(|c| c.replace(Some(slot)));
        Self { prev }
    }
}

impl Drop for WorkerSlotGuard {
    fn drop(&mut self) {
        WORKER_SLOT.with(|c| c.set(self.prev));
    }
}

/// RAII guard moved into a worker thread so `wait_arrived()` wakes immediately if the worker
/// exits or panics before reaching its armed [`SyncPoint`].
pub(crate) struct GateAbortGuard {
    point: SyncPoint,
    id: u64,
}

impl Drop for GateAbortGuard {
    fn drop(&mut self) {
        let mut gates = GATE_STATE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = gates[self.point.index()].as_mut()
            && slot.id == self.id
            && !slot.arrived
        {
            slot.aborted = true;
            ACTIVE_MASK.fetch_and(!self.point.bit(), Ordering::AcqRel);
            GATE_CV.notify_all();
        }
    }
}

/// RAII handle for an armed one-shot [`SyncPoint`] gate.
pub(crate) struct GateHandle {
    point: SyncPoint,
    id: u64,
    released: bool,
}

pub(crate) fn arm(point: SyncPoint) -> GateHandle {
    arm_inner(point, None)
}

pub(crate) fn arm_worker(point: SyncPoint, worker: u8) -> GateHandle {
    arm_inner(point, Some(worker))
}

fn arm_inner(point: SyncPoint, target_worker: Option<u8>) -> GateHandle {
    let id = NEXT_GATE_ID.fetch_add(1, Ordering::Relaxed);
    let mut gates = GATE_STATE.lock().unwrap_or_else(|e| e.into_inner());
    assert!(
        gates[point.index()].is_none(),
        "sync_point::{point:?} armed twice concurrently"
    );
    gates[point.index()] = Some(GateSlot {
        id,
        target_worker,
        arrived: false,
        aborted: false,
        released: false,
    });
    ACTIVE_MASK.fetch_or(point.bit(), Ordering::Release);
    GateHandle {
        point,
        id,
        released: false,
    }
}

/// Outcome of [`GateHandle::wait_arrived_for`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    Arrived,
    Aborted,
    TimedOut,
}

impl GateHandle {
    /// Create a [`GateAbortGuard`] to move into the target worker thread.
    pub(crate) fn abort_guard(&self) -> GateAbortGuard {
        GateAbortGuard {
            point: self.point,
            id: self.id,
        }
    }

    /// Block until the target thread reaches this gate, aborts, or `timeout` elapses.
    /// Panics if the gate slot was unexpectedly cleared.
    pub(crate) fn wait_arrived_for(&self, timeout: Duration) -> WaitOutcome {
        let deadline = Instant::now() + timeout;
        let mut gates = GATE_STATE.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            match gates[self.point.index()].as_ref() {
                Some(slot) if slot.id == self.id && slot.arrived => return WaitOutcome::Arrived,
                Some(slot) if slot.id == self.id && slot.aborted => return WaitOutcome::Aborted,
                Some(slot) if slot.id == self.id => {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return WaitOutcome::TimedOut;
                    }
                    let (next, _) = GATE_CV
                        .wait_timeout(gates, rem)
                        .unwrap_or_else(|e| e.into_inner());
                    gates = next;
                }
                _ => panic!(
                    "sync_point::{:?} gate cleared unexpectedly before arrival",
                    self.point
                ),
            }
        }
    }

    /// Block until the target thread reaches this gate. Returns `true` if the thread arrived,
    /// or `false` if its [`GateAbortGuard`] dropped before arriving. Panics on timeout or
    /// unexpected slot disappearance.
    pub(crate) fn wait_arrived(&self) -> bool {
        match self.wait_arrived_for(WAIT_TIMEOUT) {
            WaitOutcome::Arrived => true,
            WaitOutcome::Aborted => false,
            WaitOutcome::TimedOut => panic!(
                "sync_point::{:?} timed out waiting for target thread to arrive",
                self.point
            ),
        }
    }

    /// Release the parked thread and disarm the gate.
    pub(crate) fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut gates = GATE_STATE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = gates[self.point.index()].as_mut()
            && slot.id == self.id
        {
            slot.released = true;
            gates[self.point.index()] = None;
            ACTIVE_MASK.fetch_and(!self.point.bit(), Ordering::AcqRel);
            GATE_CV.notify_all();
        }
    }
}

impl Drop for GateHandle {
    fn drop(&mut self) {
        self.release_inner();
    }
}

#[inline]
pub(crate) fn hit(point: SyncPoint) {
    if (ACTIVE_MASK.load(Ordering::Acquire) & point.bit()) == 0 {
        return;
    }
    hit_slow(point);
}

#[cold]
fn hit_slow(point: SyncPoint) {
    let cur_worker = WORKER_SLOT.with(Cell::get);
    let mut gates = GATE_STATE.lock().unwrap_or_else(|e| e.into_inner());
    let Some(slot) = gates[point.index()].as_mut() else {
        return;
    };
    if slot.arrived || slot.aborted || slot.released {
        return;
    }
    if let Some(target) = slot.target_worker
        && cur_worker != Some(target)
    {
        return;
    }

    let gate_id = slot.id;
    slot.arrived = true;
    ACTIVE_MASK.fetch_and(!point.bit(), Ordering::AcqRel);
    GATE_CV.notify_all();

    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match gates[point.index()].as_ref() {
            Some(s) if s.id == gate_id && !s.released => {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    gates[point.index()] = None;
                    GATE_CV.notify_all();
                    panic!("sync_point::{point:?} timed out waiting for release");
                }
                let (next, _) = GATE_CV
                    .wait_timeout(gates, rem)
                    .unwrap_or_else(|e| e.into_inner());
                gates = next;
            }
            _ => return,
        }
    }
}
