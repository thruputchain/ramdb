#![forbid(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fresh_dir(tag: &str) -> TempDirGuard {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let path = std::env::temp_dir().join(format!("ramdb-tx-{tag}-{pid}-{nanos}-{seq}"));
    let _ = fs::remove_dir_all(&path);
    TempDirGuard(path)
}

#[test]
fn tc_crash_oracle_smoke_all_regimes() {
    let dir = fresh_dir("tc-crash-smoke");
    let out = Command::new(env!("CARGO_BIN_EXE_tc_crash_test"))
        .arg(&dir.0)
        .arg("4")
        .output()
        .expect("spawn tc_crash_test smoke");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "tc_crash_test smoke failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );
    assert!(
        stdout.contains("tc_crash_test PASSED:"),
        "unexpected tc_crash_test stdout:\n{stdout}"
    );
    assert!(
        stdout.contains("tc_log_gc=true"),
        "expected post-genesis TcLog GC in smoke output:\n{stdout}"
    );
}

#[test]
fn tc_crash_oracle_negative_control() {
    let dir = fresh_dir("tc-crash-neg");
    let out = Command::new(env!("CARGO_BIN_EXE_tc_crash_test"))
        .arg(&dir.0)
        .arg("--negative-control")
        .output()
        .expect("spawn tc_crash_test --negative-control");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "tc_crash_test --negative-control failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );
    assert!(
        stdout.contains("tc_crash_test NEGATIVE CONTROL PASSED:"),
        "unexpected negative control stdout:\n{stdout}"
    );
}
