//! Shared helpers for integration tests: short Unix socket temp directories
//! and a race-free filter for intentionally triggered, caught test panics.

use std::fs;
use std::path::PathBuf;
use std::sync::Once;

/// Prefix marking intentional panics inside tests that verify `catch_unwind`
/// isolation; all other panics pass through to Rust's default panic hook.
#[allow(dead_code)]
pub const EXPECTED_PANIC_PREFIX: &str = "[expected-panic] ";

/// Installs a process-wide panic hook once per test binary that suppresses
/// stderr backtraces only for intentional panics prefixed with
/// [`EXPECTED_PANIC_PREFIX`], keeping any unexpected crash loud and visible.
#[allow(dead_code)]
pub fn silence_expected_panics() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let msg = info
                .payload()
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str));
            if msg.is_some_and(|m| m.starts_with(EXPECTED_PANIC_PREFIX)) {
                return;
            }
            prev(info);
        }));
    });
}

/// Short temporary directory under `/tmp` so Unix socket paths stay well below
/// Linux's 108-byte `sun_path` limit even when `CARGO_TARGET_TMPDIR` includes
/// a target triple or deep workspace path.
#[allow(dead_code)]
pub struct SocketDir(PathBuf);

#[allow(dead_code)]
impl SocketDir {
    pub fn new(prefix: &str, name: &str) -> SocketDir {
        let dir = std::env::temp_dir().join(format!("wire-{prefix}-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        SocketDir(dir)
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for SocketDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
