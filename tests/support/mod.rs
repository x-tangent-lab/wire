//! Shared short temporary-directory helper for Unix socket integration tests.

use std::fs;
use std::path::PathBuf;

/// Short temporary directory under `/tmp` so Unix socket paths stay well below
/// Linux's 108-byte `sun_path` limit even when `CARGO_TARGET_TMPDIR` includes
/// a target triple or deep workspace path.
pub struct SocketDir(PathBuf);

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
