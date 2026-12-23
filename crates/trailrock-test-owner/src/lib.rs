//! A test removes its container when the container value is dropped. A run that is killed, or that aborts in its
//! cleanup, never drops it. So each test process puts its own [`owner`] on its containers, and a watcher process
//! removes exactly those, with their anonymous volumes, when the test process is gone.
//!
//! ```ignore
//! Postgres::default().with_label(trailrock_test_owner::LABEL, trailrock_test_owner::owner())
//! ```

use std::os::unix::process::CommandExt as _;
use std::process::{Child, Command, Stdio};
use std::sync::LazyLock;
use std::time::{SystemTime, UNIX_EPOCH};

/// The container label that names the test process.
pub const LABEL: &str = "trailrock.test-owner";

/// `cat` ends when the pipe closes, which the kernel does when the test process ends. The pause lets Docker finish a
/// container that the process had asked for just before it was killed. `$0` is the label of this one process.
const SWEEP: &str = r#"trap '' HUP INT TERM
cat >/dev/null
sleep 5
ids=$(docker ps -aq --filter "label=$0")
[ -z "$ids" ] || docker rm -f -v $ids"#;

/// The value of [`LABEL`] for this process. The first call starts the watcher.
pub fn owner() -> &'static str {
    // The watcher stays in this static, which is never dropped: its pipe stays open as long as the process lives.
    static OWNER: LazyLock<(String, Child)> = LazyLock::new(|| {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after 1970")
            .as_nanos();
        let owner = format!("{}-{nanos}", std::process::id());
        let watcher = Command::new("sh")
            .args(["-c", SWEEP, &format!("{LABEL}={owner}")])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            // its own group, so that what kills the test's group leaves the watcher alive
            .process_group(0)
            .spawn()
            .expect("start the container watcher");
        (owner, watcher)
    });
    &OWNER.0
}
