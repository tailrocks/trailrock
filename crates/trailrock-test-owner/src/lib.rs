//! A test removes its container when the container value is dropped. A run that is killed, or that aborts in its
//! cleanup, never drops it. So each test process puts its own [`owner`] on its containers, and a watcher process
//! removes exactly those, with their anonymous volumes, when the test process is gone.
//!
//! ```ignore
//! Postgres::default().with_label(trailrock_test_owner::LABEL, trailrock_test_owner::owner())
//! ```

use std::fs;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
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

/// Every way in which this repository makes a container.
const MADE: [&str; 1] = ["Postgres::default()"];
/// What gives a container its owner.
const OWNED: [&str; 1] = ["trailrock_test_owner::owner()"];

/// Fails when a Rust file below one of the folders `dirs` of `root` makes a container without an [`owner`]: a killed run
/// would leave it behind. CI runs only the tests of the packages that a change touches, so each package that makes
/// containers has a test that calls this for its own folders.
pub fn assert_every_container_has_an_owner(root: &str, dirs: &[&str]) {
    let mut files = Vec::new();
    for dir in dirs {
        rust_files(&Path::new(root).join(dir), &mut files);
    }
    let mut containers = 0;
    for path in files {
        let text = fs::read_to_string(&path).expect("read file");
        let made = count(&text, &MADE);
        let owned = count(&text, &OWNED);
        assert!(
            owned >= made,
            "{}: {made} containers, {owned} with an owner",
            path.display()
        );
        containers += made;
    }
    assert!(containers > 0, "found no container: is MADE up to date?");
}

fn count(text: &str, words: &[&str]) -> usize {
    words.iter().map(|word| text.matches(word).count()).sum()
}

/// This crate names the words and makes no container for a test, so it is left out. So are build output and hidden folders.
fn rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    if !dir.is_dir() {
        return;
    }
    for entry in fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("dir entry").path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.is_dir() {
            if name != "target" && name != "trailrock-test-owner" && !name.starts_with('.') {
                rust_files(&path, found);
            }
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}
