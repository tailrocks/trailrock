use std::fs;
use std::path::Path;

/// Every constructor of a container image that this repository uses.
const STARTS: [&str; 1] = ["Postgres::default()"];

/// Calls `check` with every Rust file below `dir`, build output and hidden folders left out.
fn rust_files(dir: &Path, check: &mut impl FnMut(&Path, &str)) {
    for entry in fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("dir entry").path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.is_dir() {
            if name != "target" && !name.starts_with('.') && name != "trailrock-test-owner" {
                rust_files(&path, check);
            }
        } else if path.extension().is_some_and(|e| e == "rs") {
            check(&path, &fs::read_to_string(&path).expect("read file"));
        }
    }
}

/// A new test that starts a container without the label would leave it behind when killed.
#[test]
fn every_container_has_an_owner() {
    let root = Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
    let mut containers = 0;
    rust_files(root, &mut |path, text| {
        let started: usize = STARTS.iter().map(|start| text.matches(start).count()).sum();
        let owned = text.matches("trailrock_test_owner::owner()").count();
        assert!(
            owned >= started,
            "{}: {started} containers, {owned} with an owner",
            path.display()
        );
        containers += started;
    });
    assert!(
        containers > 0,
        "no container found: is the search still right?"
    );
}
