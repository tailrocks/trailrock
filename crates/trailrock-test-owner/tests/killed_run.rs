use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::Duration;

const CHILD: &str = "TRAILROCK_TEST_OWNER_CHILD";
const IMAGE: &str = "postgres:19";

fn docker(args: &[&str]) -> Option<String> {
    let out = Command::new("docker").args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// A container of this process, as a test makes one, and the name of its anonymous volume.
fn container() -> (String, String) {
    let label = format!(
        "{}={}",
        trailrock_test_owner::LABEL,
        trailrock_test_owner::owner()
    );
    let id = docker(&["create", "--label", &label, IMAGE]).expect("docker create");
    let format = "{{range .Mounts}}{{.Name}}{{end}}";
    let volume = docker(&["inspect", "--format", format, &id]).expect("docker inspect");
    assert!(!volume.is_empty(), "the image has no volume");
    (id, volume)
}

/// The run that gets killed: the test below starts this binary again with `CHILD` set.
#[test]
fn run_to_kill() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let (id, volume) = container();
    writeln!(std::io::stderr(), "made {id} {volume}").expect("report");
    sleep(Duration::from_mins(10));
}

#[test]
fn a_killed_run_leaves_no_container_and_no_volume() {
    // as the other Postgres tests: without Docker this passes, unless CI insists on it
    if docker(&["version"]).is_none()
        && std::env::var("TRAILROCK_REQUIRE_DOCKER").as_deref() != Ok("1")
    {
        eprintln!("skipped: no Docker");
        return;
    }
    let (live_id, live_volume) = container();

    let mut run = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "run_to_kill", "--nocapture"])
        .env(CHILD, "1")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the run");
    let made = BufReader::new(run.stderr.take().expect("stderr"))
        .lines()
        .map(|line| line.expect("read the run"))
        .find_map(|line| line.strip_prefix("made ").map(str::to_owned))
        .expect("the run made no container");
    let (id, volume) = made.split_once(' ').expect("id and volume");
    run.kill().expect("SIGKILL the run");
    run.wait().expect("wait for the run");

    let gone = (0..60).any(|_| {
        sleep(Duration::from_secs(1));
        docker(&["inspect", id]).is_none() && docker(&["volume", "inspect", volume]).is_none()
    });
    // the container of a run that still lives is not touched
    let live = docker(&["inspect", &live_id]).is_some()
        && docker(&["volume", "inspect", &live_volume]).is_some();
    docker(&["rm", "-f", "-v", &live_id]).expect("remove this run's container");
    assert!(gone, "the killed run left {id} or {volume}");
    assert!(live, "a running test lost its container");
}
