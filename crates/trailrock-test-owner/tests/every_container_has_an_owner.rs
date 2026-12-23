/// The whole repository, also a package that has no such test of its own.
#[test]
fn every_container_has_an_owner() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    trailrock_test_owner::assert_every_container_has_an_owner(root, &["."]);
}
