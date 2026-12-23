#[test]
fn every_container_has_an_owner() {
    trailrock_test_owner::assert_every_container_has_an_owner(
        env!("CARGO_MANIFEST_DIR"),
        &["src", "tests"],
    );
}
