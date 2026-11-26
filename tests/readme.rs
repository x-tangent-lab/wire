//! Runs the examples that the README gives as files, with the command of
//! this crate.

use std::path::Path;

use test_support::readme;

#[test]
fn the_commands_of_the_readme_print_what_it_shows() {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join("readme");
    let command = Path::new(env!("CARGO_BIN_EXE_port-forward"));
    if let Err(difference) = readme::check(include_str!("../README.md"), &folder, &[command]) {
        panic!("{difference}");
    }
}
