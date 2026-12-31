//! `bench-node --max-concurrent-effects`: its help, and what it means.

use std::num::NonZeroUsize;
use std::process::Command;

use truso_bench::procs;
use truso_runtime::DEFAULT_MAX_CONCURRENT_EFFECTS;

#[test]
fn the_help_says_that_0_is_no_limit() {
    let help = Command::new(env!("CARGO_BIN_EXE_bench-node"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout).unwrap();
    let help = help.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(help.contains("--max-concurrent-effects <"), "{help}");
    assert!(help.contains("0 is no limit"), "{help}");
}

#[test]
fn a_node_has_no_limit_with_0_and_the_default_of_the_runtime_without_the_option() {
    assert_eq!(procs::effect_limit(Some(0)), None);
    assert_eq!(procs::effect_limit(Some(8)), NonZeroUsize::new(8));
    let default = NonZeroUsize::new(DEFAULT_MAX_CONCURRENT_EFFECTS);
    assert!(default.is_some());
    assert_eq!(procs::effect_limit(None), default);
}
