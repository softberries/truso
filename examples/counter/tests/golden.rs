//! The counter still reads the journal and snapshot its first version
//! wrote (`tests/fixtures/v1`).

use counter::{Cmd, Counter};
use truso_testkit::{AgentHarness, GoldenFixture};

/// The fixture written by the counter at schema version 1.
const V1: &str = "tests/fixtures/v1";

#[test]
fn counter_reads_its_v1_fixture() -> anyhow::Result<()> {
    GoldenFixture::load(V1)?.check::<Counter>()?;
    Ok(())
}

/// Writes the version-1 fixture; refuses if it exists. Run once with
/// `cargo test -p counter --test golden -- --ignored`, then check the
/// files in.
#[test]
#[ignore = "writes the checked-in fixture"]
fn write_v1_fixture() -> anyhow::Result<()> {
    let mut h = AgentHarness::<Counter>::new("acct-1");
    h.send(Cmd::Add { amount: 2 })
        .send(Cmd::Add { amount: 3 })
        .send(Cmd::Add { amount: -1 });
    h.save_fixture(V1)?;
    Ok(())
}
