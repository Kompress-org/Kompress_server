// src/dump/mod.rs
//
// Logical dumps of the accounting database and its legal archive.
//
// pgBackRest copies the cluster at disk level. A dump copies the pair as
// data, which is what survives a move to another machine or a PostgreSQL major
// version upgrade. Everything here is about producing a file that is either
// complete and restorable, or absent.

mod config;
pub mod grpc;
mod pgbackrest;
pub(crate) mod process;
mod restore;
mod runner;

pub use config::DumpConfig;
pub use restore::{DumpArchive, list_archives, resolve_archive, restore};
pub use runner::{DumpReport, run};

const WORKING: &str = "accounting.dump";
const ARCHIVE: &str = "archive.dump";

/// Read both members through to their CRC. Never use paths supplied by the ZIP.
fn read_bundle(path: &std::path::Path, target: Option<&std::path::Path>) -> anyhow::Result<()> {
    use std::{fs::File, io, os::unix::fs::OpenOptionsExt};

    let mut bundle = zip::ZipArchive::new(File::open(path)?)?;
    anyhow::ensure!(bundle.len() == 2, "Expected a paired Kompress dump");
    for name in [WORKING, ARCHIVE] {
        let mut member = bundle.by_name(name)?;
        anyhow::ensure!(
            member.is_file()
                && member.compression() == zip::CompressionMethod::Stored
                && member.size() == member.compressed_size()
                && member.size() > 0,
            "Invalid dump member {name}"
        );
        let copied = match target {
            Some(dir) => {
                let mut file = File::options()
                    .create_new(true)
                    .write(true)
                    .mode(0o600)
                    .open(dir.join(name))?;
                io::copy(&mut member, &mut file)?
            }
            None => io::copy(&mut member, &mut io::sink())?,
        };
        anyhow::ensure!(copied == member.size(), "Incomplete dump member {name}");
    }
    Ok(())
}
