//! Optional integration with the official, independently managed NetBird agent.
//! Startup only inspects it; enrollment is an explicit local CLI operation.

mod command;
pub mod config;
pub mod error;
pub mod setup;
pub mod status;

#[cfg(all(test, unix))]
mod process_tests;

use std::{net::SocketAddr, path::PathBuf};

use clap::{Arg, ArgMatches, Command};
use config::Config;
use error::Error;

pub enum Action {
    Status,
    Enroll(PathBuf),
}

pub fn cli_command() -> Command {
    Command::new("netbird")
        .about("Inspect or enroll the external NetBird agent; does not access the database")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(Command::new("status").about("Print sanitized agent status as JSON"))
        .subcommand(Command::new("enroll")
            .about("Enroll/connect the installed agent using a setup-key file")
            .arg(Arg::new("setup-key-file").long("setup-key-file").required(true)
                .value_parser(clap::value_parser!(PathBuf))))
}

pub fn cli_action(matches: &ArgMatches) -> Option<Action> {
    match matches.subcommand() {
        Some(("status", _)) => Some(Action::Status),
        Some(("enroll", args)) => args.get_one::<PathBuf>("setup-key-file").cloned().map(Action::Enroll),
        _ => None,
    }
}

pub async fn run_cli(action: &Action) -> Result<(), Error> {
    let config = Config::from_env()?;
    let status = match action {
        Action::Status => status::read(&config).await?,
        Action::Enroll(path) => setup::enroll(&config, path).await?,
    };
    println!("{}", serde_json::to_string_pretty(&status).map_err(|_| Error::UnsupportedStatus)?);
    Ok(())
}

/// An enabled deployment requires an explicit listener on this peer's NetBird address.
pub async fn inspect_startup(listen: SocketAddr) -> Result<(), Error> {
    if !config::enabled()? {
        return Ok(());
    }
    let config = Config::from_env()?;
    let status = status::read(&config).await?;
    let endpoint = status.endpoint(&config, listen).await?;
    tracing::info!(%endpoint, "NetBird gRPC endpoint configured; client reachability depends on network policies");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrollment_requires_a_file_and_never_accepts_a_key_argument() {
        assert!(cli_command().try_get_matches_from(["netbird", "enroll"]).is_err());
        assert!(cli_command().try_get_matches_from(["netbird", "enroll", "--setup-key", "secret"]).is_err());
        let matches = cli_command().try_get_matches_from(["netbird", "enroll", "--setup-key-file", "/private/key"]).unwrap();
        assert!(matches!(cli_action(&matches), Some(Action::Enroll(_))));
    }
}
