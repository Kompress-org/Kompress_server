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
    Check,
    Enroll(PathBuf),
}

pub fn cli_command() -> Command {
    Command::new("netbird")
        .about("Inspect or enroll the external NetBird agent; does not access the database")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(Command::new("status").about("Print sanitized agent status as JSON")
            .arg(Arg::new("check").long("check").action(clap::ArgAction::SetTrue)
                .help("Fail unless the agent, listener configuration, and advertised DNS are ready")))
        .subcommand(Command::new("enroll")
            .about("Enroll/connect the installed agent using a setup-key file")
            .arg(Arg::new("setup-key-file").long("setup-key-file").required(true)
                .value_parser(clap::value_parser!(PathBuf))))
}

pub fn cli_action(matches: &ArgMatches) -> Option<Action> {
    match matches.subcommand() {
        Some(("status", args)) if args.get_flag("check") => Some(Action::Check),
        Some(("status", _)) => Some(Action::Status),
        Some(("enroll", args)) => args.get_one::<PathBuf>("setup-key-file").cloned().map(Action::Enroll),
        _ => None,
    }
}

pub async fn run_cli(action: &Action) -> Result<(), Error> {
    let config = Config::from_env()?;
    let status = match action {
        Action::Status => status::read(&config).await?,
        Action::Check => {
            let listen = config::listener_from_env()?;
            let current = status::read(&config).await?;
            current.endpoint(&config, listen).await?;
            current
        }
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
    wait_for_ready(&config, listen).await?;
    Ok(())
}

pub(crate) async fn wait_for_ready(config: &Config, listen: SocketAddr) -> Result<(), Error> {
    let deadline = tokio::time::Instant::now() + config.startup_timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(Error::StartupTimeout);
        }
        let result = match status::read_with_timeout(config, remaining.min(config.status_timeout)).await {
            Ok(current) => match current.require_connected() {
                Ok(()) => {
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::StartupTimeout);
                    }
                    let endpoint = current.endpoint_with_timeout(config, listen, remaining.min(config.status_timeout)).await?;
                    tracing::info!(%endpoint, "NetBird gRPC endpoint configured; client reachability depends on network policies");
                    return Ok(());
                }
                Err(error) => error,
            },
            Err(error) => error,
        };
        if !matches!(result, Error::Disconnected | Error::ServiceUnavailable | Error::Timeout) {
            return Err(result);
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::sleep(remaining.min(std::time::Duration::from_millis(250))).await;
    }
}

pub struct Monitor(tokio::task::JoinHandle<()>);

impl Drop for Monitor {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn start_monitor(listen: SocketAddr) -> Result<Option<Monitor>, Error> {
    if !config::enabled()? {
        return Ok(None);
    }
    let config = Config::from_env()?;
    // Recheck after database initialization, before starting application services.
    check_connection(&config, listen).await?;
    Ok(Some(spawn_monitor(config, listen)))
}

async fn check_connection(config: &Config, listen: SocketAddr) -> Result<(), Error> {
    status::read(config).await?.endpoint(config, listen).await?;
    Ok(())
}

#[derive(Default)]
struct Health {
    error: Option<Error>,
}

impl Health {
    fn update(&mut self, result: Result<(), Error>) {
        let error = result.err();
        if error != self.error {
            match error {
                Some(error) => tracing::warn!(%error, "NetBird connectivity degraded"),
                None => tracing::info!("NetBird connectivity recovered"),
            }
            self.error = error;
        }
    }
}

fn spawn_monitor(config: Config, listen: SocketAddr) -> Monitor {
    Monitor(tokio::spawn(async move {
        let mut health = Health::default();
        loop {
            tokio::time::sleep(config.monitor_interval).await;
            health.update(check_connection(&config, listen).await);
        }
    }))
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
