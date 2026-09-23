use clap::{Arg, Command as ClapCommand, builder::OsStringValueParser, error::ErrorKind};
use std::{ffi::OsString, path::PathBuf};

pub enum Command {
    Server,
    Migrate,
    ResetServerIdentity(uuid::Uuid),
    Psql(Vec<OsString>),
    Dump,
    Restore(PathBuf),
    SyncEcb,
    BackfillEcb,
    #[cfg(feature = "remote-access-netbird")]
    Netbird(server::remote_access_netbird::Action),
}

pub fn parse() -> Command {
    let matches = clap_command().get_matches();
    match matches.subcommand() {
        Some(("server", _)) => Command::Server,
        Some(("migrate", _)) => Command::Migrate,
        Some(("reset-server-identity", arguments)) => {
            let Some(expected) = arguments.get_one::<uuid::Uuid>("expected-id") else {
                clap_command().error(ErrorKind::MissingRequiredArgument, "--expected-id is required").exit();
            };
            Command::ResetServerIdentity(*expected)
        }
        Some(("psql", arguments)) => Command::Psql(
            arguments
                .get_many::<OsString>("arguments")
                .into_iter()
                .flatten()
                .cloned()
                .collect(),
        ),
        Some(("dump", _)) => Command::Dump,
        Some(("restore", arguments)) => {
            let Some(file) = arguments.get_one::<PathBuf>("file") else {
                clap_command()
                    .error(ErrorKind::MissingRequiredArgument, "a dump file is required")
                    .exit();
            };
            Command::Restore(file.clone())
        }
        Some(("sync-ecb", _)) => Command::SyncEcb,
        Some(("backfill-ecb", _)) => Command::BackfillEcb,
        #[cfg(feature = "remote-access-netbird")]
        Some(("netbird", arguments)) => {
            let Some(action) = server::remote_access_netbird::cli_action(arguments) else {
                clap_command().error(ErrorKind::MissingSubcommand, "a NetBird command is required").exit();
            };
            Command::Netbird(action)
        }
        _ => clap_command()
            .error(ErrorKind::MissingSubcommand, "a command is required")
            .exit(),
    }
}

fn clap_command() -> ClapCommand {
    let command = ClapCommand::new("server")
        .about("Komp Accounting gRPC server and database administration")
        .after_help(
            "The database is selected at process startup. In embedded mode it defaults to \
             komp_ac; select another database with RUST_DB_NAME.\n\n\
             Restore example:\n  \
             RUST_DB_NAME=restored server restore /path/to/file.dump\n  \
             RUST_DB_NAME=restored server server",
        )
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(ClapCommand::new("server").about("Start gRPC and apply pending migrations"))
        .subcommand(ClapCommand::new("reset-server-identity")
            .about("Assign a new identity to a restored clone and revoke its copied sessions")
            .arg(Arg::new("expected-id").long("expected-id").required(true).value_parser(clap::value_parser!(uuid::Uuid))))
        .subcommand(ClapCommand::new("migrate").about("Apply pending database migrations"))
        .subcommand(
            ClapCommand::new("psql")
                .about("Open psql for the configured database")
                .arg(
                    Arg::new("arguments")
                        .num_args(0..)
                        .trailing_var_arg(true)
                        .allow_hyphen_values(true)
                        .value_parser(OsStringValueParser::new()),
                ),
        )
        .subcommand(
            ClapCommand::new("dump")
                .about("Write a verified dump of the configured database")
                .long_about(
                    "Write a verified custom-format dump of the database selected by \
                     RUST_DB_NAME. The archive and its SHA-256 file are written to PG_DUMP_DIR.",
                ),
        )
        .subcommand(
            ClapCommand::new("restore")
                .about("Restore a pg_dump archive into the configured empty database")
                .long_about(
                    "Restore a custom-format pg_dump archive into the database selected by \
                     RUST_DB_NAME. The archive is verified first and a non-empty target is refused.",
                )
                .arg(
                    Arg::new("file")
                        .help("Custom-format .dump archive to restore")
                        .required(true)
                        .value_parser(clap::value_parser!(PathBuf)),
                ),
        )
        .subcommand(ClapCommand::new("sync-ecb").about("Import missing ECB reference rates"))
        .subcommand(
            ClapCommand::new("backfill-ecb")
                .about("Import the complete ECB reference-rate history"),
        );
    #[cfg(feature = "remote-access-netbird")]
    let command = command.subcommand(server::remote_access_netbird::cli_command());
    command
}
