//! Store a provider's key pair in a running `datamancerd`.
//!
//! ```text
//! read -r KEY_ID && read -rs SECRET && printf '%s\n%s\n' "$KEY_ID" "$SECRET" |
//!   cargo run -p datamancer-client --features app --example provision_credentials -- \
//!     alpaca paper
//! ```
//!
//! Arguments: `<provider> <paper|live> [--socket <path>]`. The key id and then
//! the secret are read as two lines of standard input, so neither shows in the
//! process list or the environment; the program writes neither back. The
//! socket defaults to the platform's well-known control endpoint. When no
//! daemon answers there, the program fails: it starts none and creates no
//! daemon log.
//!
//! Before storing, the daemon checks the pair for the mode given, with one
//! read-only request to the provider (`check-credentials`), and a pair that
//! is not accepted for it is not stored. The store holds one pair per
//! provider, and the provider's `account_type` selects the endpoints it is
//! used against.
//!
//! Prints `stored <provider> (<mode>)`. Otherwise the exit status is a
//! failure and the output is the daemon's error code, or why the pair was
//! not stored.

use std::error::Error;
use std::io::BufRead;
use std::path::PathBuf;
use std::process::ExitCode;

use datamancer_client::app::{AdminHandle, Ensure, EnsureConfig};
use datamancer_client::codes::Code;
use datamancer_client::protocol::uds::CheckKind;
use datamancer_client::{
    Client as _, ClientError, Connect as _, ConnectCause, Mode, ProviderCredentials, Secret,
};
use datamancer_core::ProviderId;

const USAGE: &str = "usage: provision_credentials <provider> <paper|live> [--socket <path>]";

struct Args {
    provider: ProviderId,
    mode: Mode,
    socket: Option<PathBuf>,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Option<Args> {
    let provider = args.next()?.parse().ok()?;
    let mode = args.next()?.parse().ok()?;
    let socket = match args.next() {
        None => None,
        Some(flag) if flag == "--socket" => Some(PathBuf::from(args.next()?)),
        Some(_) => return None,
    };
    args.next().is_none().then_some(Args {
        provider,
        mode,
        socket,
    })
}

/// The next line of `input` without its line ending; an error when there is
/// none or it is empty.
fn read_field(input: &mut impl BufRead, name: &str) -> Result<String, Box<dyn Error>> {
    let mut line = String::new();
    input.read_line(&mut line)?;
    line.truncate(line.trim_end_matches(['\r', '\n']).len());
    if line.is_empty() {
        return Err(format!("no {name} on standard input").into());
    }
    Ok(line)
}

/// Why a check of the pair does not let it be stored; `None` when the
/// provider accepted it.
fn not_accepted(check: CheckKind<'_>) -> Option<&'static str> {
    match check {
        CheckKind::Accepted => None,
        CheckKind::Refused { .. } => Some("the provider refused the key"),
        CheckKind::Unsendable { .. } => Some("the pair cannot be a provider's key"),
        CheckKind::PastDeadline | CheckKind::Unreachable => {
            Some("the provider could not be reached to check the key")
        }
        _ => Some("the check did not accept the key"),
    }
}

/// Check the pair for the mode and, when it is accepted, store it. The inner
/// result is the daemon's answer, its error code when it refused.
async fn check_and_store(
    daemon: &AdminHandle,
    args: &Args,
    credentials: ProviderCredentials,
) -> Result<Result<(), String>, Box<dyn Error>> {
    // A check names a brokerage, which may hold several providers' keys.
    let rows = match daemon.provider_status().await {
        Ok(rows) => rows,
        Err(ClientError::Refused(refusal)) => return Ok(Err(refusal.code.to_string())),
        Err(e) => return Err(e.into()),
    };
    let Some(row) = rows
        .iter()
        .find(|row| row.entries().iter().any(|e| *e.entry() == args.provider))
    else {
        return Ok(Err(Code::UnknownProvider.to_string()));
    };
    let check = match daemon
        .check_credentials(row.brokerage(), args.mode, credentials.clone())
        .await
    {
        Ok(check) => check,
        Err(ClientError::Refused(refusal)) => return Ok(Err(refusal.code.to_string())),
        Err(e) => return Err(e.into()),
    };
    if let Some(why) = not_accepted(check.kind()) {
        return Err(format!("not stored for {}: {why}", args.mode.as_str()).into());
    }
    match daemon.set_credentials(&args.provider, credentials).await {
        Ok(()) => Ok(Ok(())),
        Err(ClientError::Refused(refusal)) => Ok(Err(refusal.code.to_string())),
        Err(e) => Err(e.into()),
    }
}

/// Connect to the daemon that is already running and [`check_and_store`].
async fn provision(
    args: &Args,
    credentials: ProviderCredentials,
) -> Result<Result<(), String>, Box<dyn Error>> {
    // `Ensure` spawns a daemon when none answers, after opening its log:
    // an empty path spawns nothing, and the null device keeps no log.
    let mut config = EnsureConfig::new(
        PathBuf::new(),
        format!("provision-credentials-{}", std::process::id()),
    );
    config.control_socket.clone_from(&args.socket);
    config.log_path = Some(PathBuf::from(if cfg!(windows) {
        "NUL"
    } else {
        "/dev/null"
    }));
    let link = match Ensure::new(config).connect(1).await {
        Ok(link) => link,
        Err(err) => match err.cause {
            ConnectCause::DaemonMissing { .. } => {
                // Also reached by a daemon that is up but missed the ping's
                // timeout, so name only what was seen.
                let at = args
                    .socket
                    .clone()
                    .or_else(datamancer_client::default_control_socket)
                    .map_or_else(
                        || "its control socket".to_owned(),
                        |p| p.display().to_string(),
                    );
                return Err(format!("no daemon answered at {at}").into());
            }
            ConnectCause::Refused(refusal) => return Ok(Err(refusal.code.to_string())),
            _ => return Err(err.into()),
        },
    };
    let answer = check_and_store(&link.admin, args, credentials).await;
    link.client.close().await;
    answer
}

async fn run(args: &Args) -> Result<Result<(), String>, Box<dyn Error>> {
    let mut input = std::io::stdin().lock();
    let key_id = read_field(&mut input, "key id")?;
    let secret = Secret::new(read_field(&mut input, "secret")?);
    provision(args, ProviderCredentials::ApiKeyPair { key_id, secret }).await
}

#[tokio::main]
async fn main() -> ExitCode {
    let Some(args) = parse_args(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    };
    match run(&args).await {
        Ok(Ok(())) => {
            println!("stored {} ({})", args.provider, args.mode.as_str());
            ExitCode::SUCCESS
        }
        Ok(Err(code)) => {
            println!("{code}");
            ExitCode::FAILURE
        }
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
