//! Maxwell market data server executable.
//!
//! The executable provides configuration validation,
//! deterministic runtime initialization checks, and the `run`
//! command, which consumes a native Maxwell UDP feed.
//!
//! Downstream network sessions and production feed adapters
//! will be introduced after the upstream runtime is validated.

#![forbid(unsafe_code)]

use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use maxwell_core::{FeedId, MonotonicTimestamp, SessionId, Side, StreamId};

use maxwell_server::config::ServerConfig;
use maxwell_server::error::{ServerError, ServerResult};
use maxwell_server::runtime::{FloorMode, RUN_USAGE, RunOptions};
use maxwell_server::server::Server;

use signal_hook::consts::{SIGINT, SIGTERM};

// ============================================================
// Commands
// ============================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Command {
    Help,
    Version,
    CheckConfig,
    SelfCheck,
    Metrics,
    Run,
}

impl Command {
    fn parse() -> ServerResult<Self> {
        let mut args = env::args().skip(1);

        let command = match args.next().as_deref() {
            None | Some("--help") | Some("-h") => Self::Help,

            Some("--version") | Some("-V") => Self::Version,

            Some("--check-config") => Self::CheckConfig,

            Some("--self-check") => Self::SelfCheck,

            Some("--metrics") => Self::Metrics,
            // The run command parses its own options.
            Some("run") => return Ok(Self::Run),

            Some(_) => {
                return Err(ServerError::InvalidConfig("unknown command-line argument"));
            }
        };

        if args.next().is_some() {
            return Err(ServerError::InvalidConfig(
                "unexpected additional command-line argument",
            ));
        }

        Ok(command)
    }
}

// ============================================================
// Output
// ============================================================

fn print_help() {
    println!(
        "Maxwell Market Data Server {}\n\
         \n\
         Usage:\n\
         \x20 maxwell-server [COMMAND]\n\
         \n\
         Commands:\n\
         \x20 --help, -h       Display this help message\n\
         \x20 --version, -V    Display the application version\n\
         \x20 --check-config   Validate default configuration\n\
         \x20 --self-check     Verify runtime initialization\n\
         \x20 --metrics        Export initial Prometheus metrics\n\
         \x20 run [OPTIONS]    Consume a native Maxwell UDP feed\n\
         \n\
         {RUN_USAGE}\n\
         \x20 --create-planck-floor DIR      Enroll a managed Planck stream in a new directory\n\
         \x20 --resume-planck-floor DIR      Require a saved stream identity and a fresh snapshot\n\
         \x20 --book-export FILE             Write resting orders CSV after synchronized shutdown\n\
         \n\
         Downstream network sessions are not enabled.",
        env!("CARGO_PKG_VERSION"),
    );
}

fn print_version() {
    println!("maxwell-server {}", env!("CARGO_PKG_VERSION"),);
}

// ============================================================
// Runtime construction
// ============================================================

fn default_feed() -> FeedId {
    FeedId::new(StreamId::new(1), SessionId::new(1))
}

fn create_server() -> ServerResult<Server> {
    Server::new(ServerConfig::default(), default_feed())
}

// ============================================================
// Command implementations
// ============================================================

fn check_config() -> ServerResult<()> {
    let config = ServerConfig::default();

    config.validate()?;

    println!("Maxwell server configuration is valid.");

    Ok(())
}

fn self_check() -> ServerResult<()> {
    let mut server = create_server()?;

    println!("Maxwell server initialization check");
    println!("Initial lifecycle: {}", server.state());

    // This is an isolated synthetic feed. No external
    // upstream market is associated with this baseline.
    server.start_empty(MonotonicTimestamp::new(0))?;

    let status = server.status();

    println!("Lifecycle: {}", status.lifecycle);
    println!("Synchronized: {}", status.synchronized);
    println!("Publication watermark: {}", status.publication_watermark,);
    println!("Next upstream sequence: {}", status.next_expected.raw(),);
    println!("Registered instruments: {}", status.registered_instruments,);
    println!("Connected sessions: {}", status.connected_sessions,);

    server.poll(MonotonicTimestamp::new(1))?;

    server.begin_shutdown(MonotonicTimestamp::new(2))?;

    server.finish_shutdown(MonotonicTimestamp::new(3))?;

    println!("Final lifecycle: {}", server.state());
    println!("Runtime initialization check passed.");

    Ok(())
}

fn export_metrics() -> ServerResult<()> {
    let mut server = create_server()?;

    server.start_empty(MonotonicTimestamp::new(0))?;

    let stdout = io::stdout();
    let mut writer = stdout.lock();

    server.metrics().write_prometheus(&mut writer)?;

    Ok(())
}

/// Returns a flag that SIGINT and SIGTERM raise.
///
/// The first signal asks the runtime to stop, so the server
/// shuts down in order and the summary is printed. A second
/// signal ends the process at once, in case shutdown hangs.
fn stop_flag() -> ServerResult<Arc<AtomicBool>> {
    let flag = Arc::new(AtomicBool::new(false));

    for signal in [SIGINT, SIGTERM] {
        // Registered first, so it acts only when the flag has
        // already been raised by an earlier signal.
        signal_hook::flag::register_conditional_shutdown(signal, 1, Arc::clone(&flag))?;
        signal_hook::flag::register(signal, Arc::clone(&flag))?;
    }

    Ok(flag)
}

/// Separate filesystem options from feed configuration.
fn run_arguments(
    args: impl IntoIterator<Item = String>,
) -> ServerResult<(RunOptions, Option<PathBuf>, Option<FloorMode>)> {
    let mut args = args.into_iter();
    let mut runtime_args = Vec::new();
    let mut export = None;
    let mut floor = None;
    while let Some(arg) = args.next() {
        if matches!(
            arg.as_str(),
            "--create-planck-floor" | "--resume-planck-floor"
        ) {
            if floor.is_some() {
                return Err(ServerError::InvalidConfig("duplicate Planck floor"));
            }
            let dir = args
                .next()
                .filter(|s| !s.is_empty() && !s.starts_with("--"))
                .ok_or(ServerError::InvalidConfig("missing Planck floor directory"))?;
            floor = Some(if arg == "--create-planck-floor" {
                FloorMode::Create(dir.into())
            } else {
                FloorMode::Resume(dir.into())
            });
        } else if arg == "--book-export" {
            if export.is_some() {
                return Err(ServerError::InvalidConfig("duplicate --book-export"));
            }
            let path = args
                .next()
                .filter(|value| !value.is_empty() && !value.starts_with("--"))
                .ok_or(ServerError::InvalidConfig(
                    "--book-export requires a file path",
                ))?;
            export = Some(PathBuf::from(path));
        } else {
            runtime_args.push(arg);
        }
    }
    if matches!(floor, Some(FloorMode::Resume(_)))
        && runtime_args.iter().any(|a| a == "--session-id")
    {
        return Err(ServerError::InvalidConfig("resume assigns the session"));
    }
    Ok((RunOptions::parse(runtime_args)?, export, floor))
}

/// Exports the actual reconstructed order registries, not published events.
fn export_book(server: &Server, path: &Path, expected: usize) -> ServerResult<()> {
    let mut rows = Vec::new();
    for book in server.pipeline().books().iter() {
        for order in book.orders().iter() {
            if order.quantity().is_zero() {
                return Err(ServerError::InvariantViolation(
                    "zero quantity in book export",
                ));
            }
            rows.push((book.instrument_id().raw(), order.order_id().raw(), *order));
        }
    }
    if rows.len() != expected {
        return Err(ServerError::InvariantViolation(
            "book export row count mismatch",
        ));
    }
    rows.sort_unstable_by_key(|row| (row.0, row.1));

    // Never overwrite an existing diagnostic artifact.
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let result = (|| -> io::Result<()> {
        let mut writer = BufWriter::new(file);
        writeln!(
            writer,
            "instrument_id,order_id,side,price_ticks,remaining_quantity"
        )?;
        for (instrument, id, order) in &rows {
            let side = match order.side() {
                Side::Buy => "BUY",
                Side::Sell => "SELL",
            };
            writeln!(
                writer,
                "{instrument},{id},{side},{},{}",
                order.price().raw(),
                order.quantity().raw()
            )?;
        }
        writer.flush()?;
        writer.get_ref().sync_all()?;
        Ok(())
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(path);
        return Err(error.into());
    }
    println!("book export rows={} file={}", rows.len(), path.display());
    Ok(())
}

/// Consumes a UDP feed until a stop condition holds.
fn run_feed() -> ServerResult<()> {
    let (options, book_export, floor) = run_arguments(env::args().skip(2))?;
    let mut runtime = match floor {
        Some(mode) => options.bind_with_floor(&mode)?,
        None => options.bind()?,
    };

    runtime.stop_on(stop_flag()?);

    println!(
        "Maxwell server listening on {} for {} feed {}",
        runtime.local_addr()?,
        options.runtime.format.as_str(),
        runtime.server().upstream().feed(),
    );

    let stdout = io::stdout();
    let summary = runtime.run(&mut stdout.lock())?;
    let stats = summary.stats;

    println!("Stop reason: {}", summary.reason.as_str());
    println!("Elapsed: {} ms", summary.elapsed.as_millis());
    println!("Synchronized: {}", summary.synchronized);
    println!("Next upstream sequence: {}", summary.next_expected.raw());
    println!("Publication watermark: {}", summary.publication_watermark);
    println!("Datagrams received: {}", stats.datagrams);
    println!("Events consumed: {}", stats.events);
    println!("Duplicate events: {}", stats.duplicates);
    println!("Buffered events: {}", stats.buffered);
    println!("Heartbeats: {}", stats.heartbeats);
    println!("Rejected datagrams: {}", stats.rejected);
    println!("Foreign datagrams: {}", stats.foreign);
    println!("Blocked events: {}", stats.blocked);
    println!("Retransmission requests: {}", stats.retransmit_requests);
    println!("Resynchronizations: {}", stats.resynchronizations);

    // Totals over every reconstructed book. A venue that has
    // cancelled or filled every order leaves none resting.
    let books = runtime.server().pipeline().books();
    let resting: usize = books.iter().map(|book| book.order_count()).sum();
    let consistent = books.iter().all(|book| book.validate_consistency().is_ok());

    println!("Instruments: {}", books.instrument_count());
    println!("Resting orders: {resting}");
    println!("Books consistent: {consistent}");

    if let Some(path) = book_export {
        if !summary.synchronized || !consistent || stats.datagrams == 0 {
            return Err(ServerError::InvalidState(
                "book export requires an observed, synchronized, consistent feed",
            ));
        }
        export_book(runtime.server(), &path, resting)?;
    }

    Ok(())
}

// ============================================================
// Application entry point
// ============================================================

fn run() -> ServerResult<()> {
    match Command::parse()? {
        Command::Help => {
            print_help();

            Ok(())
        }

        Command::Version => {
            print_version();

            Ok(())
        }

        Command::CheckConfig => check_config(),

        Command::SelfCheck => self_check(),

        Command::Metrics => export_metrics(),

        Command::Run => run_feed(),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,

        Err(error) => {
            eprintln!("maxwell-server: {error}");

            ExitCode::FAILURE
        }
    }
}

#[test]
fn floor_arguments() {
    let parse = |extra: &[&str]| {
        run_arguments(
            ["--listen", "127.0.0.1:0"]
                .into_iter()
                .chain(extra.iter().copied())
                .map(str::to_owned),
        )
    };
    let new = "--create-planck-floor";
    let old = "--resume-planck-floor";
    for args in [
        &[new][..],
        &[old, ""],
        &[new, old],
        &[new, "x", old, "y"],
        &[old, "x", "--session-id", "2"],
    ] {
        assert!(parse(args).is_err());
    }
    assert!(parse(&[new, "x"]).unwrap().2.is_some());
    assert!(parse(&[]).unwrap().2.is_none());
}
