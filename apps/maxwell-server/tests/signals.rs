//! Signal handling tests for the server executable.
//!
//! The real executable is started, signalled, and its output
//! and exit status are checked. A stop signal must lead to an
//! ordered shutdown with the summary printed, not to the
//! process being cut off.

#![cfg(unix)]

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, ChildStdout, Command, Stdio};

/// Starts `maxwell-server run` and waits until it listens.
fn start(extra: &[&str]) -> (Child, BufReader<ChildStdout>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_maxwell-server"))
        .args(["run", "--listen", "127.0.0.1:0"])
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut banner = String::new();

    // The banner is printed once the socket is bound and the
    // signal handlers are installed.
    stdout.read_line(&mut banner).unwrap();

    assert!(banner.contains("listening on"), "unexpected: {banner}");

    (child, stdout)
}

fn signal(child: &Child, name: &str) {
    let status = Command::new("kill")
        .args([format!("-{name}"), child.id().to_string()])
        .status()
        .unwrap();

    assert!(status.success(), "kill -{name} failed");
}

/// Signals a running server and returns the rest of its output.
fn stop_with(name: &str, extra: &[&str]) -> String {
    let (mut child, mut stdout) = start(extra);

    signal(&child, name);

    let mut output = String::new();

    stdout.read_to_string(&mut output).unwrap();

    let status = child.wait().unwrap();

    assert!(status.success(), "exit status {status} after {name}");

    output
}

#[test]
fn sigterm_shuts_down_in_order() {
    let output = stop_with("TERM", &[]);

    assert!(output.contains("Stop reason: stop requested"), "{output}");
    assert!(output.contains("Synchronized: true"), "{output}");
    assert!(output.contains("Books consistent: true"), "{output}");
}

#[test]
fn sigint_shuts_down_in_order() {
    let output = stop_with("INT", &[]);

    assert!(output.contains("Stop reason: stop requested"), "{output}");
    assert!(output.contains("Books consistent: true"), "{output}");
}

#[test]
fn signal_stops_a_planck_feed_server() {
    let output = stop_with(
        "TERM",
        &[
            "--feed",
            "planck",
            "--retransmit",
            "127.0.0.1:30000",
            "--symbols",
            "2",
            "--band-ticks",
            "1024",
            "--idle-timeout-ms",
            "50",
        ],
    );

    // Nothing was received, so the idle timeout never applied
    // and only the signal could have stopped the server.
    assert!(output.contains("Stop reason: stop requested"), "{output}");
    assert!(output.contains("Datagrams received: 0"), "{output}");
    assert!(output.contains("Instruments: 2"), "{output}");
}
