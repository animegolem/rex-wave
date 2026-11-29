//! `rex-wave`: single binary housing the daemon composition root, loopback
//! HTTP/SSE server, 2-pane TUI, MCP server, and thin CLI verbs over
//! `rex_wave_api::Client`.

mod cli;

use clap::Parser;
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    cli::run_cli(cli::args::Cli::parse()).await
}
