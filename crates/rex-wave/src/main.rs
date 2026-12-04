//! `rex-wave`: single binary housing the daemon composition root, loopback
//! HTTP/SSE server, 2-pane TUI, MCP server, and thin CLI verbs over
//! `rex_wave_api::Client`.

mod cli;

use clap::Parser;
use std::process::ExitCode;

fn main() -> ExitCode {
    let cli = cli::args::Cli::parse();
    if let cli::args::Cmd::Daemon(ref args) = cli.cmd
        && args.detached
        && let Err(e) = rex_wave_fs::detach_session()
    {
        eprintln!("error: detach daemon session: {e}");
        return ExitCode::from(1);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    rt.block_on(cli::run_cli(cli))
}
