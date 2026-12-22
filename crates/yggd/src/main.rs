//! The `yggd` binary.

use clap::Parser;

fn main() -> std::process::ExitCode {
    yggd::cli::run(yggd::cli::Cli::parse())
}
