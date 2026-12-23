use clap::{Parser, Subcommand};

/// Work with MyCorr from the command line.
#[derive(Debug, Parser)]
#[command(name = "mycorr", version)]
pub struct Cli {
    /// Print results and errors as JSON.
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Print the version of this CLI.
    Version,
}
