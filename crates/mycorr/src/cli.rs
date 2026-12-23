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

/// Each command ends its help with an `Examples:` block, one example a line.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// List every command and its options, for scripts and agents.
    #[command(after_help = "Examples:\n  mycorr commands --json")]
    Commands,
    /// Print the version of this CLI.
    #[command(after_help = "Examples:\n  mycorr version\n  mycorr version --json")]
    Version,
}
