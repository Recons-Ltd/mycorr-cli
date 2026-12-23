use clap::{Args, Parser, Subcommand};

/// Work with Mycorr from the command line.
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
    /// Log in, log out and see who you are.
    #[command(subcommand)]
    Auth(Auth),
    /// List every command and its options, for scripts and agents.
    #[command(after_help = "Examples:\n  mycorr commands --json")]
    Commands,
    /// Print the version of this CLI.
    #[command(after_help = "Examples:\n  mycorr version\n  mycorr version --json")]
    Version,
}

#[derive(Debug, Subcommand)]
pub enum Auth {
    /// Log in to an org through the browser.
    #[command(
        after_help = "Examples:\n  mycorr auth login\n  mycorr auth login --write\n  mycorr auth login --org org-0199... --no-browser"
    )]
    Login(Login),
    /// Show every login, or the one in `MYCORR_TOKEN`.
    #[command(after_help = "Examples:\n  mycorr auth status\n  mycorr auth status --json")]
    Status(HostArg),
    /// Choose the org that commands use by default.
    #[command(after_help = "Examples:\n  mycorr auth switch Acme")]
    Switch {
        /// An org's id or exact name.
        org: String,
    },
    /// End a login, here and on the server.
    #[command(after_help = "Examples:\n  mycorr auth logout\n  mycorr auth logout --org Acme")]
    Logout {
        /// An org's id or exact name. The default org when left out.
        #[arg(long, env = "MYCORR_ORG")]
        org: Option<String>,
    },
}

#[derive(Debug, Args)]
pub struct HostArg {
    /// The Mycorr server to use.
    #[arg(long, env = "MYCORR_HOST", default_value = "https://space.mycorr.app")]
    pub host: String,
}

#[derive(Debug, Args)]
pub struct Login {
    #[command(flatten)]
    pub host: HostArg,
    /// Ask for this org, by its id. Without it, the browser asks.
    #[arg(long)]
    pub org: Option<String>,
    /// Ask to change data too, not only read it.
    #[arg(long)]
    pub write: bool,
    /// Print the address instead of opening a browser.
    #[arg(long)]
    pub no_browser: bool,
    /// Seconds to wait for the browser.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=300))]
    pub timeout: u64,
}
