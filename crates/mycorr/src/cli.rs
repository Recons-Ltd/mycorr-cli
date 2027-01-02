use std::path::PathBuf;

use clap::builder::NonEmptyStringValueParser;
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::Serialize;

const DEFAULT_HOST: &str = "https://space.mycorr.app";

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
    /// Work with a table.
    #[command(subcommand)]
    Table(Table),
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
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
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

#[derive(Debug, Subcommand)]
pub enum Table {
    /// Create a table without rows, from a schema, a template or both.
    ///
    /// The schema is JSON. A column has a `name` and may have a `data_type`,
    /// `categories`, a `description` and `nullable`. The table may have
    /// `unique_keys` and `checks`. With a template, the schema adds the table's
    /// own columns, and keys and checks come from the template alone.
    #[command(after_help = CREATE_EXAMPLES)]
    Create(Create),
    /// Save a table as a CSV or Parquet file.
    #[command(
        after_help = "Examples:\n  mycorr table export tab-0199... --output sales.csv\n  mycorr table export tab-0199... --output sales.parquet --at 2\n  mycorr table export tab-0199... --output sales.parquet --column-ids"
    )]
    Export(Export),
    /// Create a table in a model from a Parquet or Arrow file.
    #[command(
        after_help = "Examples:\n  mycorr table upload sales.parquet --model mod-0199...\n  mycorr table upload sales.parquet --model mod-0199... --name Sales --key region,id"
    )]
    Upload(Upload),
    /// Add the rows of a Parquet or Arrow file to a table.
    ///
    /// The file names its columns by column id, never by name. A Parquet file
    /// from `mycorr table export --column-ids` does. All rows are added in one
    /// save, or none. Running the same file again adds its rows again, unless
    /// the table has a unique key, which refuses them.
    #[command(
        after_help = "Examples:\n  mycorr table append tab-0199... sales.parquet --model mod-0199... --dry-run\n  mycorr table append tab-0199... sales.parquet --model mod-0199..."
    )]
    Append(Append),
    /// Update a table to the latest version of its template.
    ///
    /// An update can add, rename, retype and remove columns. It cannot be
    /// undone. One that would delete values stops and says which, unless
    /// `--allow-data-loss` is given. A table that is up to date stays as it is.
    #[command(
        after_help = "Examples:\n  mycorr table update-template tab-0199... --model mod-0199... --dry-run\n  mycorr table update-template tab-0199... --model mod-0199..."
    )]
    UpdateTemplate(UpdateTemplate),
    /// Move a table to the trash, where it can be restored for 30 days.
    #[command(after_help = "Examples:\n  mycorr table delete tab-0199... --model mod-0199...")]
    Delete(Delete),
}

const CREATE_EXAMPLES: &str = r#"Examples:
  mycorr table create Sites --model mod-0199... --schema sites.json
  mycorr table create Sites --model mod-0199... --template tmpl-0199...
  echo '{"columns": [{"name": "id", "data_type": "i64"}, {"name": "status", "data_type": "categorical", "categories": ["Open", "Closed"]}], "unique_keys": [{"columns": ["id"], "primary": true}]}' | mycorr table create Sites --model mod-0199... --schema -"#;

#[derive(Debug, Args)]
pub struct Create {
    /// The table's name.
    #[arg(value_parser = NonEmptyStringValueParser::new())]
    pub name: String,
    /// The id of the model to put the table in, which starts with `mod-`.
    #[arg(long)]
    pub model: String,
    /// A JSON file with the table's columns, keys and checks. `-` reads stdin.
    #[arg(long, value_name = "FILE", required_unless_present = "template")]
    pub schema: Option<PathBuf>,
    /// The id of a template to take columns, keys and checks from, which
    /// starts with `tmpl-`. The table follows its latest version.
    #[arg(long)]
    pub template: Option<String>,
    /// An org's id or exact name. The default org when left out.
    #[arg(long, env = "MYCORR_ORG")]
    pub org: Option<String>,
    /// The Mycorr server to use with `MYCORR_TOKEN`. A saved login has its own.
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
    pub host: String,
}

#[derive(Debug, Args)]
pub struct Export {
    /// The table's id, which starts with `tab-`.
    pub table: String,
    /// The file to write.
    #[arg(long, short)]
    pub output: PathBuf,
    /// The kind of file. Read from the file's name when left out.
    #[arg(long)]
    pub format: Option<ExportFormat>,
    /// A version number or a checkpoint's name.
    #[arg(long, default_value = "latest", value_parser = NonEmptyStringValueParser::new())]
    pub at: String,
    /// Name the columns by id, as `mycorr table append` takes them.
    #[arg(long)]
    pub column_ids: bool,
    /// Replace the file if it exists.
    #[arg(long)]
    pub force: bool,
    /// An org's id or exact name. The default org when left out.
    #[arg(long, env = "MYCORR_ORG")]
    pub org: Option<String>,
    /// The Mycorr server to use with `MYCORR_TOKEN`. A saved login has its own.
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
    pub host: String,
}

#[derive(Debug, Args)]
pub struct Upload {
    /// The file to read.
    pub file: PathBuf,
    /// The id of the model to put the table in, which starts with `mod-`.
    #[arg(long)]
    pub model: String,
    /// The table's name. The file's name when left out.
    #[arg(long, value_parser = NonEmptyStringValueParser::new())]
    pub name: Option<String>,
    /// The columns that together name a row, separated by commas.
    #[arg(long, value_delimiter = ',', value_parser = NonEmptyStringValueParser::new())]
    pub key: Vec<String>,
    /// An org's id or exact name. The default org when left out.
    #[arg(long, env = "MYCORR_ORG")]
    pub org: Option<String>,
    /// The Mycorr server to use with `MYCORR_TOKEN`. A saved login has its own.
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
    pub host: String,
}

#[derive(Debug, Args)]
pub struct Append {
    /// The table's id, which starts with `tab-`.
    pub table: String,
    /// The file to read. Its columns are named by column id.
    pub file: PathBuf,
    /// The id of the model the table is in, which starts with `mod-`.
    #[arg(long)]
    pub model: String,
    /// Check the columns, their types and the size, without adding any row.
    /// Keys, required cells and other values are checked only when adding.
    #[arg(long)]
    pub dry_run: bool,
    /// The id of a load to send again: `load-` and a UUID. Its rows are added
    /// once, however often the same file is sent with it within 24 hours.
    #[arg(long)]
    pub load_id: Option<String>,
    /// An org's id or exact name. The default org when left out.
    #[arg(long, env = "MYCORR_ORG")]
    pub org: Option<String>,
    /// The Mycorr server to use with `MYCORR_TOKEN`. A saved login has its own.
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
    pub host: String,
}

#[derive(Debug, Args)]
pub struct UpdateTemplate {
    /// The table's id, which starts with `tab-`.
    pub table: String,
    /// The id of the model the table is in, which starts with `mod-`.
    #[arg(long)]
    pub model: String,
    /// Show what the update changes, without changing anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Update even if that deletes a column with its values or empties cells.
    #[arg(long)]
    pub allow_data_loss: bool,
    /// An org's id or exact name. The default org when left out.
    #[arg(long, env = "MYCORR_ORG")]
    pub org: Option<String>,
    /// The Mycorr server to use with `MYCORR_TOKEN`. A saved login has its own.
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
    pub host: String,
}

#[derive(Debug, Args)]
pub struct Delete {
    /// The table's id, which starts with `tab-`.
    pub table: String,
    /// The id of the model the table is in, which starts with `mod-`.
    #[arg(long)]
    pub model: String,
    /// An org's id or exact name. The default org when left out.
    #[arg(long, env = "MYCORR_ORG")]
    pub org: Option<String>,
    /// The Mycorr server to use with `MYCORR_TOKEN`. A saved login has its own.
    #[arg(long, env = "MYCORR_HOST", default_value = DEFAULT_HOST)]
    pub host: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    Csv,
    Parquet,
}
