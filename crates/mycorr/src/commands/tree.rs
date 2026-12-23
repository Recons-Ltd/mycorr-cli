use std::process::ExitCode;

use clap::CommandFactory;
use serde::Serialize;

use crate::cli::Cli;
use crate::output::{self, CLI_VERSION};

/// Raised when a field is removed or changes meaning. New fields do not raise it.
const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Serialize)]
struct CommandList {
    schema_version: u32,
    cli_version: &'static str,
    command: CommandNode,
}

#[derive(Debug, Serialize)]
pub struct CommandNode {
    name: String,
    about: String,
    examples: Vec<String>,
    args: Vec<ArgNode>,
    subcommands: Vec<CommandNode>,
}

#[derive(Debug, Serialize)]
struct ArgNode {
    name: String,
    long: Option<String>,
    short: Option<char>,
    help: String,
    required: bool,
    takes_value: bool,
    values: Vec<String>,
    env: Option<String>,
}

fn list() -> CommandList {
    let mut root = Cli::command();
    // Hands the global options down to each subcommand.
    root.build();
    CommandList {
        schema_version: SCHEMA_VERSION,
        cli_version: CLI_VERSION,
        command: tree(&root),
    }
}

pub fn run(json: bool) -> ExitCode {
    output::emit(json, &list(), |l| {
        let mut lines = Vec::new();
        push_lines(&l.command, "", &mut lines);
        lines.join("\n")
    })
}

fn push_lines(node: &CommandNode, parent: &str, lines: &mut Vec<String>) {
    let path = format!("{parent}{}", node.name);
    if node.subcommands.is_empty() {
        lines.push(format!("{path:<24}  {}", node.about));
    }
    for sub in &node.subcommands {
        push_lines(sub, &format!("{path} "), lines);
    }
}

pub fn tree(cmd: &clap::Command) -> CommandNode {
    CommandNode {
        name: cmd.get_name().to_owned(),
        about: text(cmd.get_about()),
        examples: text(cmd.get_after_help())
            .lines()
            .skip_while(|l| *l != "Examples:")
            .skip(1)
            .map(|l| l.trim().to_owned())
            .collect(),
        args: cmd
            .get_arguments()
            .filter(|a| !a.is_hide_set() && !matches!(a.get_id().as_str(), "help" | "version"))
            .map(arg)
            .collect(),
        subcommands: cmd
            .get_subcommands()
            .filter(|c| !c.is_hide_set() && c.get_name() != "help")
            .map(tree)
            .collect(),
    }
}

fn arg(a: &clap::Arg) -> ArgNode {
    let takes_value = a.get_action().takes_values();
    ArgNode {
        name: a.get_id().to_string(),
        long: a.get_long().map(str::to_owned),
        short: a.get_short(),
        help: text(a.get_help()),
        required: a.is_required_set(),
        takes_value,
        // A flag reports `true` and `false` here, which nobody can type.
        values: if takes_value {
            a.get_possible_values()
                .iter()
                .map(|v| v.get_name().to_owned())
                .collect()
        } else {
            Vec::new()
        },
        env: a.get_env().map(|e| e.to_string_lossy().into_owned()),
    }
}

fn text(s: Option<&clap::builder::StyledStr>) -> String {
    s.map(ToString::to_string).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{Arg, ArgAction, Command};

    fn assert_complete(node: &CommandNode, path: &str) {
        let path = format!("{path} {}", node.name);
        assert!(!node.about.is_empty(), "{path} has no help");
        for a in &node.args {
            assert!(!a.help.is_empty(), "{path} {} has no help", a.name);
        }
        if node.subcommands.is_empty() {
            assert!(!node.examples.is_empty(), "{path} has no example");
        }
        for sub in &node.subcommands {
            assert_complete(sub, &path);
        }
    }

    #[test]
    fn every_command_has_help_and_an_example() {
        assert_complete(&list().command, "");
    }

    #[test]
    fn a_node_describes_its_command_options_and_subcommands() {
        let cmd = Command::new("root").subcommand(
            Command::new("copy")
                .about("Copy a thing")
                .after_help("Examples:\n  root copy a\n  root copy b --mode fast")
                .arg(Arg::new("source").help("What to copy").required(true))
                .arg(
                    Arg::new("mode")
                        .long("mode")
                        .short('m')
                        .help("How to copy")
                        .env("COPY_MODE")
                        .value_parser(["fast", "safe"]),
                )
                .arg(
                    Arg::new("force")
                        .long("force")
                        .help("Overwrite")
                        .action(ArgAction::SetTrue),
                ),
        );

        assert_eq!(
            serde_json::to_value(tree(&cmd)).unwrap()["subcommands"],
            serde_json::json!([{
                "name": "copy",
                "about": "Copy a thing",
                "examples": ["root copy a", "root copy b --mode fast"],
                "args": [
                    {"name": "source", "long": null, "short": null, "help": "What to copy",
                     "required": true, "takes_value": true, "values": [], "env": null},
                    {"name": "mode", "long": "mode", "short": "m", "help": "How to copy",
                     "required": false, "takes_value": true, "values": ["fast", "safe"], "env": "COPY_MODE"},
                    {"name": "force", "long": "force", "short": null, "help": "Overwrite",
                     "required": false, "takes_value": false, "values": [], "env": null},
                ],
                "subcommands": [],
            }])
        );
    }
}
