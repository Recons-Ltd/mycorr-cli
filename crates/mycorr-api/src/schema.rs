//! The columns and rules of a new table, as its author writes them in JSON.
//!
//! The field names are those of the `create_table` tool of Mycorr's MCP server.
//! The server drops a field it does not know, so one is refused here.

use std::collections::HashSet;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Number, Value, json};

use crate::error::{ApiError, ErrorClass};

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    #[serde(default)]
    columns: Vec<Column>,
    #[serde(default)]
    unique_keys: Vec<Key>,
    #[serde(default)]
    checks: Vec<Check>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    /// The server knows the types, so that a new one needs no new CLI.
    #[serde(rename(serialize = "type"), skip_serializing_if = "Option::is_none")]
    data_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    categories: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nullable: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Key {
    columns: Vec<String>,
    #[serde(default)]
    primary: bool,
    #[serde(default)]
    ignore_case: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Check {
    column: String,
    rule: Rule,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Rule {
    Range {
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<Bound>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<Bound>,
    },
    Length {
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<Bound>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<Bound>,
    },
    Text {
        op: String,
        value: String,
        #[serde(default)]
        ignore_case: bool,
    },
    MultipleOf {
        #[serde(deserialize_with = "number_text")]
        step: String,
    },
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Bound {
    #[serde(deserialize_with = "number_text")]
    value: String,
    #[serde(default = "yes")]
    inclusive: bool,
}

const fn yes() -> bool {
    true
}

/// The server takes a number as text. One written as text here stays exact,
/// where a JSON number with many decimals is rounded.
fn number_text<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged, expecting = "expected a number, or a number as text")]
    enum Written {
        Number(Number),
        Text(String),
    }
    Ok(match Written::deserialize(d)? {
        Written::Number(n) => n.to_string(),
        Written::Text(s) => s,
    })
}

impl Schema {
    /// # Errors
    /// When `json` is not a schema, or one that contradicts itself.
    pub fn parse(json: &[u8]) -> Result<Self, ApiError> {
        let schema: Self = serde_json::from_slice(json)
            .map_err(|e| invalid(format!("the schema could not be read: {e}")))?;
        let mut names = HashSet::new();
        for column in &schema.columns {
            if column.name.trim().is_empty() {
                return Err(invalid("a column has a blank name".into()));
            }
            if !names.insert(column.name.as_str()) {
                return Err(invalid(format!("two columns are called `{}`", column.name)));
            }
        }
        let in_keys = schema.unique_keys.iter().flat_map(|k| &k.columns);
        let in_checks = schema.checks.iter().map(|c| &c.column);
        for name in in_keys.chain(in_checks) {
            if !names.contains(name.as_str()) {
                return Err(invalid(format!(
                    "a key or check names `{name}`, which is not one of the columns"
                )));
            }
        }
        Ok(schema)
    }

    #[must_use]
    pub fn has_columns(&self) -> bool {
        !self.columns.is_empty()
    }

    /// Whether it has keys or checks, which a template does not let a table add.
    #[must_use]
    pub fn has_rules(&self) -> bool {
        !(self.unique_keys.is_empty() && self.checks.is_empty())
    }

    /// The columns' names, in order. The server answers for each as [`alias`].
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|c| c.name.as_str())
    }

    /// The write operations that make the table, columns first.
    pub(crate) fn operations(&self) -> Vec<Value> {
        let reference = |name: &String| {
            let index = self.names().position(|n| n == name);
            format!("${}", alias(index.expect("`parse` found every name")))
        };
        let mut operations: Vec<_> = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, column)| {
                let mut operation = json!(column);
                operation["op"] = "add_column".into();
                operation["ref"] = alias(i).into();
                operation
            })
            .collect();
        if !self.unique_keys.is_empty() {
            let mut keys = self.unique_keys.clone();
            for column in keys.iter_mut().flat_map(|k| &mut k.columns) {
                *column = reference(column);
            }
            operations.push(json!({ "op": "set_unique_keys", "keys": keys }));
        }
        if !self.checks.is_empty() {
            let mut checks = self.checks.clone();
            for check in &mut checks {
                check.column = reference(&check.column);
            }
            operations.push(json!({ "op": "set_checks", "checks": checks }));
        }
        operations
    }
}

/// What a request calls its column at `index`, which has no id yet.
pub(crate) fn alias(index: usize) -> String {
    format!("col{index}")
}

fn invalid(message: String) -> ApiError {
    ApiError {
        status: None,
        code: "invalid_schema".into(),
        message,
        hint: Some("see the example in `mycorr table create --help`".into()),
        class: ErrorClass::Usage,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_becomes_the_servers_operations() {
        let schema = Schema::parse(
            br#"{
                "columns": [
                    {"name": "id", "data_type": "i64", "nullable": false},
                    {"name": "cost", "data_type": "decimal(12, 2)", "description": "In euros"},
                    {"name": "status", "categories": ["Open", "Closed"]}
                ],
                "unique_keys": [{"columns": ["id", "status"], "primary": true}],
                "checks": [
                    {"column": "cost", "rule": {"range": {"min": {"value": 0.5}, "max": {"value": "9.10", "inclusive": false}}}},
                    {"column": "id", "rule": {"multiple_of": {"step": 5}}},
                    {"column": "status", "rule": {"text": {"op": "contains", "value": "e"}}}
                ]
            }"#,
        )
        .unwrap();
        assert_eq!(
            json!(schema.operations()),
            json!([
                {"op": "add_column", "ref": "col0", "name": "id", "type": "i64", "nullable": false},
                {"op": "add_column", "ref": "col1", "name": "cost", "type": "decimal(12, 2)", "description": "In euros"},
                {"op": "add_column", "ref": "col2", "name": "status", "categories": ["Open", "Closed"]},
                {"op": "set_unique_keys", "keys": [{"columns": ["$col0", "$col2"], "primary": true, "ignore_case": false}]},
                {"op": "set_checks", "checks": [
                    {"column": "$col1", "rule": {"range": {"min": {"value": "0.5", "inclusive": true}, "max": {"value": "9.10", "inclusive": false}}}},
                    {"column": "$col0", "rule": {"multiple_of": {"step": "5"}}},
                    {"column": "$col2", "rule": {"text": {"op": "contains", "value": "e", "ignore_case": false}}}
                ]}
            ])
        );
    }

    #[test]
    fn a_schema_that_would_not_be_what_was_meant_is_refused() {
        for (json, says) in [
            ("", "EOF"),
            (r#"[{"name": "a"}]"#, "invalid type"),
            (r#"{"column": []}"#, "unknown field `column`"),
            (
                r#"{"columns": [{"name": "a", "type": "i64"}]}"#,
                "unknown field `type`",
            ),
            (
                r#"{"columns": [{"data_type": "i64"}]}"#,
                "missing field `name`",
            ),
            (r#"{"columns": [{"name": " "}]}"#, "blank"),
            (
                r#"{"columns": [{"name": "a"}, {"name": "a"}]}"#,
                "two columns are called `a`",
            ),
            (
                r#"{"columns": [{"name": "a"}], "unique_keys": [{"columns": ["b"]}]}"#,
                "names `b`",
            ),
            (
                r#"{"columns": [{"name": "a"}], "checks": [{"column": "A", "rule": {"range": {}}}]}"#,
                "names `A`",
            ),
            (
                r#"{"columns": [{"name": "a"}], "checks": [{"column": "a", "rule": {"range": {"minimum": 1}}}]}"#,
                "unknown field `minimum`",
            ),
            (
                r#"{"columns": [{"name": "a"}], "checks": [{"column": "a", "rule": {"multiple_of": {"step": true}}}]}"#,
                "expected a number",
            ),
        ] {
            let e = Schema::parse(json.as_bytes()).unwrap_err();
            assert_eq!(
                (e.code.as_str(), e.class),
                ("invalid_schema", ErrorClass::Usage)
            );
            assert!(e.message.contains(says), "{json}: {}", e.message);
        }
    }
}
