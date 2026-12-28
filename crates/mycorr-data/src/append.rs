//! Turns a table file into rows for a table that already exists.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fs::File;
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType,
    TimestampNanosecondType, TimestampSecondType, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, RecordBatchReader as _};
use arrow_buffer::NullBuffer;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::parse::Parser;
use arrow_schema::{DataType, TimeUnit};
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table::{Column, TableInfo, UniqueKey};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::import::{open, refused, unreadable, unwritten};

/// What the rows of one save come to. The server takes 2 MiB, but the same
/// rows are longer inside it: 1.7 MiB sent has been refused there, after 1.6
/// was fine.
const SAVE_BYTES: usize = 1536 * 1024;
/// How much longer a row can be in the server's check of the key, for each of
/// the key's columns.
const KEY_BYTES: usize = 40;

/// The longest text the server takes in one cell.
const CELL_BYTES: usize = 1024 * 1024;

/// A private snapshot of a file to append.
pub struct Append {
    /// A copy of our own, so that what was checked is what is sent.
    file: File,
    path: PathBuf,
    schema: arrow_schema::SchemaRef,
}

/// A column of the table that the file fills.
struct Target {
    id: String,
    name: String,
    column: Column,
    needs_value: bool,
}

impl Append {
    /// Open a Parquet or Arrow file before requesting the table schema.
    ///
    /// # Errors
    /// When the file or its schema cannot be read.
    pub fn open(path: &Path) -> Result<Self, ApiError> {
        let mut file = tempfile::tempfile().map_err(unwritten)?;
        let mut original = File::open(path).map_err(unreadable)?;
        io::copy(&mut original, &mut file).map_err(|e| match e.kind() {
            io::ErrorKind::StorageFull => unwritten(e),
            _ => unreadable(e),
        })?;
        let schema = open(file.try_clone().map_err(unreadable)?, path)?.schema();

        let mut names = HashSet::new();
        for field in schema.fields() {
            let name = field.name();
            if !names.insert(name) {
                return Err(ambiguous_column(name));
            }
        }
        Ok(Self {
            file,
            path: path.to_owned(),
            schema,
        })
    }

    /// Check all rows and plan saves against original file positions for --skip.
    ///
    /// # Errors
    /// When the file does not match the table or a cell or key breaks a rule.
    pub fn prepare(&self, info: &TableInfo, skip: u64) -> Result<Prepared<'_>, ApiError> {
        let schema = &self.schema;
        // A key with a soft-deleted column is paused on the server.
        let live = info.unique_keys.iter().filter(|key| {
            !key.columns.is_empty() && key.columns.iter().all(|id| info.columns.contains_key(id))
        });
        let primary = live.clone().find(|key| key.primary);
        let needs_value = |id: &String, column: &Column| {
            column.is_nullable == Some(false) || primary.is_some_and(|key| key.columns.contains(id))
        };
        let mut columns: Vec<Target> = Vec::new();
        let mut unknown = Vec::new();
        for field in schema.fields() {
            let name = field.name();
            let mut named = info
                .columns
                .iter()
                .filter(|(_, c)| c.name.as_ref() == Some(name));
            match (named.next(), named.next()) {
                (None, _) => unknown.push(format!("`{name}`")),
                (Some((id, column)), None) => {
                    columns.push(Target {
                        id: id.clone(),
                        name: name.clone(),
                        column: column.clone(),
                        needs_value: needs_value(id, column),
                    });
                }
                _ => return Err(ambiguous_column(name)),
            }
        }
        if !unknown.is_empty() {
            return Err(refused(
                "unknown_column",
                format!("the table has no column {}", unknown.join(", ")),
                Some("column names are case-sensitive"),
                ErrorClass::Usage,
            ));
        }
        let is_covered =
            |key: &&UniqueKey| (key.columns.iter()).all(|id| columns.iter().any(|c| c.id == *id));
        let keys: Vec<_> = live.filter(is_covered).collect();
        if keys.is_empty() {
            return Err(match info.unique_keys.is_empty() {
                true => refused(
                    "no_unique_key",
                    format!(
                        "`{}` has no unique key, so rows sent twice would be added twice",
                        info.name
                    ),
                    Some("set a unique key on the table in Mycorr first"),
                    ErrorClass::Conflict,
                ),
                false => refused(
                    "key_not_in_file",
                    format!("the file does not have the unique key of `{}`", info.name),
                    Some("add the key's columns to the file"),
                    ErrorClass::Usage,
                ),
            });
        }
        let mut not_in_file = Vec::new();
        for (id, column) in &info.columns {
            if columns.iter().any(|c| c.id == *id) {
                continue;
            }
            let name = column.name.as_ref().unwrap_or(id);
            // A category may have a default, which only the server knows.
            if needs_value(id, column) && column.data_type != "Categorical" {
                return Err(refused(
                    "missing_value",
                    format!("the table's column `{name}` cannot be empty, and the file lacks it"),
                    None,
                    ErrorClass::Conflict,
                ));
            }
            not_in_file.push(name.clone());
        }
        not_in_file.sort_unstable();

        let mut check = KeyCheck::new(&keys, &columns);
        let key_columns: usize = keys.iter().map(|k| k.columns.len()).sum();
        let mut seen = HashSet::new();
        let mut plan = Vec::new();
        let (mut bytes, mut last, mut saves, mut duplicates) = (0, 0, 0, 0);
        self.visit(&columns, None, |at, row| {
            let number = at as u64 + 1;
            let encoded = row.to_string();
            // Only identical wire rows may be discarded. A shared key alone is a conflict.
            if !seen.insert(Sha256::digest(encoded.as_bytes())) {
                duplicates += u64::from(number > skip);
                plan.push(Action::Skip);
                return Ok(());
            }
            check.add(&row["cells"], number)?;
            if number <= skip {
                plan.push(Action::Skip);
                return Ok(());
            }
            let size = encoded.len() + 1 + KEY_BYTES * key_columns;
            if size > SAVE_BYTES {
                return Err(refused(
                    "row_too_large",
                    format!("row {number} is larger than the 1.5 MB a row may take"),
                    None,
                    ErrorClass::Limit,
                ));
            }
            if bytes + size > SAVE_BYTES {
                plan[last] = Action::Save;
                saves += 1;
                bytes = 0;
            }
            bytes += size;
            last = at;
            plan.push(Action::Keep);
            Ok(())
        })?;
        drop(seen);
        check.finish()?;
        if bytes > 0 {
            plan[last] = Action::Save;
            saves += 1;
        }
        Ok(Prepared {
            file: self,
            columns,
            not_in_file,
            total: plan.len() as u64,
            plan,
            saves,
            duplicates,
        })
    }

    fn visit(
        &self,
        columns: &[Target],
        plan: Option<&[Action]>,
        mut visit: impl FnMut(usize, Value) -> Result<(), ApiError>,
    ) -> Result<(), ApiError> {
        let mut rows = 0;
        for batch in open(self.file.try_clone().map_err(unreadable)?, &self.path)? {
            let batch = batch.map_err(unreadable)?;
            let arrays = columns.iter().zip(batch.columns());
            let arrays = arrays
                .map(|(target, array)| as_stored(array, &target.column))
                .collect::<Result<Vec<_>, _>>()?;
            let cells = columns.iter().zip(&arrays);
            let cells = cells
                .map(|(target, array)| Ok((target, Cells::new(array, &target.column)?)))
                .collect::<Result<Vec<_>, ApiError>>()?;
            for at in 0..batch.num_rows() {
                rows += 1;
                if plan.is_some_and(|p| matches!(p[rows - 1], Action::Skip)) {
                    continue;
                }
                let mut row = Map::new();
                for (target, cells) in &cells {
                    let value = cells.get(at)?;
                    if plan.is_none() {
                        target.check(&value, rows as u64)?;
                    }
                    // The server gives a category that is left out its default.
                    if !value.is_null() || target.column.data_type == "Categorical" {
                        row.insert(target.id.clone(), value);
                    }
                }
                visit(rows - 1, json!({ "cells": row }))?;
            }
        }
        Ok(())
    }
}

fn ambiguous_column(name: &str) -> ApiError {
    refused(
        "ambiguous_column",
        format!("more than one column is called `{name}`"),
        Some("give each column its own name, in the file and in the table"),
        ErrorClass::Usage,
    )
}

enum Action {
    Skip,
    Keep,
    Save,
}

/// One decision per input row, with the duplicate and key indexes released before upload.
pub struct Prepared<'a> {
    file: &'a Append,
    plan: Vec<Action>,
    columns: Vec<Target>,
    pub not_in_file: Vec<String>,
    pub total: u64,
    pub saves: u64,
    pub duplicates: u64,
}

impl Prepared<'_> {
    /// Pass each batch and its last source row to the caller.
    ///
    /// # Errors
    /// Stops at the first read or save error.
    pub fn send(
        &self,
        mut save: impl FnMut(&[Value], u64) -> Result<(), ApiError>,
    ) -> Result<(), ApiError> {
        if self.saves == 0 {
            return Ok(());
        }
        let mut waiting = Vec::new();
        self.file.visit(&self.columns, Some(&self.plan), |at, row| {
            waiting.push(row);
            if matches!(self.plan[at], Action::Save) {
                save(&waiting, at as u64 + 1)?;
                waiting.clear();
            }
            Ok(())
        })
    }
}

impl Target {
    /// Check the cell against the public schema before starting any saves.
    fn check(&self, value: &Value, row: u64) -> Result<(), ApiError> {
        let name = &self.name;
        let broken = |code, message, class| Err(refused(code, message, None, class));
        if value.is_null() && self.needs_value {
            let message = format!("row {row} has no `{name}`, and that column cannot be empty");
            return broken("missing_value", message, ErrorClass::Conflict);
        }
        if value.is_null() {
            return Ok(());
        }
        let kind = self.column.data_type.as_str();
        if matches!(kind, "Attachment" | "Citation") {
            return broken(
                "unsupported_type",
                format!("row {row} cannot write a {kind} cell in `{name}` through table append"),
                ErrorClass::Usage,
            );
        }
        let texts = value.as_array().map_or(std::slice::from_ref(value), |v| v);
        if texts.iter().any(Value::is_null) {
            let message = format!("row {row} has a null item in `{name}`");
            let code = if kind == "Categorical" {
                "unknown_category"
            } else {
                "invalid_value"
            };
            return broken(code, message, ErrorClass::Conflict);
        }
        let texts = texts.iter().filter_map(Value::as_str);
        if texts.clone().map(str::len).sum::<usize>() > CELL_BYTES {
            let message = format!("row {row} has more than the 1 MB a cell may hold in `{name}`");
            return broken("cell_too_large", message, ErrorClass::Limit);
        }
        if let Some(text) = value.as_str() {
            if parsed(kind, text, false).is_none() {
                return broken(
                    "invalid_value",
                    format!("row {row} has a value in `{name}` that does not fit {kind}"),
                    ErrorClass::Conflict,
                );
            }
            if kind == "List<String>" {
                let list = serde_json::from_str::<Value>(text).ok();
                if matches!(&list, Some(Value::Null))
                    || matches!(&list, Some(Value::Array(v)) if v.iter().any(Value::is_null))
                {
                    return broken(
                        "invalid_value",
                        format!("row {row} has a null list item in `{name}`"),
                        ErrorClass::Conflict,
                    );
                }
                if self.needs_value
                    && (text.trim().is_empty()
                        || matches!(list, Some(Value::Array(v)) if v.is_empty()))
                {
                    return broken(
                        "missing_value",
                        format!("row {row} has an empty list in required column `{name}`"),
                        ErrorClass::Conflict,
                    );
                }
            }
        }
        if let Some(labels) = &self.column.categories {
            for text in texts {
                if labels.values().all(|label| label != text.trim()) {
                    let shown: String = text.chars().take(100).collect();
                    let message =
                        format!("row {row} has `{shown}`, which `{name}` has no option for");
                    return broken("unknown_category", message, ErrorClass::Conflict);
                }
            }
        }
        Ok(())
    }
}

/// Finds rows of the file that share a key. A row with an empty cell in a key
/// is not held to it.
struct KeyCheck<'a> {
    keys: Vec<Key<'a>>,
    /// Two, for 128 random-seeded bits a row: no two keys share them by chance.
    hashers: [RandomState; 2],
}

struct Key<'a> {
    columns: Vec<&'a Target>,
    ignore_case: bool,
    // ponytail: 16 bytes of memory a row and key.
    prints: Vec<[u64; 2]>,
}

impl<'a> KeyCheck<'a> {
    fn new(keys: &[&UniqueKey], columns: &'a [Target]) -> Self {
        let keys = keys.iter().map(|key| Key {
            columns: (key.columns.iter())
                .filter_map(|id| columns.iter().find(|c| c.id == *id))
                .collect(),
            ignore_case: key.ignore_case,
            prints: Vec::new(),
        });
        Self {
            keys: keys.collect(),
            hashers: Default::default(),
        }
    }

    fn add(&mut self, row: &Value, number: u64) -> Result<(), ApiError> {
        let mut covered = false;
        for key in &mut self.keys {
            let values: Option<Vec<_>> = key
                .columns
                .iter()
                .map(|target| {
                    let text = row.get(&target.id)?.as_str()?;
                    parsed(&target.column.data_type, text, key.ignore_case)
                })
                .collect();
            if let Some(values) = values {
                covered = true;
                let print = self.hashers.each_ref().map(|h| h.hash_one(&values));
                key.prints.push(print);
            }
        }
        if !covered {
            return Err(refused(
                "key_has_blanks",
                format!("row {number} has no complete unique key"),
                None,
                ErrorClass::Conflict,
            ));
        }
        Ok(())
    }

    fn finish(self) -> Result<(), ApiError> {
        for mut key in self.keys {
            let all = key.prints.len();
            key.prints.sort_unstable();
            key.prints.dedup();
            let repeats = all - key.prints.len();
            if repeats > 0 {
                let names: Vec<_> = key.columns.iter().map(|c| c.name.as_str()).collect();
                return Err(refused(
                    "key_not_unique",
                    format!(
                        "the key ({}) is not unique: {repeats} of {all} distinct rows share a key with an earlier row",
                        names.join(", ")
                    ),
                    Some("resolve the conflicting values in the file before appending"),
                    ErrorClass::Conflict,
                ));
            }
        }
        Ok(())
    }
}

/// Match the server's parsed value for comparisons while sending the original text.
fn parsed<'a>(kind: &str, text: &'a str, ignore_case: bool) -> Option<Cow<'a, str>> {
    let parsed = match kind {
        "String" if ignore_case => Some(text.to_lowercase()),
        "UUID" => uuid::Uuid::try_parse(text).ok().map(|id| id.to_string()),
        "Int32" => Int32Type::parse(text).map(|v| v.to_string()),
        "Int64" => Int64Type::parse(text).map(|v| v.to_string()),
        "UInt32" => UInt32Type::parse(text).map(|v| v.to_string()),
        "UInt64" => UInt64Type::parse(text).map(|v| v.to_string()),
        "Date" => Date32Type::parse(text)
            .or_else(|| Int32Type::parse(text))
            .map(|v| v.to_string()),
        "Timestamp [s]" => TimestampSecondType::parse(text)
            .or_else(|| Int64Type::parse(text))
            .map(|v| v.to_string()),
        "Timestamp [µs]" => TimestampMicrosecondType::parse(text)
            .or_else(|| Int64Type::parse(text))
            .map(|v| v.to_string()),
        "Timestamp [ns]" => TimestampNanosecondType::parse(text)
            .or_else(|| Int64Type::parse(text))
            .map(|v| v.to_string()),
        "Decimal" => decimal_key(text.trim()),
        "Float32" => {
            let value = Float32Type::parse(text)?;
            return (value.is_finite()
                && value.to_string().parse::<f64>().ok() == Float64Type::parse(text))
            .then_some(Cow::Borrowed(text));
        }
        "Float64" => {
            return Float64Type::parse(text)?
                .is_finite()
                .then_some(Cow::Borrowed(text));
        }
        "Boolean" => {
            return matches!(
                text.trim().to_ascii_lowercase().as_str(),
                "true" | "1" | "correct" | "false" | "0" | "wrong"
            )
            .then_some(Cow::Borrowed(text));
        }
        "JSON" => {
            return serde_json::from_str::<serde::de::IgnoredAny>(text)
                .is_ok()
                .then_some(Cow::Borrowed(text));
        }
        "Duration" => return valid_duration(text.trim()).then_some(Cow::Borrowed(text)),
        _ => return Some(Cow::Borrowed(text)),
    };
    parsed.map(Cow::Owned)
}

// Bare integers are microseconds. Units descend, with an optional final number as in 1h30.
fn valid_duration(text: &str) -> bool {
    if text.parse::<i64>().is_ok() {
        return true;
    }
    let mut rest = text.strip_prefix(['+', '-']).unwrap_or(text).trim_start();
    let mut previous = None;
    let mut total = 0.0;
    const MICROS: [f64; 7] = [
        31_557_600_000_000.,
        86_400_000_000.,
        3_600_000_000.,
        60_000_000.,
        1_000_000.,
        1_000.,
        1.,
    ];
    while !rest.is_empty() {
        let after_number = rest.trim_start_matches(|c: char| c.is_ascii_digit() || c == '.');
        let Ok(n) = rest[..rest.len() - after_number.len()].parse::<f64>() else {
            return false;
        };
        let unit = after_number.trim_start();
        rest = unit.trim_start_matches(char::is_alphabetic);
        let index = match unit[..unit.len() - rest.len()].to_lowercase().as_str() {
            "y" | "yr" | "yrs" | "year" | "years" => 0,
            "d" | "day" | "days" => 1,
            "h" | "hr" | "hrs" | "hour" | "hours" => 2,
            "m" | "min" | "mins" | "minute" | "minutes" => 3,
            "s" | "sec" | "secs" | "second" | "seconds" => 4,
            "ms" | "millisecond" | "milliseconds" => 5,
            "µs" | "us" | "microsecond" | "microseconds" => 6,
            "" if rest.is_empty() => match previous {
                Some(i) if i < 6 => i + 1,
                _ => return false,
            },
            _ => return false,
        };
        if previous.is_some_and(|i| i >= index) {
            return false;
        }
        total += n * MICROS[index];
        previous = Some(index);
        rest = rest.trim_start();
    }
    previous.is_some() && total.round() <= i64::MAX as f64
}

// The table API omits decimal scale, so compare exact values before server rounding.
fn decimal_key(text: &str) -> Option<String> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let negative = mantissa.starts_with('-');
    let unsigned = mantissa.strip_prefix(['+', '-']).unwrap_or(mantissa);
    let fraction = unsigned.split_once('.').map_or(0, |(_, f)| f.len());
    let digits = unsigned.replacen('.', "", 1);
    if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let power = exponent.checked_sub(fraction as i64)?;
    let digits = digits.trim_start_matches('0');
    if power < -38 || (!digits.is_empty() && digits.len() as i64 > 38 - power.max(0)) {
        return None;
    }
    if digits.is_empty() {
        return Some("0".into());
    }
    let significant = digits.trim_end_matches('0');
    let power = power + (digits.len() - significant.len()) as i64;
    let sign = if negative { "-" } else { "" };
    Some(format!("{sign}{significant}e{power}"))
}

/// The values as the column keeps them. A time that would lose a part there is
/// refused: the server drops the part and says nothing.
fn as_stored(array: &ArrayRef, column: &Column) -> Result<ArrayRef, ApiError> {
    use DataType::{Date32, Date64, Duration, Timestamp};
    let name = column.name.as_deref().unwrap_or_default();
    let cast = |array: &ArrayRef, to: &DataType| arrow_cast::cast(array, to).map_err(unreadable);
    let unsupported = || {
        refused(
            "unsupported_type",
            format!(
                "the column `{name}` is {} in the file, which cannot be put in a column of type {}",
                array.data_type(),
                column.data_type
            ),
            None,
            ErrorClass::Usage,
        )
    };
    let (array, kept) = match (array.data_type(), column.data_type.as_str()) {
        (_, "") => {
            return Err(refused(
                "untyped_column",
                format!("the table's column `{name}` has no type yet"),
                Some("set its type in Mycorr first"),
                ErrorClass::Conflict,
            ));
        }
        (Timestamp(unit, _), to) => {
            // Without its zone, a time is written as UTC, which the server reads.
            let array = cast(array, &Timestamp(*unit, None))?;
            let kept = match to {
                "Date" => Date32,
                "Timestamp [s]" => Timestamp(TimeUnit::Second, None),
                "Timestamp [µs]" => Timestamp(TimeUnit::Microsecond, None),
                _ => return Ok(array),
            };
            (array, kept)
        }
        (Date64, "Date") => (Arc::clone(array), Date32),
        (Duration(_), "Duration") => (Arc::clone(array), Duration(TimeUnit::Microsecond)),
        (DataType::List(item) | DataType::LargeList(item), "Categorical" | "List<String>")
            if item.data_type().is_string() =>
        {
            return cast(array, &DataType::new_list(DataType::Utf8, true));
        }
        (DataType::Dictionary(_, values), _) if values.is_string() => {
            return Ok(Arc::clone(array));
        }
        (from, _)
            if from.is_numeric()
                || from.is_string()
                || matches!(from, DataType::Null | DataType::Boolean | Date32 | Date64) =>
        {
            return Ok(Arc::clone(array));
        }
        _ => return Err(unsupported()),
    };
    let stored = cast(&array, &kept)?;
    if cast(&stored, array.data_type())? != array {
        return Err(refused(
            "value_would_change",
            format!(
                "the column `{name}` has times in the file that a column of type {} cannot keep whole",
                column.data_type
            ),
            Some("round them in the file, or change the column's type in Mycorr"),
            ErrorClass::Conflict,
        ));
    }
    match kept {
        // The server reads a whole number of microseconds.
        Duration(_) => cast(&stored, &DataType::Int64),
        _ => Ok(stored),
    }
}

/// One column's values as the server takes them: text, whatever the type, so
/// that no digit is lost to a JSON number.
struct Cells<'a> {
    array: &'a ArrayRef,
    nulls: Option<NullBuffer>,
    text: ArrayFormatter<'a>,
    /// Floats for a column of whole numbers, which does not read `7.0`.
    is_whole: bool,
}

impl<'a> Cells<'a> {
    fn new(array: &'a ArrayRef, column: &Column) -> Result<Self, ApiError> {
        const FORMAT: FormatOptions<'_> = FormatOptions::new().with_display_error(false);
        let is_whole = column.data_type.starts_with("Int") || column.data_type.starts_with("UInt");
        Ok(Self {
            array,
            nulls: array.logical_nulls(),
            text: ArrayFormatter::try_new(array, &FORMAT).map_err(unreadable)?,
            is_whole: is_whole && array.data_type().is_floating(),
        })
    }

    fn get(&self, row: usize) -> Result<Value, ApiError> {
        if self.nulls.as_ref().is_some_and(|n| n.is_null(row)) {
            return Ok(Value::Null);
        }
        if let Some(lists) = self.array.as_list_opt::<i32>() {
            let items = lists.value(row);
            // The server keeps no empty list.
            return Ok(match items.is_empty() {
                true => Value::Null,
                false => items.as_string::<i32>().iter().collect(),
            });
        }
        let text = self.text.value(row).try_to_string().map_err(unreadable)?;
        Ok(match text.strip_suffix(".0") {
            Some(whole) if self.is_whole => whole.into(),
            _ => text.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
        DurationMillisecondArray, Float32Array, Float64Array, Int64Array, StringArray,
        TimestampMillisecondArray, TimestampNanosecondArray,
    };
    use arrow_ipc::writer::StreamWriter;

    use super::*;

    fn sent(array: ArrayRef, data_type: &str) -> Result<Vec<Value>, ApiError> {
        let column = Column {
            name: Some("C".into()),
            data_type: data_type.into(),
            categories: None,
            is_nullable: None,
        };
        let array = as_stored(&array, &column)?;
        let cells = Cells::new(&array, &column)?;
        (0..array.len()).map(|row| cells.get(row)).collect()
    }

    #[test]
    fn a_file_replaced_after_the_check_is_not_what_is_sent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rows.arrow");
        let write = |ids: Vec<i64>| {
            let ids: ArrayRef = Arc::new(Int64Array::from(ids));
            let batch = arrow_array::RecordBatch::try_from_iter([("id", ids)]).unwrap();
            let file = File::create(&path).unwrap();
            let mut writer = StreamWriter::try_new(file, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        };
        let info = json!({
            "name": "T", "active_rows": 0,
            "columns": { "col-1": { "name": "id", "data_type": "Int64" } },
            "unique_keys": [{ "columns": ["col-1"] }],
        });
        let info: TableInfo = serde_json::from_value(info).unwrap();
        write(vec![1, 2, 3]);
        let rows = Append::open(&path).unwrap();
        let prepared = rows.prepare(&info, 0).unwrap();
        assert_eq!(prepared.total, 3);
        write(vec![9]);
        let mut sent = 0;
        let total = prepared.send(|rows, _| {
            sent += rows.len();
            Ok(())
        });
        assert_eq!((total, sent), (Ok(()), 3));
    }

    /// The server reads each of these texts back as the value it came from.
    #[test]
    fn a_value_is_sent_as_text_the_server_reads_back() {
        let day = 86_400_000;
        let cases: Vec<(ArrayRef, &str, Value)> = vec![
            (
                Arc::new(Int64Array::from(vec![i64::MAX])),
                "Int64",
                json!("9223372036854775807"),
            ),
            (
                Arc::new(Float64Array::from(vec![0.1])),
                "Decimal",
                json!("0.1"),
            ),
            (
                Arc::new(Float32Array::from(vec![0.1])),
                "Float32",
                json!("0.1"),
            ),
            // Tools that have no empty whole number store the column as floats.
            (Arc::new(Float64Array::from(vec![7.0])), "Int32", json!("7")),
            (
                Arc::new(
                    Decimal128Array::from(vec![123_456_789_012_345_678_901])
                        .with_precision_and_scale(38, 2)
                        .unwrap(),
                ),
                "Decimal",
                json!("1234567890123456789.01"),
            ),
            (
                Arc::new(BooleanArray::from(vec![true])),
                "Boolean",
                json!("true"),
            ),
            (
                Arc::new(StringArray::from(vec!["007 \"é\"\n"])),
                "String",
                json!("007 \"é\"\n"),
            ),
            (
                Arc::new(Date32Array::from(vec![1])),
                "Date",
                json!("1970-01-02"),
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![day])),
                "Date",
                json!("1970-01-02"),
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![1_000])),
                "Timestamp [s]",
                json!("1970-01-01T00:00:01"),
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![1_500]).with_timezone("Asia/Tokyo")),
                "Timestamp [µs]",
                json!("1970-01-01T00:00:01.500"),
            ),
            (
                Arc::new(DurationMillisecondArray::from(vec![1_500])),
                "Duration",
                json!("1500000"),
            ),
            (
                Arc::new(DictionaryArray::<Int32Type>::from_iter([Some("Spain")])),
                "Categorical",
                json!("Spain"),
            ),
        ];
        for (array, data_type, text) in cases {
            let from = array.data_type().clone();
            assert_eq!(sent(array, data_type), Ok(vec![text]), "{from} {data_type}");
        }
    }

    #[test]
    fn an_empty_cell_is_null_in_every_kind_of_column() {
        let arrays: [ArrayRef; 3] = [
            Arc::new(Int64Array::from(vec![None])),
            Arc::new(TimestampMillisecondArray::from(vec![None])),
            Arc::new(DictionaryArray::<Int32Type>::from_iter([None::<&str>])),
        ];
        for array in arrays {
            assert_eq!(sent(array, "Timestamp [s]"), Ok(vec![Value::Null]));
        }
    }

    #[test]
    fn a_list_of_text_stays_a_list() {
        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.append_value([Some("a, b"), Some("c")]);
        let lists: ArrayRef = Arc::new(lists.finish());
        for data_type in ["Categorical", "List<String>"] {
            assert_eq!(
                sent(lists.clone(), data_type),
                Ok(vec![json!(["a, b", "c"])])
            );
        }
    }

    /// The server would drop the rest of these times without a word.
    #[test]
    fn a_time_the_column_cannot_hold_is_refused() {
        let noon = 43_200_000;
        for (array, data_type) in [
            (
                Arc::new(TimestampMillisecondArray::from(vec![1_500])) as ArrayRef,
                "Timestamp [s]",
            ),
            (
                Arc::new(TimestampNanosecondArray::from(vec![1])),
                "Timestamp [µs]",
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![noon])),
                "Date",
            ),
        ] {
            let e = sent(array, data_type).unwrap_err();
            assert_eq!(e.code, "value_would_change", "{data_type}");
            assert!(e.message.contains("`C`"), "{}", e.message);
        }
    }

    #[test]
    fn what_has_no_clear_reading_is_refused() {
        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![&b"x"[..]]));
        assert_eq!(sent(bytes, "String").unwrap_err().code, "unsupported_type");
        // The server would guess a type from the first text: `007` is a number.
        let text: ArrayRef = Arc::new(StringArray::from(vec!["007"]));
        assert_eq!(sent(text, "").unwrap_err().code, "untyped_column");
    }
}
