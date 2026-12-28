//! Turns a table file into rows for a table that already exists.

use std::borrow::Cow;
use std::fs::File;
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Int32Type, Int64Type, TimestampMicrosecondType, TimestampNanosecondType,
    TimestampSecondType, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, RecordBatchReader as _};
use arrow_buffer::NullBuffer;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_cast::parse::Parser;
use arrow_schema::{DataType, TimeUnit};
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table::{Column, TableInfo, UniqueKey};
use serde_json::{Map, Value, json};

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

/// A table file matched to the table its rows go to.
pub struct Append {
    /// A copy of our own, so that what was checked is what is sent.
    file: File,
    path: PathBuf,
    /// The table's column for each of the file's, in the file's order.
    columns: Vec<Target>,
    /// Every unique key of the table that the file covers.
    keys: Vec<UniqueKey>,
    /// The table's columns that the file does not have. A category among them
    /// gets its default.
    pub not_in_file: Vec<String>,
}

/// A column of the table that the file fills.
struct Target {
    id: String,
    name: String,
    column: Column,
    needs_value: bool,
}

impl Append {
    /// Opens a Parquet or Arrow file and matches its columns by name.
    ///
    /// # Errors
    /// When the file cannot be read, has a column the table lacks, or does not
    /// cover a unique key of the table. Without a key, rows sent twice would be
    /// added twice.
    pub fn open(path: &Path, info: &TableInfo) -> Result<Self, ApiError> {
        let mut file = tempfile::tempfile().map_err(unwritten)?;
        let mut original = File::open(path).map_err(unreadable)?;
        io::copy(&mut original, &mut file).map_err(|e| match e.kind() {
            io::ErrorKind::StorageFull => unwritten(e),
            _ => unreadable(e),
        })?;
        let schema = open(file.try_clone().map_err(unreadable)?, path)?.schema();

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
                (Some((id, column)), None) if columns.iter().all(|c| c.id != *id) => {
                    columns.push(Target {
                        id: id.clone(),
                        name: name.clone(),
                        column: column.clone(),
                        needs_value: needs_value(id, column),
                    });
                }
                _ => {
                    return Err(refused(
                        "ambiguous_column",
                        format!("more than one column is called `{name}`"),
                        Some("give each column its own name, in the file and in the table"),
                        ErrorClass::Usage,
                    ));
                }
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
        let keys: Vec<_> = live.filter(is_covered).cloned().collect();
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
        Ok(Self {
            file,
            path: path.to_owned(),
            columns,
            keys,
            not_in_file,
        })
    }

    /// Hands the rows after the first `skip` to `save`, as many at a time as
    /// the server takes, and returns how many rows the file has.
    ///
    /// # Errors
    /// The first that `save` returns. Or when a row breaks a rule of the table,
    /// which can come after some rows were saved: run it once with a `save`
    /// that does nothing to find those first.
    pub fn send(
        &self,
        skip: u64,
        mut save: impl FnMut(&[Value]) -> Result<(), ApiError>,
    ) -> Result<u64, ApiError> {
        let mut check = KeyCheck::new(&self.keys, &self.columns);
        // The server checks all the keys in one request.
        let key_columns: usize = self.keys.iter().map(|k| k.columns.len()).sum();
        let mut rows = 0;
        let mut waiting = Vec::new();
        let mut bytes = 0;
        for batch in open(self.file.try_clone().map_err(unreadable)?, &self.path)? {
            let batch = batch.map_err(unreadable)?;
            let arrays = self.columns.iter().zip(batch.columns());
            let arrays = arrays
                .map(|(target, array)| as_stored(array, &target.column))
                .collect::<Result<Vec<_>, _>>()?;
            let cells = self.columns.iter().zip(&arrays);
            let cells = cells
                .map(|(target, array)| Ok((target, Cells::new(array, &target.column)?)))
                .collect::<Result<Vec<_>, ApiError>>()?;
            for at in 0..batch.num_rows() {
                rows += 1;
                let mut row = Map::new();
                for (target, cells) in &cells {
                    let value = cells.get(at)?;
                    target.check(&value, rows)?;
                    // The server gives a category that is left out its default.
                    if !value.is_null() || target.column.data_type == "Categorical" {
                        row.insert(target.id.clone(), value);
                    }
                }
                check.add(&row, rows)?;
                if rows <= skip {
                    continue;
                }
                let row = json!({ "cells": row });
                let size = row.to_string().len() + 1 + KEY_BYTES * key_columns;
                if size > SAVE_BYTES {
                    return Err(refused(
                        "row_too_large",
                        format!("row {rows} is larger than the 1.5 MB a row may take"),
                        None,
                        ErrorClass::Limit,
                    ));
                }
                if bytes + size > SAVE_BYTES {
                    save(&waiting)?;
                    waiting.clear();
                    bytes = 0;
                }
                bytes += size;
                waiting.push(row);
            }
        }
        if !waiting.is_empty() {
            save(&waiting)?;
        }
        check.finish()?;
        Ok(rows)
    }
}

impl Target {
    /// Refuses what the server would refuse in a cell. It still decides: only
    /// it knows whether a text reads as the column's type, for one.
    fn check(&self, value: &Value, row: u64) -> Result<(), ApiError> {
        let name = &self.name;
        let broken = |code, message, class| Err(refused(code, message, None, class));
        if value.is_null() && self.needs_value {
            let message = format!("row {row} has no `{name}`, and that column cannot be empty");
            return broken("missing_value", message, ErrorClass::Conflict);
        }
        let texts = value.as_array().map_or(std::slice::from_ref(value), |v| v);
        if self.column.data_type == "Categorical"
            && !value.is_null()
            && texts.iter().any(Value::is_null)
        {
            let message = format!("row {row} has a null item in the options for `{name}`");
            return broken("unknown_category", message, ErrorClass::Conflict);
        }
        let texts = texts.iter().filter_map(Value::as_str);
        if texts.clone().map(str::len).sum::<usize>() > CELL_BYTES {
            let message = format!("row {row} has more than the 1 MB a cell may hold in `{name}`");
            return broken("cell_too_large", message, ErrorClass::Limit);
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
    fn new(keys: &[UniqueKey], columns: &'a [Target]) -> Self {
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

    fn add(&mut self, row: &Map<String, Value>, number: u64) -> Result<(), ApiError> {
        let mut covered = false;
        for key in &mut self.keys {
            let values: Option<Vec<_>> = key
                .columns
                .iter()
                .map(|target| {
                    let text = row.get(&target.id)?.as_str()?;
                    Some(key_value(&target.column.data_type, text, key.ignore_case))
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
                        "the key ({}) is not unique: {repeats} of {all} rows repeat an earlier one",
                        names.join(", ")
                    ),
                    None,
                    ErrorClass::Conflict,
                ));
            }
        }
        Ok(())
    }
}

/// Match the server's parsed value for comparisons while sending the original text.
fn key_value<'a>(kind: &str, text: &'a str, ignore_case: bool) -> Cow<'a, str> {
    let parsed = match kind {
        "String" if ignore_case => Some(text.to_lowercase()),
        "UUID" => Some(
            text.strip_prefix("urn:uuid:")
                .unwrap_or(text)
                .trim_matches(['{', '}'])
                .replace('-', "")
                .to_ascii_lowercase(),
        ),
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
        _ => None,
    };
    parsed.map_or(Cow::Borrowed(text), Cow::Owned)
}

// The table API omits decimal scale, so compare exact values before server rounding.
fn decimal_key(text: &str) -> Option<String> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let mut digits = mantissa.replacen('.', "", 1).parse::<i128>().ok()?;
    if digits == 0 {
        return Some("0".into());
    }
    let mut power = exponent.checked_sub(fraction as i64)?;
    while digits % 10 == 0 {
        digits /= 10;
        power = power.checked_add(1)?;
    }
    Some(format!("{digits}e{power}"))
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
        let rows = Append::open(&path, &info).unwrap();
        assert_eq!(rows.send(0, |_| Ok(())), Ok(3));
        write(vec![9]);
        let mut sent = 0;
        let total = rows.send(0, |rows| {
            sent += rows.len();
            Ok(())
        });
        assert_eq!((total, sent), (Ok(3), 3));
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
