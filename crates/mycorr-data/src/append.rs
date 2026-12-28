//! Turns a table file into rows for a table that already exists.

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatchReader};
use arrow_buffer::NullBuffer;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, TimeUnit};
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table::{Column, TableInfo};
use serde_json::{Map, Value, json};

use crate::import::{KeyCheck, open, refused, unreadable};

/// What the rows of one save come to. The server takes 2 MiB, but the same
/// rows are longer inside it: 1.7 MiB sent has been refused there, after 1.6
/// was fine.
const SAVE_BYTES: usize = 1536 * 1024;
/// How much longer a row can be in the server's check of the key, for each of
/// the key's columns.
const KEY_BYTES: usize = 40;

/// A table file matched to the table its rows go to, and not read yet.
pub struct Append {
    batches: Box<dyn RecordBatchReader>,
    /// The table's column for each of the file's, with its id.
    columns: Vec<(String, Column)>,
    /// The key's column names, and where each is in the file.
    key: Vec<(String, usize)>,
    /// The table's columns that the file does not have.
    pub left_empty: Vec<String>,
}

impl Append {
    /// Opens a Parquet or Arrow file and matches its columns by name.
    ///
    /// # Errors
    /// When the file cannot be read, has a column the table lacks, or does not
    /// cover a unique key of the table. Without a key, rows sent twice would be
    /// added twice.
    pub fn open(path: &Path, info: &TableInfo) -> Result<Self, ApiError> {
        let batches = open(path)?;
        let schema = batches.schema();
        let mut columns: Vec<(String, Column)> = Vec::new();
        let mut unknown = Vec::new();
        for field in schema.fields() {
            let name = field.name();
            let mut named = info
                .columns
                .iter()
                .filter(|(_, c)| c.name.as_ref() == Some(name));
            match (named.next(), named.next()) {
                (None, _) => unknown.push(format!("`{name}`")),
                (Some((id, column)), None) if columns.iter().all(|(seen, _)| seen != id) => {
                    columns.push((id.clone(), column.clone()));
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
        let place = |id: &String| {
            let at = columns.iter().position(|(of, _)| of == id)?;
            Some((schema.field(at).name().clone(), at))
        };
        let key = info
            .unique_keys
            .iter()
            .find_map(|key| key.columns.iter().map(place).collect::<Option<Vec<_>>>())
            .ok_or_else(|| match info.unique_keys.is_empty() {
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
            })?;
        let mut left_empty: Vec<_> = info
            .columns
            .iter()
            .filter(|(id, _)| columns.iter().all(|(of, _)| of != *id))
            .map(|(id, column)| column.name.as_ref().unwrap_or(id).clone())
            .collect();
        left_empty.sort_unstable();
        Ok(Self {
            batches,
            columns,
            key,
            left_empty,
        })
    }

    /// Hands the rows after the first `skip` to `save`, as many at a time as
    /// the server takes, and returns how many rows the file has.
    ///
    /// # Errors
    /// The first that `save` returns. Or when a row cannot be read or sent, or
    /// the key is empty or repeats, which can come after some rows were saved.
    pub fn send(
        self,
        skip: u64,
        mut save: impl FnMut(&[Value]) -> Result<(), ApiError>,
    ) -> Result<u64, ApiError> {
        let key_bytes = KEY_BYTES * self.key.len();
        let mut check = KeyCheck::new(self.key, &self.batches);
        let mut rows = 0;
        let mut waiting = Vec::new();
        let mut bytes = 0;
        for batch in self.batches {
            let batch = batch.map_err(unreadable)?;
            check.add(&batch)?;
            let arrays = self.columns.iter().zip(batch.columns());
            let arrays = arrays
                .map(|((_, column), array)| as_stored(array, column))
                .collect::<Result<Vec<_>, _>>()?;
            let cells = self.columns.iter().zip(&arrays);
            let cells = cells
                .map(|((id, column), array)| Ok((id, Cells::new(array, column)?)))
                .collect::<Result<Vec<_>, ApiError>>()?;
            for at in 0..batch.num_rows() {
                rows += 1;
                if rows <= skip {
                    continue;
                }
                let mut row = Map::new();
                for (id, cells) in &cells {
                    match cells.get(at)? {
                        Value::Null => {}
                        value => drop(row.insert((*id).clone(), value)),
                    }
                }
                let row = json!({ "cells": row });
                let size = row.to_string().len() + 1 + key_bytes;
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
            return Ok(items.as_string::<i32>().iter().collect());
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
    use serde_json::json;

    use super::*;

    fn sent(array: ArrayRef, data_type: &str) -> Result<Vec<Value>, ApiError> {
        let column = Column {
            name: Some("C".into()),
            data_type: data_type.into(),
            categories: None,
        };
        let array = as_stored(&array, &column)?;
        let cells = Cells::new(&array, &column)?;
        (0..array.len()).map(|row| cells.get(row)).collect()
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
