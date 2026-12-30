//! Turns a table file into the Arrow stream that adds rows to a table.

use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Seek};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchReader, StringArray};
use arrow_cast::display::FormatOptions;
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table::{Column, TableInfo};
use sha2::{Digest, Sha256};

use crate::import::{open, refused, unreadable, unwritten, write_stream};

/// A table file whose columns are known and whose rows are not read yet.
pub struct Append(Box<dyn RecordBatchReader>);

/// What the stream of an [`Append`] holds.
pub struct Load {
    pub rows: u64,
    /// Of the whole stream, in hex.
    pub sha256: String,
}

impl Append {
    /// Opens a Parquet or Arrow file.
    ///
    /// # Errors
    /// When the file cannot be read or is another kind.
    pub fn open(path: &Path) -> Result<Self, ApiError> {
        open(File::open(path).map_err(unreadable)?, path).map(Self)
    }

    /// The ids of the columns in the file.
    pub fn columns(&self) -> HashSet<String> {
        let schema = self.0.schema();
        schema.fields().iter().map(|f| f.name().clone()).collect()
    }

    /// Writes the rows to `out` as the server takes them.
    ///
    /// # Errors
    /// When a column is not named by its id in the table or has values that its
    /// type cannot keep, a row cannot be read or written, or the stream passes
    /// `max_bytes`.
    pub fn write_stream(
        self,
        info: &TableInfo,
        mut out: &File,
        max_bytes: u64,
    ) -> Result<Load, ApiError> {
        let schema = self.0.schema();
        let columns = targets(&schema, info)?;
        let as_sent = |batch: &RecordBatch| {
            let arrays = columns.iter().zip(batch.columns());
            arrays
                .map(|((id, column), array)| sent(array, id, column))
                .collect::<Result<Vec<_>, _>>()
        };
        let fields = as_sent(&RecordBatch::new_empty(Arc::clone(&schema)))?;
        let fields = columns.iter().zip(&fields);
        let fields =
            fields.map(|((id, _), array)| Field::new(*id, array.data_type().clone(), true));
        let stream = Arc::new(Schema::new(fields.collect::<Vec<_>>()));

        let batches = self.0.map(|batch| {
            let arrays = as_sent(&batch.map_err(unreadable)?)?;
            RecordBatch::try_new(Arc::clone(&stream), arrays).map_err(unwritten)
        });
        let rows = write_stream(&stream, batches, out, max_bytes)?;

        out.rewind().map_err(unwritten)?;
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 1024 * 1024];
        loop {
            match out.read(&mut buffer).map_err(unwritten)? {
                0 => break,
                n => hash.update(&buffer[..n]),
            }
        }
        let sha256 = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        Ok(Load { rows, sha256 })
    }
}

/// The table's column for each of the file's. A name is never matched: two
/// columns can share one, and a renamed column leaves its name to another.
fn targets<'a>(
    schema: &Schema,
    info: &'a TableInfo,
) -> Result<Vec<(&'a str, &'a Column)>, ApiError> {
    let mut targets = Vec::new();
    let mut unknown = Vec::new();
    let mut seen = HashSet::new();
    for field in schema.fields() {
        let name = field.name();
        if !seen.insert(name) {
            return Err(refused(
                "repeated_column",
                format!("the file has the column `{name}` more than once"),
                None,
                ErrorClass::Usage,
            ));
        }
        match info.columns.get_key_value(name) {
            Some((id, column)) => targets.push((id.as_str(), column)),
            None => unknown.push(format!("`{name}`")),
        }
    }
    if unknown.is_empty() {
        return Ok(targets);
    }
    let mut ids: Vec<_> = info
        .columns
        .iter()
        .map(|(id, c)| (c.name.as_deref().unwrap_or("(no name)"), id))
        .collect();
    ids.sort_unstable();
    let ids: Vec<_> = ids
        .iter()
        .map(|(name, id)| format!("{name} = {id}"))
        .collect();
    Err(refused(
        "unknown_column",
        format!("the table has no column with the id {}", unknown.join(", ")),
        Some(&format!(
            "name the file's columns by column id, as `mycorr table export --column-ids` does. \
             The table has: {}",
            ids.join(", ")
        )),
        ErrorClass::Usage,
    ))
}

/// The values as the server takes them: the column's own type, a list of text,
/// or text, which it reads as the column's type. A time that would lose a part
/// there is refused: the server drops the part and says nothing.
fn sent(array: &ArrayRef, id: &str, column: &Column) -> Result<ArrayRef, ApiError> {
    use DataType::{Date32, Date64, Duration, Timestamp};
    // A value that cannot be written as text is an error, not an empty cell or a message in one.
    let cast = |array: &ArrayRef, to: &DataType| {
        let options = CastOptions {
            safe: false,
            format_options: FormatOptions::new().with_display_error(false),
        };
        cast_with_options(array, to, &options).map_err(unreadable)
    };
    let name = column.name.as_deref().unwrap_or(id);
    let kind = column.data_type.as_str();
    let unsupported = || {
        refused(
            "unsupported_type",
            format!(
                "the column `{name}` is {} in the file, which cannot be put in a column of type {kind}",
                array.data_type(),
            ),
            None,
            ErrorClass::Usage,
        )
    };
    let (array, kept) = match (array.data_type(), kind) {
        (_, "Attachment" | "Citation") => return Err(unsupported()),
        (DataType::Int32, "Int32")
        | (DataType::Int64, "Int64")
        | (DataType::UInt32, "UInt32")
        | (DataType::UInt64, "UInt64")
        | (DataType::Float32, "Float32")
        | (DataType::Float64, "Float64")
        | (DataType::Boolean, "Boolean")
        | (Date32, "Date") => return Ok(Arc::clone(array)),
        (from, _)
            if from.is_floating() && (kind.starts_with("Int") || kind.starts_with("UInt")) =>
        {
            // A column of whole numbers does not read `7.0`.
            let text = cast(array, &DataType::Utf8)?;
            let whole = text.as_string::<i32>().iter();
            let whole = whole.map(|t| t.map(|t| t.strip_suffix(".0").unwrap_or(t)));
            return Ok(Arc::new(whole.collect::<StringArray>()));
        }
        (Timestamp(unit, _), _) => {
            // Without its zone, a time is written as UTC, which the server reads.
            let array = cast(array, &Timestamp(*unit, None))?;
            let kept = match kind {
                "Date" => Date32,
                "Timestamp [s]" => Timestamp(TimeUnit::Second, None),
                "Timestamp [µs]" => Timestamp(TimeUnit::Microsecond, None),
                _ => return cast(&array, &DataType::Utf8),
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
            return cast(array, &DataType::Utf8);
        }
        (from, _)
            if from.is_numeric()
                || from.is_string()
                || matches!(from, DataType::Null | DataType::Boolean | Date32 | Date64) =>
        {
            return cast(array, &DataType::Utf8);
        }
        _ => return Err(unsupported()),
    };
    let stored = cast(&array, &kept)?;
    if cast(&stored, array.data_type())? != array {
        return Err(refused(
            "value_would_change",
            format!(
                "the column `{name}` has times in the file that a column of type {kind} cannot keep whole"
            ),
            Some("round them in the file, or change the column's type in Mycorr"),
            ErrorClass::Conflict,
        ));
    }
    match kept {
        Date32 => Ok(stored),
        // The server reads a whole number of microseconds.
        Duration(_) => cast(&cast(&stored, &DataType::Int64)?, &DataType::Utf8),
        _ => cast(&stored, &DataType::Utf8),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, BinaryArray, Date32Array, Decimal128Array, DictionaryArray,
        DurationMillisecondArray, Float32Array, Float64Array, Int64Array, StringArray,
        TimestampMillisecondArray, TimestampNanosecondArray,
    };

    fn sent(array: ArrayRef, data_type: &str) -> Result<ArrayRef, ApiError> {
        let column = Column {
            name: Some("C".into()),
            data_type: data_type.into(),
            categories: None,
        };
        super::sent(&array, "col-1", &column)
    }

    #[test]
    fn a_value_of_the_columns_own_type_is_sent_as_it_is() {
        let arrays: [(ArrayRef, &str); 3] = [
            (Arc::new(Int64Array::from(vec![i64::MAX])), "Int64"),
            (Arc::new(Float32Array::from(vec![0.1])), "Float32"),
            (Arc::new(Date32Array::from(vec![1])), "Date"),
        ];
        for (array, data_type) in arrays {
            assert_eq!(&sent(array.clone(), data_type).unwrap(), &array);
        }
        let midnight = Arc::new(TimestampMillisecondArray::from(vec![86_400_000]));
        let day: ArrayRef = Arc::new(Date32Array::from(vec![1]));
        assert_eq!(&sent(midnight, "Date").unwrap(), &day);
    }

    /// The server reads each of these texts back as the value it came from.
    #[test]
    fn a_value_is_sent_as_text_the_server_reads_back() {
        let cases: Vec<(ArrayRef, &str, &str)> = vec![
            (Arc::new(Float64Array::from(vec![0.1])), "Decimal", "0.1"),
            // Tools that have no empty whole number store the column as floats.
            (Arc::new(Float64Array::from(vec![7.0])), "Int32", "7"),
            (
                Arc::new(
                    Decimal128Array::from(vec![123_456_789_012_345_678_901])
                        .with_precision_and_scale(38, 2)
                        .unwrap(),
                ),
                "Decimal",
                "1234567890123456789.01",
            ),
            (
                Arc::new(StringArray::from(vec!["007 \"é\"\n"])),
                "String",
                "007 \"é\"\n",
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![1_000])),
                "Timestamp [s]",
                "1970-01-01T00:00:01",
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![1_500]).with_timezone("Asia/Tokyo")),
                "Timestamp [µs]",
                "1970-01-01T00:00:01.500",
            ),
            (
                Arc::new(DurationMillisecondArray::from(vec![1_500])),
                "Duration",
                "1500000",
            ),
            (
                Arc::new(DictionaryArray::<Int32Type>::from_iter([Some("Spain")])),
                "Categorical",
                "Spain",
            ),
        ];
        for (array, data_type, text) in cases {
            let from = array.data_type().clone();
            let sent = sent(array, data_type).unwrap();
            let texts = sent.as_string::<i32>();
            assert_eq!(
                (texts.len(), texts.value(0)),
                (1, text),
                "{from} {data_type}"
            );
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
            let sent = sent(array, "Timestamp [s]").unwrap();
            assert_eq!((sent.data_type(), sent.null_count()), (&DataType::Utf8, 1));
        }
    }

    #[test]
    fn a_list_of_text_stays_a_list() {
        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.append_value([Some("a, b"), Some("c")]);
        let lists: ArrayRef = Arc::new(lists.finish());
        for data_type in ["Categorical", "List<String>"] {
            let sent = sent(lists.clone(), data_type).unwrap();
            let items = sent.as_list::<i32>().value(0);
            let items = items.as_string::<i32>().iter();
            assert!(items.eq([Some("a, b"), Some("c")]), "{data_type}");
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
        // A year no text can say. The formatter's own words for it are not a value.
        let far: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![i64::MAX]));
        assert!(sent(far, "Timestamp [ns]").is_err());
    }
}
