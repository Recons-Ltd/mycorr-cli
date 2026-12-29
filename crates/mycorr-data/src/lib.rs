//! Turns a table's Arrow stream into a file people can open, and back.

mod append;
mod import;

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufReader, Read, Write};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table::Column;
use parquet::arrow::ArrowWriter;

pub use append::Append;
pub use import::Import;

/// The server adds this to every stream. It is not one of the table's columns.
const ROW_ID: &str = "_row_id";
/// How an Arrow stream says it is complete.
const END_OF_STREAM: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Csv,
    Parquet,
}

/// Writes the table to `out` and returns how many rows it had.
///
/// # Errors
/// When the stream stops early, does not match `columns`, or cannot be written.
pub fn export(
    input: impl Read,
    out: impl Write + Send,
    format: Format,
    columns: &HashMap<String, Column>,
) -> Result<u64, ApiError> {
    let mut input = Tail {
        inner: BufReader::new(input),
        last: [0; 8],
    };
    // The reader takes a stream cut between two messages as complete, so the
    // end marker is checked here.
    let mut batches = StreamReader::try_new(&mut input, None).map_err(incomplete)?;
    let received = batches.schema();
    let plan = plan(&received, format, columns)?;
    let schema: SchemaRef = Arc::new(Schema::new(
        plan.iter().map(|c| c.field.clone()).collect::<Vec<_>>(),
    ));
    let mut writer = match format {
        Format::Csv => Writer::Csv(Box::new(arrow_csv::Writer::new(out))),
        Format::Parquet => {
            let writer = ArrowWriter::try_new(out, Arc::clone(&schema), None);
            Writer::Parquet(Box::new(writer.map_err(unwritten)?))
        }
    };
    // So that a table with no rows still has its header.
    writer.write(&RecordBatch::new_empty(Arc::clone(&schema)))?;
    let mut rows = 0;
    for batch in &mut batches {
        let batch = batch.map_err(incomplete)?;
        let arrays = plan
            .iter()
            .map(|c| c.shape.apply(batch.column(c.index)))
            .collect::<Result<_, _>>()
            .map_err(unwritten)?;
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(unwritten)?;
        writer.write(&batch)?;
        rows += batch.num_rows() as u64;
    }
    drop(batches);
    if input.last != END_OF_STREAM {
        return Err(incomplete("the connection closed early"));
    }
    // A compressed body carries its checksum after the last byte of data.
    io::copy(&mut input, &mut io::sink()).map_err(incomplete)?;
    writer.finish()?;
    Ok(rows)
}

/// Remembers the last bytes read.
struct Tail<R> {
    inner: R,
    last: [u8; 8],
}

impl<R: Read> Read for Tail<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        let new = &buf[n.saturating_sub(8)..n];
        self.last.copy_within(new.len().., 0);
        self.last[8 - new.len()..].copy_from_slice(new);
        Ok(n)
    }
}

enum Writer<W: Write + Send> {
    Csv(Box<arrow_csv::Writer<W>>),
    Parquet(Box<ArrowWriter<W>>),
}

impl<W: Write + Send> Writer<W> {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), ApiError> {
        match self {
            Self::Csv(w) => w.write(batch).map_err(unwritten),
            Self::Parquet(w) => w.write(batch).map_err(unwritten),
        }
    }

    fn finish(self) -> Result<(), ApiError> {
        match self {
            Self::Csv(w) => w.into_inner().flush().map_err(unwritten),
            Self::Parquet(w) => w.close().map(drop).map_err(unwritten),
        }
    }
}

/// One column of the file, and where it is in the stream.
struct Planned<'a> {
    index: usize,
    field: Field,
    shape: Shape<'a>,
}

/// What a column's values go through on their way to the file. The CSV text is
/// the same as the web app's export.
enum Shape<'a> {
    AsIs,
    Labels(&'a BTreeMap<u32, String>),
    JsonList,
    Micros,
    /// Parquet has no timestamps in seconds and would store plain numbers.
    Millis(DataType),
}

fn plan<'a>(
    schema: &Schema,
    format: Format,
    columns: &'a HashMap<String, Column>,
) -> Result<Vec<Planned<'a>>, ApiError> {
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| f.name() != ROW_ID)
        .map(|(index, field)| {
            let id = field.name();
            let column = columns.get(id).ok_or_else(|| ApiError {
                status: None,
                code: "table_changed".into(),
                message: "the table's columns changed during the export".into(),
                hint: Some("try again".into()),
                class: ErrorClass::Retry,
            })?;
            let name = column.name.as_ref().unwrap_or(id);
            let shape = match (field.data_type(), &column.categories) {
                (DataType::List(item), Some(labels)) if *item.data_type() == DataType::UInt32 => {
                    Shape::Labels(labels)
                }
                _ if column.data_type == "Categorical" => {
                    return Err(ApiError {
                        status: None,
                        code: "category_labels_missing".into(),
                        message: format!("the server did not send the categories of `{name}`"),
                        hint: Some("this server is too old for table export".into()),
                        class: ErrorClass::Other,
                    });
                }
                (DataType::List(item), _)
                    if format == Format::Csv && *item.data_type() == DataType::Utf8 =>
                {
                    Shape::JsonList
                }
                (DataType::Duration(_), _) => Shape::Micros,
                (DataType::Timestamp(TimeUnit::Second, zone), _) if format == Format::Parquet => {
                    Shape::Millis(DataType::Timestamp(TimeUnit::Millisecond, zone.clone()))
                }
                _ => Shape::AsIs,
            };
            let data_type = match &shape {
                Shape::AsIs => field.data_type().clone(),
                Shape::Labels(_) | Shape::JsonList => DataType::Utf8,
                Shape::Micros => DataType::Int64,
                Shape::Millis(millis) => millis.clone(),
            };
            Ok(Planned {
                index,
                field: Field::new(name, data_type, true),
                shape,
            })
        })
        .collect()
}

impl Shape<'_> {
    fn apply(&self, array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
        Ok(match self {
            Self::AsIs => Arc::clone(array),
            Self::Millis(millis) => arrow_cast::cast(array, millis)?,
            Self::Micros => {
                let micros = arrow_cast::cast(array, &DataType::Duration(TimeUnit::Microsecond))?;
                arrow_cast::cast(&micros, &DataType::Int64)?
            }
            Self::Labels(labels) => text_of_lists(array, |codes| {
                let label = |code| labels.get(&code).map_or("", String::as_str);
                let codes = codes.as_primitive::<UInt32Type>();
                let names: Vec<_> = codes.iter().flatten().map(label).collect();
                names.join(", ")
            }),
            Self::JsonList => text_of_lists(array, |values| {
                let values: Vec<_> = values.as_string::<i32>().iter().collect();
                serde_json::json!(values).to_string()
            }),
        })
    }
}

fn text_of_lists(array: &ArrayRef, text: impl Fn(ArrayRef) -> String) -> ArrayRef {
    let lists = array.as_list::<i32>().iter();
    Arc::new(lists.map(|l| l.map(&text)).collect::<StringArray>())
}

fn unwritten(why: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: None,
        code: "write_failed".into(),
        message: format!("the file could not be written: {why}"),
        hint: None,
        class: ErrorClass::Other,
    }
}

fn incomplete(why: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: None,
        code: "incomplete_download".into(),
        message: format!("the table did not arrive in full: {why}"),
        hint: Some("try again".into()),
        class: ErrorClass::Retry,
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::{ListBuilder, StringBuilder, UInt32Builder};
    use arrow_array::{
        DurationMicrosecondArray, Int64Array, TimestampMicrosecondArray, TimestampSecondArray,
    };
    use arrow_ipc::writer::StreamWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReader;

    use super::*;

    fn column(name: &str, data_type: &str, categories: &[(u32, &str)]) -> Column {
        Column {
            name: Some(name.into()),
            data_type: data_type.into(),
            categories: (data_type == "Categorical")
                .then(|| categories.iter().map(|(i, l)| (*i, (*l).into())).collect()),
            is_nullable: None,
        }
    }

    /// A stream as the server sends it: ids for names, codes for categories.
    fn table() -> (Vec<u8>, HashMap<String, Column>) {
        let mut country = ListBuilder::new(UInt32Builder::new());
        country.append_value([Some(3)]);
        country.append_value([Some(1), Some(3)]);
        country.append_null();
        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.append_value([Some("a, b"), Some("c")]);
        tags.append_value(Vec::<Option<&str>>::new());
        tags.append_null();
        let arrays: Vec<(&str, ArrayRef)> = vec![
            (ROW_ID, Arc::new(Int64Array::from(vec![7, 8, 9]))),
            (
                "col-1",
                Arc::new(StringArray::from(vec![Some("x,\"y\""), None, Some("é")])),
            ),
            ("col-2", Arc::new(country.finish())),
            ("col-3", Arc::new(tags.finish())),
            (
                "col-4",
                Arc::new(DurationMicrosecondArray::from(vec![
                    Some(1_500_000),
                    None,
                    Some(0),
                ])),
            ),
            (
                "col-5",
                Arc::new(TimestampMicrosecondArray::from(vec![Some(0), None, None])),
            ),
            (
                "col-6",
                Arc::new(TimestampSecondArray::from(vec![Some(1), None, None])),
            ),
        ];
        let batch =
            RecordBatch::try_from_iter_with_nullable(arrays.into_iter().map(|(n, a)| (n, a, true)))
                .unwrap();
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.write(&batch.slice(0, 1)).unwrap();
        let columns = [
            ("col-1", column("Name", "String", &[])),
            (
                "col-2",
                column("Country", "Categorical", &[(1, "Spain"), (3, "France")]),
            ),
            ("col-3", column("Tags", "List<String>", &[])),
            ("col-4", column("Took", "Duration", &[])),
            ("col-5", column("At", "Timestamp", &[])),
            ("col-6", column("Until", "Timestamp", &[])),
        ];
        (
            writer.into_inner().unwrap(),
            columns
                .into_iter()
                .map(|(id, c)| (id.to_owned(), c))
                .collect(),
        )
    }

    #[test]
    fn csv_has_names_labels_and_readable_lists() {
        let (stream, columns) = table();
        let mut out = Vec::new();
        assert_eq!(
            export(&stream[..], &mut out, Format::Csv, &columns).unwrap(),
            4
        );
        let first = "\"x,\"\"y\"\"\",France,\"[\"\"a, b\"\",\"\"c\"\"]\",1500000,1970-01-01T00:00:00,1970-01-01T00:00:01\n";
        assert_eq!(
            String::from_utf8(out).unwrap(),
            format!(
                "Name,Country,Tags,Took,At,Until\n{first},\"Spain, France\",[],,,\né,,,0,,\n{first}"
            )
        );
    }

    #[test]
    fn parquet_keeps_lists_and_writes_labels() {
        let (stream, columns) = table();
        let file = tempfile::tempfile().unwrap();
        let rows = export(
            &stream[..],
            file.try_clone().unwrap(),
            Format::Parquet,
            &columns,
        )
        .unwrap();
        assert_eq!(rows, 4);
        let batches: Vec<_> = ParquetRecordBatchReader::try_new(file, 100)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
        let schema = batches[0].schema();
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["Name", "Country", "Tags", "Took", "At", "Until"]);
        assert_eq!(
            batches[0].column(1).as_string::<i32>().value(1),
            "Spain, France"
        );
        assert!(matches!(schema.field(2).data_type(), DataType::List(_)));
        assert!(matches!(
            schema.field(4).data_type(),
            DataType::Timestamp(..)
        ));
        // Parquet stores seconds as a plain number.
        assert_eq!(
            *schema.field(5).data_type(),
            DataType::Timestamp(TimeUnit::Millisecond, None)
        );
    }

    /// The Arrow reader alone takes a stream cut between two batches as whole.
    #[test]
    fn a_stream_cut_anywhere_is_an_error() {
        let (stream, columns) = table();
        for end in 0..stream.len() {
            let got = export(&stream[..end], io::sink(), Format::Csv, &columns);
            assert_eq!(got.unwrap_err().code, "incomplete_download", "cut at {end}");
        }
    }

    #[test]
    fn a_category_without_its_labels_is_refused_not_written_as_a_code() {
        let (stream, mut columns) = table();
        columns.get_mut("col-2").unwrap().categories = None;
        let e = export(&stream[..], io::sink(), Format::Csv, &columns).unwrap_err();
        assert_eq!(e.code, "category_labels_missing");
        assert!(e.message.contains("Country"), "{}", e.message);
    }

    #[test]
    fn a_column_added_since_the_names_were_read_is_a_retry() {
        let (stream, mut columns) = table();
        columns.remove("col-3");
        let e = export(&stream[..], io::sink(), Format::Csv, &columns).unwrap_err();
        assert_eq!(
            (e.code.as_str(), e.class),
            ("table_changed", ErrorClass::Retry)
        );
    }

    #[test]
    fn a_full_disk_is_not_a_download_problem() {
        struct Full;
        impl Write for Full {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::Error::from(io::ErrorKind::StorageFull))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        for format in [Format::Csv, Format::Parquet] {
            let (stream, columns) = table();
            let e = export(&stream[..], Full, format, &columns).unwrap_err();
            assert_eq!(e.code, "write_failed", "{format:?}");
        }
    }
}
