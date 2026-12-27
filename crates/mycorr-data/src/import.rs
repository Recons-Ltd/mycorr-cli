//! Turns a table file into the Arrow stream the server takes.

use std::fs::File;
use std::hash::{BuildHasher, RandomState};
use std::io::{BufWriter, Read, Seek, Write};
use std::path::Path;

use arrow_array::{Array, RecordBatch, RecordBatchReader};
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_ipc::writer::StreamWriter;
use arrow_row::{RowConverter, SortField};
use arrow_schema::ArrowError;
use mycorr_api::error::{ApiError, ErrorClass};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;

/// Well under the 64 MiB a batch at which the server refuses the upload.
const BATCH_BYTES: usize = 8 * 1024 * 1024;
/// How many rows are read from a Parquet file at a time.
const BATCH_ROWS: usize = 8192;

/// A table file whose columns are known and whose rows are not read yet.
pub struct Import {
    batches: Box<dyn RecordBatchReader>,
    /// The key's column names, and where each is in the file.
    key: Vec<(String, usize)>,
}

impl Import {
    /// Opens a Parquet file or either Arrow layout, told apart by content.
    ///
    /// # Errors
    /// When the file cannot be read, is another kind, or lacks a `key` column.
    pub fn open(path: &Path, key: &[String]) -> Result<Self, ApiError> {
        let mut file = File::open(path).map_err(unreadable)?;
        let mut start = Vec::new();
        (&file)
            .take(6)
            .read_to_end(&mut start)
            .map_err(unreadable)?;
        file.rewind().map_err(unreadable)?;
        let batches: Box<dyn RecordBatchReader> = if start.starts_with(b"PAR1") {
            Box::new(ParquetRecordBatchReader::try_new(file, BATCH_ROWS).map_err(unreadable)?)
        } else if start == b"ARROW1" {
            Box::new(FileReader::try_new_buffered(file, None).map_err(unreadable)?)
        } else if start.starts_with(&[0xff; 4]) {
            Box::new(StreamReader::try_new_buffered(file, None).map_err(unreadable)?)
        } else {
            return Err(refused(
                "unknown_format",
                format!("`{}` is not a Parquet or Arrow file", path.display()),
                Some("save it as Parquet first"),
                ErrorClass::Usage,
            ));
        };
        let schema = batches.schema();
        let key = key
            .iter()
            .map(|name| match schema.index_of(name) {
                Ok(index) => Ok((name.clone(), index)),
                Err(_) => Err(refused(
                    "unknown_column",
                    format!("the file has no column `{name}`"),
                    Some("column names are case-sensitive"),
                    ErrorClass::Usage,
                )),
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { batches, key })
    }

    /// Writes the rows to `out` and returns how many there were.
    ///
    /// # Errors
    /// When a row cannot be read or written, the stream passes `max_bytes`, or
    /// the key is empty or repeats.
    pub fn write_stream(self, out: impl Write + Seek, max_bytes: u64) -> Result<u64, ApiError> {
        let schema = self.batches.schema();
        // Compression is off: the server refuses a compressed stream.
        let mut writer = StreamWriter::try_new(BufWriter::new(out), &schema).map_err(unwritten)?;
        let mut check = KeyCheck::new(self.key, &self.batches);
        let mut rows = 0;
        for batch in self.batches {
            let batch = batch.map_err(unreadable)?;
            check.add(&batch)?;
            for piece in pieces(&batch) {
                writer.write(&piece).map_err(unwritten)?;
                within(writer.get_mut(), max_bytes)?;
            }
            rows += batch.num_rows() as u64;
        }
        writer.finish().map_err(unwritten)?;
        within(writer.get_mut(), max_bytes)?;
        writer.get_mut().flush().map_err(unwritten)?;
        check.finish()?;
        Ok(rows)
    }
}

fn within(out: &mut impl Seek, max_bytes: u64) -> Result<(), ApiError> {
    if out.stream_position().map_err(unwritten)? <= max_bytes {
        return Ok(());
    }
    Err(refused(
        "upload_too_large",
        format!(
            "the table is larger than the {} MB this upload may take",
            max_bytes / 1_000_000
        ),
        Some("a file on disk is often compressed, and an upload is not"),
        ErrorClass::Limit,
    ))
}

/// The batch in parts small enough for the server.
fn pieces(batch: &RecordBatch) -> impl Iterator<Item = RecordBatch> + use<'_> {
    let parts = batch.get_array_memory_size().div_ceil(BATCH_BYTES).max(1);
    let rows = batch.num_rows().div_ceil(parts).max(1);
    (0..batch.num_rows())
        .step_by(rows)
        .map(move |at| batch.slice(at, rows.min(batch.num_rows() - at)))
}

/// Finds what the server would refuse in a key, before the upload. The server
/// still decides: this compares values as the file has them.
struct KeyCheck {
    key: Vec<(String, usize)>,
    /// `None` without a key, or when its types have no order to compare by.
    converter: Option<RowConverter>,
    hashers: [RandomState; 2],
    /// 128 random-seeded bits a row, so two keys do not share one by chance.
    // ponytail: 16 bytes of memory a row; the server's upload limit bounds it.
    prints: Vec<[u64; 2]>,
}

impl KeyCheck {
    fn new(key: Vec<(String, usize)>, batches: &impl RecordBatchReader) -> Self {
        let schema = batches.schema();
        let fields: Vec<_> = key
            .iter()
            .map(|(_, i)| SortField::new(schema.field(*i).data_type().clone()))
            .collect();
        let converter = (!key.is_empty())
            .then(|| RowConverter::new(fields).ok())
            .flatten();
        Self {
            key,
            converter,
            hashers: Default::default(),
            prints: Vec::new(),
        }
    }

    fn add(&mut self, batch: &RecordBatch) -> Result<(), ApiError> {
        let columns: Vec<_> = self
            .key
            .iter()
            .map(|(_, i)| batch.column(*i).clone())
            .collect();
        for ((name, _), column) in self.key.iter().zip(&columns) {
            if column.logical_null_count() > 0 {
                return Err(refused(
                    "key_has_blanks",
                    format!("the key column `{name}` has empty cells"),
                    None,
                    ErrorClass::Conflict,
                ));
            }
        }
        if let Some(converter) = &mut self.converter {
            let rows = converter.convert_columns(&columns).map_err(unreadable)?;
            let print = |row: arrow_row::Row<'_>| {
                let row: &[u8] = row.as_ref();
                self.hashers.each_ref().map(|h| h.hash_one(row))
            };
            self.prints.extend(rows.iter().map(print));
        }
        Ok(())
    }

    fn finish(mut self) -> Result<(), ApiError> {
        self.prints.sort_unstable();
        let all = self.prints.len();
        self.prints.dedup();
        match all - self.prints.len() {
            0 => Ok(()),
            repeats => {
                let names: Vec<_> = self.key.iter().map(|(name, _)| name.as_str()).collect();
                Err(refused(
                    "key_not_unique",
                    format!(
                        "the key ({}) is not unique: {repeats} of {all} rows repeat an earlier one",
                        names.join(", ")
                    ),
                    None,
                    ErrorClass::Conflict,
                ))
            }
        }
    }
}

fn unreadable(why: impl Into<ArrowError>) -> ApiError {
    let why = why.into().to_string();
    // How both readers name a compression this build leaves out.
    let is_compression = why.contains("feature");
    refused(
        "unreadable_file",
        format!("the file could not be read: {why}"),
        is_compression.then_some("save it with Snappy compression, or with none"),
        ErrorClass::Usage,
    )
}

fn unwritten(why: impl std::fmt::Display) -> ApiError {
    refused(
        "write_failed",
        format!("the upload could not be prepared in the temporary directory: {why}"),
        None,
        ErrorClass::Other,
    )
}

fn refused(code: &str, message: String, hint: Option<&str>, class: ErrorClass) -> ApiError {
    ApiError {
        status: None,
        code: code.into(),
        message,
        hint: hint.map(Into::into),
        class,
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, sink};
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatchIterator, StringArray};

    use super::*;

    fn import(batches: Vec<RecordBatch>, key: &[(&str, usize)]) -> Import {
        let schema = batches[0].schema();
        Import {
            batches: Box::new(RecordBatchIterator::new(
                batches.into_iter().map(Ok),
                schema,
            )),
            key: key.iter().map(|(n, i)| ((*n).to_owned(), *i)).collect(),
        }
    }

    fn sites(ids: Vec<i64>, regions: Vec<&str>) -> RecordBatch {
        let ids: ArrayRef = Arc::new(Int64Array::from(ids));
        let regions: ArrayRef = Arc::new(StringArray::from(regions));
        RecordBatch::try_from_iter([("id", ids), ("region", regions)]).unwrap()
    }

    #[test]
    fn a_key_is_all_its_columns_over_all_batches() {
        let run = |second: RecordBatch| {
            let first = sites(vec![1, 1], vec!["a", "b"]);
            let import = import(vec![first, second], &[("region", 1), ("id", 0)]);
            import.write_stream(Cursor::new(Vec::new()), u64::MAX)
        };
        assert_eq!(run(sites(vec![2], vec!["a"])), Ok(3));
        let e = run(sites(vec![1], vec!["a"])).unwrap_err();
        assert_eq!(e.code, "key_not_unique");
        assert!(e.message.contains("(region, id)"), "{}", e.message);
    }

    /// The server refuses a batch over its limit, and a file may hold one batch.
    #[test]
    fn a_large_batch_is_sent_in_parts_with_every_row_once() {
        let text = "x".repeat(1024);
        let ids: Vec<i64> = (0..40_000).collect();
        let whole = sites(ids.clone(), vec![&text; ids.len()]);
        let mut out = Cursor::new(Vec::new());
        let rows = import(vec![whole], &[("id", 0)]).write_stream(&mut out, u64::MAX);
        assert_eq!(rows, Ok(40_000));
        let sent: Vec<_> = StreamReader::try_new(&out.get_ref()[..], None)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(sent.len() > 1);
        assert!(
            out.get_ref().len() < 50_000_000,
            "a part carries only its rows"
        );
        let got = sent.iter().flat_map(|b| {
            let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            ids.values().to_vec()
        });
        assert!(got.eq(ids));
    }

    #[test]
    fn a_full_disk_is_not_the_files_fault() {
        struct Full;
        impl Write for Full {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::StorageFull.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                sink().flush()
            }
        }
        impl Seek for Full {
            fn seek(&mut self, _: std::io::SeekFrom) -> std::io::Result<u64> {
                Ok(0)
            }
        }
        let e = import(vec![sites(vec![1], vec!["a"])], &[])
            .write_stream(Full, u64::MAX)
            .unwrap_err();
        assert_eq!(e.code, "write_failed");
    }
}
