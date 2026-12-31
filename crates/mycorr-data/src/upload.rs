//! Turns a table file into the Arrow stream the server takes.

use std::fs::File;
use std::hash::{BuildHasher, RandomState};
use std::io::{BufWriter, Read, Seek, Write};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchReader};
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_ipc::writer::StreamWriter;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{ArrowError, DataType, Schema};
use mycorr_api::error::{ApiError, ErrorClass};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;

/// What a batch, or the values compared at a time, should come to.
const BATCH_BYTES: usize = 8 * 1024 * 1024;
/// A batch over this is halved. The server refuses the upload at 64 MiB.
const MAX_BATCH_BYTES: u64 = 32 * 1024 * 1024;
/// The longest description of a batch that the server reads.
const MAX_METADATA_BYTES: u32 = 16 * 1024 * 1024;
/// How many rows are read from a Parquet file at a time.
const BATCH_ROWS: usize = 8192;

/// A table file whose columns are known and whose rows are not read yet.
pub struct Upload {
    batches: Box<dyn RecordBatchReader>,
    /// The key's column names, and where each is in the file.
    key: Vec<(String, usize)>,
}

impl Upload {
    /// Opens a Parquet or Arrow file.
    ///
    /// # Errors
    /// When the file cannot be read, is another kind, or lacks a `key` column.
    pub fn open(path: &Path, key: &[String]) -> Result<Self, ApiError> {
        let batches = open(File::open(path).map_err(unreadable)?, path)?;
        let schema = batches.schema();
        let key = key
            .iter()
            .map(|name| match schema.index_of(name) {
                _ if name.trim() != name => Err(refused(
                    "invalid_key",
                    format!("the key column `{name}` starts or ends with a space"),
                    Some("separate key columns with a comma and no space"),
                    ErrorClass::Usage,
                )),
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
        let mut check = KeyCheck::new(self.key, &self.batches);
        let batches = self.batches.map(|batch| {
            let batch = batch.map_err(unreadable)?;
            check.add(&batch)?;
            Ok(batch)
        });
        let rows = write_stream(&schema, batches, out, max_bytes)?;
        check.finish()?;
        Ok(rows)
    }
}

/// Writes the stream an upload sends, and returns how many rows it has.
pub(crate) fn write_stream(
    schema: &Schema,
    batches: impl Iterator<Item = Result<RecordBatch, ApiError>>,
    out: impl Write + Seek,
    max_bytes: u64,
) -> Result<u64, ApiError> {
    // Compression is off: the server refuses a compressed stream.
    let mut writer = StreamWriter::try_new(BufWriter::new(out), schema).map_err(unwritten)?;
    let mut rows = 0;
    for batch in batches {
        let batch = batch?;
        for piece in pieces(&batch) {
            let piece = piece.map_err(unwritten)?;
            writer.write(&piece).map_err(unwritten)?;
            within(writer.get_mut(), max_bytes)?;
        }
        rows += batch.num_rows() as u64;
    }
    writer.finish().map_err(unwritten)?;
    within(writer.get_mut(), max_bytes)?;
    writer.get_mut().flush().map_err(unwritten)?;
    Ok(rows)
}

/// The rows of a Parquet file or either Arrow layout, told apart by content.
/// `path` is what to call the file.
pub(crate) fn open(mut file: File, path: &Path) -> Result<Box<dyn RecordBatchReader>, ApiError> {
    file.rewind().map_err(unreadable)?;
    let mut start = Vec::new();
    (&file)
        .take(6)
        .read_to_end(&mut start)
        .map_err(unreadable)?;
    file.rewind().map_err(unreadable)?;
    let unknown = || {
        refused(
            "unknown_format",
            format!("`{}` is not a Parquet or Arrow file", path.display()),
            Some("save it as Parquet first"),
            ErrorClass::Usage,
        )
    };
    Ok(if start.starts_with(b"PAR1") {
        Box::new(ParquetRecordBatchReader::try_new(file, BATCH_ROWS).map_err(unreadable)?)
    } else if start == b"ARROW1" {
        Box::new(FileReader::try_new_buffered(file, None).map_err(unreadable)?)
    } else if start.starts_with(&[0xff; 4]) {
        Box::new(StreamReader::try_new_buffered(file, None).map_err(unreadable)?)
    } else if is_old_stream(&start) {
        Box::new(StreamReader::try_new_buffered(file, None).map_err(|_| unknown())?)
    } else {
        return Err(unknown());
    })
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

/// Whether a file starts as Arrow streams did before 0.15: with the length of
/// the schema and no marker. Text read as a length is far over the limit.
fn is_old_stream(start: &[u8]) -> bool {
    start
        .first_chunk()
        .is_some_and(|len| (1..=MAX_METADATA_BYTES).contains(&u32::from_le_bytes(*len)))
}

/// The batch in parts small enough for the server.
fn pieces(batch: &RecordBatch) -> impl Iterator<Item = Result<RecordBatch, ArrowError>> + use<'_> {
    let parts = batch.get_array_memory_size().div_ceil(BATCH_BYTES).max(1);
    let rows = batch.num_rows().div_ceil(parts).max(1);
    let mut starts = (0..batch.num_rows()).step_by(rows);
    // Rows can be uneven, so a part may still be too large. The next is last.
    let mut halves: Vec<RecordBatch> = Vec::new();
    std::iter::from_fn(move || {
        let mut piece = match halves.pop() {
            Some(half) => half,
            None => {
                let at = starts.next()?;
                batch.slice(at, rows.min(batch.num_rows() - at))
            }
        };
        loop {
            piece = match own_text(&piece) {
                Ok(piece) => piece,
                Err(e) => return Some(Err(e)),
            };
            match sent_size(&piece) {
                Ok(size) if size <= MAX_BATCH_BYTES || piece.num_rows() == 1 => {
                    return Some(Ok(piece));
                }
                Ok(_) => {
                    let half = piece.num_rows() / 2;
                    halves.push(piece.slice(half, piece.num_rows() - half));
                    piece = piece.slice(0, half);
                }
                Err(e) => return Some(Err(e)),
            }
        }
    })
}

/// A slice of a view column still holds, and would send, the text of every row.
fn own_text(piece: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let columns = piece.columns().iter().map(|c| match c.data_type() {
        DataType::Utf8View => Arc::new(c.as_string_view().gc()) as ArrayRef,
        DataType::BinaryView => Arc::new(c.as_binary_view().gc()),
        _ => c.clone(),
    });
    RecordBatch::try_new(piece.schema(), columns.collect())
}

/// How many bytes the piece is as sent. Dictionaries go on their own, once.
fn sent_size(piece: &RecordBatch) -> Result<u64, ArrowError> {
    struct Count(u64);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len() as u64;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let columns = piece.columns().iter().enumerate().map(|(i, c)| {
        let sent = match c.as_any_dictionary_opt() {
            Some(dictionary) => arrow_array::make_array(dictionary.keys().to_data()),
            None => c.clone(),
        };
        (i.to_string(), sent, true)
    });
    let piece = RecordBatch::try_from_iter_with_nullable(columns)?;
    let mut writer = StreamWriter::try_new(Count(0), &piece.schema())?;
    writer.write(&piece)?;
    Ok(writer.get_ref().0)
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
            let at_once = rows_to_compare(&columns);
            for at in (0..batch.num_rows()).step_by(at_once) {
                let len = at_once.min(batch.num_rows() - at);
                let part: Vec<_> = columns.iter().map(|c| c.slice(at, len)).collect();
                let rows = converter.convert_columns(&part).map_err(unreadable)?;
                let print = |row: arrow_row::Row<'_>| {
                    let row: &[u8] = row.as_ref();
                    self.hashers.each_ref().map(|h| h.hash_one(row))
                };
                self.prints.extend(rows.iter().map(print));
            }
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

/// How many rows of a key to compare at a time. Comparing writes every value
/// out, and one stored value can stand for a whole batch.
fn rows_to_compare(columns: &[ArrayRef]) -> usize {
    let widest: usize = columns.iter().map(|c| longest_cell(c)).sum();
    (BATCH_BYTES / widest.max(1)).clamp(1, BATCH_ROWS)
}

/// No cell is longer than this, in bytes.
fn longest_cell(array: &dyn Array) -> usize {
    let longest = |lengths: &mut dyn Iterator<Item = usize>| lengths.max().unwrap_or(0);
    match array.data_type() {
        DataType::Utf8 => longest(&mut array.as_string::<i32>().offsets().lengths()),
        DataType::LargeUtf8 => longest(&mut array.as_string::<i64>().offsets().lengths()),
        DataType::Binary => longest(&mut array.as_binary::<i32>().offsets().lengths()),
        DataType::LargeBinary => longest(&mut array.as_binary::<i64>().offsets().lengths()),
        // A view's low 32 bits are its length.
        DataType::Utf8View => {
            let views = array.as_string_view().views().iter();
            longest(&mut views.map(|v| *v as u32 as usize))
        }
        DataType::BinaryView => {
            let views = array.as_binary_view().views().iter();
            longest(&mut views.map(|v| *v as u32 as usize))
        }
        DataType::Dictionary(_, _) => longest_cell(array.as_any_dictionary().values()),
        t => t
            .primitive_width()
            .unwrap_or_else(|| array.get_buffer_memory_size()),
    }
}

pub(crate) fn unreadable(why: impl Into<ArrowError>) -> ApiError {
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

pub(crate) fn unwritten(why: impl std::fmt::Display) -> ApiError {
    refused(
        "write_failed",
        format!("the upload could not be prepared in the temporary directory: {why}"),
        None,
        ErrorClass::Other,
    )
}

pub(crate) fn refused(
    code: &str,
    message: String,
    hint: Option<&str>,
    class: ErrorClass,
) -> ApiError {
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

    use arrow_array::types::Int32Type;
    use arrow_array::{
        ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatchIterator, StringArray,
        StringViewArray,
    };

    use super::*;

    fn upload(batches: Vec<RecordBatch>, key: &[(&str, usize)]) -> Upload {
        let schema = batches[0].schema();
        Upload {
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
            let upload = upload(vec![first, second], &[("region", 1), ("id", 0)]);
            upload.write_stream(Cursor::new(Vec::new()), u64::MAX)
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
        let rows = upload(vec![whole], &[("id", 0)]).write_stream(&mut out, u64::MAX);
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

    /// Long rows that sit together must not end up in one batch.
    #[test]
    fn a_batch_with_uneven_rows_stays_under_the_servers_limit() {
        let long = "x".repeat(1024 * 1024);
        let mut texts = vec![""; 100_000];
        texts.extend(vec![long.as_str(); 80]);
        let ids: Vec<i64> = (0..texts.len() as i64).collect();
        let mut out = Cursor::new(Vec::new());
        let rows = upload(vec![sites(ids, texts)], &[]).write_stream(&mut out, u64::MAX);
        assert_eq!(rows, Ok(100_080));
        let mut sent = 0;
        // As the server reads it: a marker, a length, a header, then a body.
        let mut rest = &out.get_ref()[..];
        let largest = std::iter::from_fn(|| {
            let len = u32::from_le_bytes(*rest[4..].first_chunk().unwrap()) as usize;
            let header =
                arrow_ipc::root_as_message(rest.get(8..8 + len).filter(|h| !h.is_empty())?);
            let header = header.unwrap();
            sent += header.header_as_record_batch().map_or(0, |b| b.length());
            let body = header.bodyLength() as usize;
            rest = &rest[8 + len + body..];
            Some(body)
        })
        .max();
        assert!(largest.unwrap() < 64 * 1024 * 1024, "{largest:?}");
        assert_eq!(sent, 100_080);
    }

    #[test]
    fn a_part_of_a_view_column_carries_only_its_own_text() {
        let text = "x".repeat(1024);
        let texts: ArrayRef = Arc::new(StringViewArray::from(vec![text.as_str(); 40_000]));
        let whole = RecordBatch::try_from_iter([("text", texts)]).unwrap();
        let mut out = Cursor::new(Vec::new());
        let rows = upload(vec![whole], &[]).write_stream(&mut out, u64::MAX);
        assert_eq!(rows, Ok(40_000));
        assert!(out.get_ref().len() < 50_000_000, "{}", out.get_ref().len());
    }

    /// One stored value can stand for every row, and comparing writes it out for each.
    #[test]
    fn a_key_is_compared_few_rows_at_a_time_when_its_values_are_long() {
        let long = "x".repeat(1024 * 1024);
        let values: ArrayRef = Arc::new(StringArray::from(vec![long.as_str()]));
        let keys = Int32Array::from(vec![0; 1000]);
        let texts: ArrayRef =
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap());
        assert_eq!(rows_to_compare(&[texts]), 8);
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1; 1000]));
        assert_eq!(rows_to_compare(&[ids]), BATCH_ROWS);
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
        let e = upload(vec![sites(vec![1], vec!["a"])], &[])
            .write_stream(Full, u64::MAX)
            .unwrap_err();
        assert_eq!(e.code, "write_failed");
    }
}
