//! Delta Lake cache for normalized candles and request-coverage markers.
//!
//! Candle rows and coverage rows are committed together. Coverage is recorded even for a
//! successful empty response, so a missing identifier can never be mistaken for a cached empty
//! day. Refreshes remove prior daily partitions and add their replacement rows in one transaction.

use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use chrono::{DateTime, Days, NaiveDate, Utc};
use chrono_tz::Asia::Kolkata;
use deltalake::{
    DeltaTable, DeltaTableError,
    kernel::{
        Action, Remove,
        schema::{DataType, PrimitiveType, StructField},
        transaction::{CommitBuilder, CommitProperties},
    },
    open_table,
    operations::create::CreateBuilder,
    protocol::{DeltaOperation, SaveMode},
    writer::{DeltaWriter, JsonWriter},
};
use deltalake::{
    arrow::array::{Array, Float64Array, Int64Array, StringArray},
    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use thiserror::Error;
use url::Url;

use crate::{client::CandleBatch, market_data::Candle};

const PARTITIONS: &[&str] = &["provider", "instrument", "interval", "trading_date"];

#[derive(Debug, Error)]
pub enum DeltaCacheError {
    #[error("invalid local cache path")]
    InvalidPath,
    #[error("Delta cache operation failed: {0}")]
    Delta(#[from] DeltaTableError),
    #[error("cache batch is missing requested instrument coverage: {0}")]
    MissingCoverage(String),
    #[error("cache parquet read failed: {0}")]
    Read(String),
    #[error("cache writer lock failed: {0}")]
    Lock(String),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CachedRange {
    pub candles: Vec<Candle>,
    pub coverage: BTreeMap<NaiveDate, CoverageState>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoverageState {
    Present,
    Empty,
}

impl CoverageState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Empty => "empty",
        }
    }
}

/// Active Parquet files per `(instrument, interval)` keyed by trading date, relative to the
/// cache root. Built from one Delta snapshot so reads never re-open the (very long) log.
type FileIndex = HashMap<(String, String), BTreeMap<NaiveDate, Vec<String>>>;

#[derive(Default)]
struct IndexState {
    index: Mutex<Option<Arc<FileIndex>>>,
    table_opens: AtomicUsize,
}

/// Local, Delta-log-backed cache. A single append transaction carries both candle rows and
/// coverage rows for a batch, so interrupted downloads never create valid-looking partial days.
///
/// Clones share one in-memory file index, rebuilt after every `append_batch` through any clone.
/// Commits made by another process while this cache is alive are not seen until a new cache is made.
#[derive(Clone)]
pub struct DeltaCandleCache {
    root: PathBuf,
    state: Arc<IndexState>,
}

impl DeltaCandleCache {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        let root = if root.is_relative() {
            std::env::current_dir()
                .map(|cwd| cwd.join(&root))
                .unwrap_or(root)
        } else {
            root
        };
        Self {
            root,
            state: Arc::default(),
        }
    }

    /// How many times the Delta table was opened to (re)build the file index.
    pub fn table_opens(&self) -> usize {
        self.state.table_opens.load(Ordering::Relaxed)
    }

    async fn file_index(&self) -> Result<Arc<FileIndex>, DeltaCacheError> {
        if let Some(index) = self.state.index.lock().expect("index lock").clone() {
            return Ok(index);
        }
        let table_path =
            Url::from_directory_path(&self.root).map_err(|_| DeltaCacheError::InvalidPath)?;
        let table = open_table(table_path).await?;
        self.state.table_opens.fetch_add(1, Ordering::Relaxed);
        let provider = [(
            "provider",
            deltalake::FilterOp::Eq,
            deltalake::FilterValue::Scalar("INDstocks"),
        )];
        let files = table
            .get_active_add_actions_by_partitions(&provider)
            .try_collect::<Vec<_>>()
            .await?;
        let mut index = FileIndex::new();
        for view in files {
            let partitions = view.partition_values_map();
            let text = |name: &str| partitions.get(name).and_then(Option::as_deref);
            let (Some(instrument), Some(interval), Some(day_text)) =
                (text("instrument"), text("interval"), text("trading_date"))
            else {
                return Err(DeltaCacheError::Read(
                    "missing Delta partition value".into(),
                ));
            };
            let day = NaiveDate::parse_from_str(day_text, "%Y-%m-%d")
                .map_err(|err| DeltaCacheError::Read(err.to_string()))?;
            index
                .entry((instrument.to_owned(), interval.to_owned()))
                .or_default()
                .entry(day)
                .or_default()
                .push(view.path().to_string());
        }
        let index = Arc::new(index);
        *self.state.index.lock().expect("index lock") = Some(index.clone());
        Ok(index)
    }

    /// Append a fully validated API batch. `omitted_keys` are rejected here: callers must first
    /// classify them through the instrument catalogue (only a known option with no candles is
    /// valid empty coverage).
    pub async fn append_batch(&self, batch: &CandleBatch) -> Result<(), DeltaCacheError> {
        if let Some(missing) = batch.data.omitted_keys.first() {
            return Err(DeltaCacheError::MissingCoverage(missing.clone()));
        }
        let root = self.root.clone();
        let _write_lock = tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&root).map_err(|err| err.to_string())?;
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(root.join("_cache.writer.lock"))
                .map_err(|err| err.to_string())?;
            file.lock().map_err(|err| err.to_string())?;
            Ok::<_, String>(file)
        })
        .await
        .map_err(|err| DeltaCacheError::Lock(err.to_string()))?
        .map_err(DeltaCacheError::Lock)?;
        let mut table = self.open_or_create().await?;
        let mut writer = JsonWriter::for_table(&table)?;
        let mut records = Vec::new();
        for instrument in &batch.requested_ids {
            let candles = batch
                .data
                .candles
                .get(instrument)
                .map(Vec::as_slice)
                .unwrap_or_default();
            for candle in candles {
                records.push(candle_record(batch, instrument, candle));
            }
            let mut date = batch.window.start;
            while date < batch.window.end_exclusive {
                let has_candles = candles
                    .iter()
                    .any(|c| c.timestamp_utc.with_timezone(&Kolkata).date_naive() == date);
                records.push(coverage_record(
                    batch,
                    instrument,
                    date,
                    if has_candles { "present" } else { "empty" },
                ));
                date = date
                    .checked_add_days(Days::new(1))
                    .ok_or(DeltaCacheError::InvalidPath)?;
            }
        }
        if !records.is_empty() {
            // The exact daily partition set is read from the Delta snapshot. New files and
            // tombstones enter one optimistic transaction, so readers observe either version.
            let mut actions = Vec::new();
            for instrument in &batch.requested_ids {
                let mut date = batch.window.start;
                while date < batch.window.end_exclusive {
                    let date_text = date.to_string();
                    let filters = [
                        (
                            "provider",
                            deltalake::FilterOp::Eq,
                            deltalake::FilterValue::Scalar("INDstocks"),
                        ),
                        (
                            "instrument",
                            deltalake::FilterOp::Eq,
                            deltalake::FilterValue::Scalar(instrument),
                        ),
                        (
                            "interval",
                            deltalake::FilterOp::Eq,
                            deltalake::FilterValue::Scalar(&batch.interval),
                        ),
                        (
                            "trading_date",
                            deltalake::FilterOp::Eq,
                            deltalake::FilterValue::Scalar(&date_text),
                        ),
                    ];
                    let old_files = table
                        .get_active_add_actions_by_partitions(&filters)
                        .try_collect::<Vec<_>>()
                        .await?;
                    let deleted_at = chrono::Utc::now().timestamp_millis();
                    actions.extend(old_files.into_iter().map(|file| {
                        Action::Remove(Remove {
                            path: file.path().to_string(),
                            data_change: true,
                            deletion_timestamp: Some(deleted_at),
                            extended_file_metadata: Some(true),
                            partition_values: Some(file.partition_values_map()),
                            size: Some(file.size()),
                            tags: None,
                            deletion_vector: None,
                            base_row_id: None,
                            default_row_commit_version: None,
                        })
                    }));
                    date = date
                        .checked_add_days(Days::new(1))
                        .ok_or(DeltaCacheError::InvalidPath)?;
                }
            }
            writer.write(records).await?;
            actions.extend(writer.flush().await?.into_iter().map(Action::Add));
            let snapshot = table.snapshot()?;
            let operation = DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by: Some(PARTITIONS.iter().map(|p| (*p).to_owned()).collect()),
                predicate: None,
            };
            let committed = CommitBuilder::from(CommitProperties::default())
                .with_actions(actions)
                .build(Some(snapshot), table.log_store(), operation)
                .await?;
            table.state = Some(committed.snapshot());
            *self.state.index.lock().expect("index lock") = None;
        }
        Ok(())
    }

    /// Load committed candle rows and coverage markers for an inclusive IST date range.
    /// The Delta snapshot is the authority; uncommitted/orphan Parquet files are ignored.
    pub async fn load_range(
        &self,
        instrument: &str,
        interval: &str,
        start: NaiveDate,
        end_inclusive: NaiveDate,
    ) -> Result<CachedRange, DeltaCacheError> {
        if start > end_inclusive {
            return Ok(CachedRange::default());
        }
        if !self.root.join("_delta_log").exists() {
            return Ok(CachedRange::default());
        }
        let index = self.file_index().await?;
        let mut result = CachedRange::default();
        let Some(days) = index.get(&(instrument.to_owned(), interval.to_owned())) else {
            return Ok(result);
        };
        for (&day, paths) in days.range(start..=end_inclusive) {
            for relative in paths {
                let path = self.root.join(relative);
                let reader = ParquetRecordBatchReaderBuilder::try_new(
                    File::open(path).map_err(|err| DeltaCacheError::Read(err.to_string()))?,
                )
                .map_err(|err| DeltaCacheError::Read(err.to_string()))?
                .build()
                .map_err(|err| DeltaCacheError::Read(err.to_string()))?;
                for batch in reader {
                    let batch = batch.map_err(|err| DeltaCacheError::Read(err.to_string()))?;
                    let kind_idx = batch
                        .schema()
                        .index_of("record_kind")
                        .map_err(|err| DeltaCacheError::Read(err.to_string()))?;
                    let kinds = batch
                        .column(kind_idx)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| DeltaCacheError::Read("record_kind is not UTF-8".into()))?;
                    for row in 0..batch.num_rows() {
                        match kinds.value(row) {
                            "candle" => {
                                let timestamp = int_at(&batch, "timestamp_utc_ms", row)?
                                    .ok_or_else(|| {
                                        DeltaCacheError::Read("candle has no timestamp".into())
                                    })?;
                                let timestamp_utc = DateTime::<Utc>::from_timestamp_millis(
                                    timestamp,
                                )
                                .ok_or_else(|| {
                                    DeltaCacheError::Read("candle timestamp is invalid".into())
                                })?;
                                result.candles.push(Candle {
                                    timestamp_utc,
                                    open: float_at(&batch, "open", row)?.ok_or_else(|| {
                                        DeltaCacheError::Read("candle has no open".into())
                                    })?,
                                    high: float_at(&batch, "high", row)?.ok_or_else(|| {
                                        DeltaCacheError::Read("candle has no high".into())
                                    })?,
                                    low: float_at(&batch, "low", row)?.ok_or_else(|| {
                                        DeltaCacheError::Read("candle has no low".into())
                                    })?,
                                    close: float_at(&batch, "close", row)?.ok_or_else(|| {
                                        DeltaCacheError::Read("candle has no close".into())
                                    })?,
                                    volume: int_at(&batch, "volume", row)?
                                        .ok_or_else(|| {
                                            DeltaCacheError::Read("candle has no volume".into())
                                        })?
                                        .try_into()
                                        .map_err(|_| {
                                            DeltaCacheError::Read(
                                                "candle volume is negative".into(),
                                            )
                                        })?,
                                });
                            }
                            "coverage" => {
                                let state = match string_at(&batch, "coverage_state", row)? {
                                    Some("present") => CoverageState::Present,
                                    Some("empty") => CoverageState::Empty,
                                    _ => {
                                        return Err(DeltaCacheError::Read(
                                            "invalid coverage state".into(),
                                        ));
                                    }
                                };
                                result.coverage.insert(day, state);
                            }
                            _ => {
                                return Err(DeltaCacheError::Read("unknown cache row kind".into()));
                            }
                        }
                    }
                }
            }
        }
        result.candles.sort_by_key(|candle| candle.timestamp_utc);
        Ok(result)
    }

    async fn open_or_create(&self) -> Result<DeltaTable, DeltaCacheError> {
        let location =
            Url::from_directory_path(&self.root).map_err(|_| DeltaCacheError::InvalidPath)?;
        if self.root.join("_delta_log").exists() {
            return Ok(open_table(location).await?);
        }
        if let Some(parent) = self.root.parent() {
            std::fs::create_dir_all(parent).map_err(|_| DeltaCacheError::InvalidPath)?;
        }
        let mut create = CreateBuilder::new()
            .with_table_name("bhav_candles")
            .with_location(location.to_string())
            .with_partition_columns(PARTITIONS.iter().copied());
        for (name, dtype, nullable) in [
            ("record_kind", PrimitiveType::String, false),
            ("provider", PrimitiveType::String, false),
            ("instrument", PrimitiveType::String, false),
            ("interval", PrimitiveType::String, false),
            ("trading_date", PrimitiveType::String, false),
            ("timestamp_utc_ms", PrimitiveType::Long, true),
            ("open", PrimitiveType::Double, true),
            ("high", PrimitiveType::Double, true),
            ("low", PrimitiveType::Double, true),
            ("close", PrimitiveType::Double, true),
            ("volume", PrimitiveType::Long, true),
            ("coverage_state", PrimitiveType::String, true),
        ] {
            create = create.with_columns([StructField::new(name, DataType::from(dtype), nullable)]);
        }
        let table = create.await?;
        Ok(table)
    }
}

fn string_at<'a>(
    batch: &'a deltalake::arrow::record_batch::RecordBatch,
    name: &str,
    row: usize,
) -> Result<Option<&'a str>, DeltaCacheError> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|err| DeltaCacheError::Read(err.to_string()))?;
    let array = batch
        .column(index)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DeltaCacheError::Read(format!("{name} is not UTF-8")))?;
    Ok((!array.is_null(row)).then(|| array.value(row)))
}

fn int_at(
    batch: &deltalake::arrow::record_batch::RecordBatch,
    name: &str,
    row: usize,
) -> Result<Option<i64>, DeltaCacheError> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|err| DeltaCacheError::Read(err.to_string()))?;
    let array = batch
        .column(index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DeltaCacheError::Read(format!("{name} is not int64")))?;
    Ok((!array.is_null(row)).then(|| array.value(row)))
}

fn float_at(
    batch: &deltalake::arrow::record_batch::RecordBatch,
    name: &str,
    row: usize,
) -> Result<Option<f64>, DeltaCacheError> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|err| DeltaCacheError::Read(err.to_string()))?;
    let array = batch
        .column(index)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| DeltaCacheError::Read(format!("{name} is not float64")))?;
    Ok((!array.is_null(row)).then(|| array.value(row)))
}

fn candle_record(batch: &CandleBatch, instrument: &str, candle: &Candle) -> Value {
    let date = candle.timestamp_utc.with_timezone(&Kolkata).date_naive();
    json!({
        "record_kind": "candle", "provider": "INDstocks", "instrument": instrument,
        "interval": batch.interval, "trading_date": date.to_string(),
        "timestamp_utc_ms": candle.timestamp_utc.timestamp_millis(),
        "open": candle.open, "high": candle.high, "low": candle.low, "close": candle.close,
        "volume": candle.volume, "coverage_state": null
    })
}

fn coverage_record(batch: &CandleBatch, instrument: &str, date: NaiveDate, state: &str) -> Value {
    json!({
        "record_kind": "coverage", "provider": "INDstocks", "instrument": instrument,
        "interval": batch.interval, "trading_date": date.to_string(),
        "timestamp_utc_ms": null, "open": null, "high": null, "low": null, "close": null,
        "volume": null, "coverage_state": state
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::RequestWindow;

    fn day(n: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2025, 3, n).unwrap()
    }

    fn batch_for(date: NaiveDate, instrument: &str) -> CandleBatch {
        let timestamp_utc = DateTime::parse_from_rfc3339(&format!("{date}T04:00:00Z"))
            .unwrap()
            .with_timezone(&Utc);
        CandleBatch {
            window: RequestWindow {
                start: date,
                end_exclusive: date.succ_opt().unwrap(),
            },
            interval: "1minute".into(),
            requested_ids: vec![instrument.to_owned()],
            data: crate::market_data::ParsedCandleResponse {
                candles: BTreeMap::from([(
                    instrument.to_owned(),
                    vec![Candle {
                        timestamp_utc,
                        open: 1.0,
                        high: 2.0,
                        low: 0.5,
                        close: 1.5,
                        volume: 10,
                    }],
                )]),
                omitted_keys: Vec::new(),
            },
        }
    }

    #[tokio::test]
    async fn repeated_loads_open_the_delta_table_once() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        cache
            .append_batch(&batch_for(day(3), "NFO_X"))
            .await
            .unwrap();
        let first = cache
            .load_range("NFO_X", "1minute", day(3), day(3))
            .await
            .unwrap();
        let second = cache
            .load_range("NFO_X", "1minute", day(3), day(3))
            .await
            .unwrap();
        assert_eq!(first, second);
        assert_eq!(first.candles.len(), 1);
        assert_eq!(cache.table_opens(), 1);
    }

    #[tokio::test]
    async fn append_invalidates_the_index_so_new_days_are_visible() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        cache
            .append_batch(&batch_for(day(3), "NFO_X"))
            .await
            .unwrap();
        assert_eq!(
            cache
                .load_range("NFO_X", "1minute", day(3), day(4))
                .await
                .unwrap()
                .candles
                .len(),
            1
        );
        cache
            .append_batch(&batch_for(day(4), "NFO_X"))
            .await
            .unwrap();
        let both = cache
            .load_range("NFO_X", "1minute", day(3), day(4))
            .await
            .unwrap();
        assert_eq!(both.candles.len(), 2);
        assert_eq!(both.coverage.len(), 2);
        assert_eq!(cache.table_opens(), 2);
    }

    #[tokio::test]
    async fn clones_share_one_index() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        cache
            .append_batch(&batch_for(day(3), "NFO_X"))
            .await
            .unwrap();
        let clone = cache.clone();
        clone
            .load_range("NFO_X", "1minute", day(3), day(3))
            .await
            .unwrap();
        cache
            .load_range("NFO_X", "1minute", day(3), day(3))
            .await
            .unwrap();
        assert_eq!(cache.table_opens(), 1);
    }

    #[tokio::test]
    async fn other_instruments_and_intervals_are_not_returned() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DeltaCandleCache::new(dir.path());
        cache
            .append_batch(&batch_for(day(3), "NFO_X"))
            .await
            .unwrap();
        cache
            .append_batch(&batch_for(day(3), "NFO_Y"))
            .await
            .unwrap();
        assert_eq!(
            cache
                .load_range("NFO_X", "1minute", day(3), day(3))
                .await
                .unwrap()
                .candles
                .len(),
            1
        );
        assert!(
            cache
                .load_range("NFO_X", "1day", day(3), day(3))
                .await
                .unwrap()
                .candles
                .is_empty()
        );
        assert!(
            cache
                .load_range("NFO_Z", "1minute", day(3), day(3))
                .await
                .unwrap()
                .coverage
                .is_empty()
        );
    }
}
