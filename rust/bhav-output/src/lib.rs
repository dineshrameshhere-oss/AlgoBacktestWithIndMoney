//! Atomic Parquet/JSON result artifacts for completed Rust backtests.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
};

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bhav_engine::{
    metrics::{MetricsReport, MonteCarloReport},
    portfolio::{IndianCostModel, Portfolio, Trade},
};
use chrono::{DateTime, Utc};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum OutputError {
    #[error("invalid run ID; use only letters, digits, hyphens and underscores")]
    InvalidRunId,
    #[error("run artifacts already exist for {0}")]
    AlreadyExists(String),
    #[error("run artifacts were not found for {0}")]
    NotFound(String),
    #[error("artifact failed integrity validation: {0}")]
    ChecksumMismatch(&'static str),
    #[error("run artifact has an unexpected schema")]
    InvalidArtifact,
    #[error("result output I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Parquet write failed: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("Arrow batch creation failed: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("result JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),
}

pub struct ResultWriter {
    root: PathBuf,
}

#[derive(Deserialize, Serialize)]
struct Manifest {
    run_id: String,
    strategy: String,
    config: Value,
    created_at: String,
    artifacts: Artifacts,
    checksums: Checksums,
}

#[derive(Deserialize, Serialize)]
struct Artifacts {
    trades: String,
    equity_curve: String,
    metrics: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    montecarlo: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Checksums {
    trades_sha256: String,
    equity_curve_sha256: String,
    metrics_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    montecarlo_sha256: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RunArtifacts {
    pub manifest: Value,
    pub metrics: MetricsReport,
    pub equity_curve: Vec<(DateTime<Utc>, f64)>,
    pub trades: Vec<Trade>,
    pub montecarlo: Option<MonteCarloReport>,
}

impl ResultWriter {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: root.as_ref().to_owned(),
        }
    }

    /// Write all artifacts into a sibling staging directory, then publish by one directory rename.
    /// Secret-like config values are recursively redacted before they reach the manifest.
    pub fn write(
        &self,
        run_id: &str,
        portfolio: &Portfolio<IndianCostModel>,
        metrics: &MetricsReport,
        strategy_name: &str,
        config: Value,
    ) -> Result<PathBuf, OutputError> {
        self.write_full(run_id, portfolio, metrics, strategy_name, config, None)
    }

    pub fn write_full(
        &self,
        run_id: &str,
        portfolio: &Portfolio<IndianCostModel>,
        metrics: &MetricsReport,
        strategy_name: &str,
        config: Value,
        montecarlo: Option<&MonteCarloReport>,
    ) -> Result<PathBuf, OutputError> {
        validate_run_id(run_id)?;
        fs::create_dir_all(&self.root)?;
        let final_dir = self.root.join(run_id);
        if final_dir.exists() {
            return Err(OutputError::AlreadyExists(run_id.to_owned()));
        }

        let staging = tempfile::Builder::new()
            .prefix(&format!(".{run_id}.tmp-"))
            .tempdir_in(&self.root)?;
        let trades_path = staging.path().join("trades.parquet");
        let equity_path = staging.path().join("equity_curve.parquet");
        let metrics_path = staging.path().join("metrics.json");
        let montecarlo_path = staging.path().join("montecarlo.json");
        write_trades(File::create(&trades_path)?, portfolio)?;
        write_equity(File::create(&equity_path)?, portfolio)?;
        fs::write(&metrics_path, serde_json::to_vec_pretty(metrics)?)?;
        if let Some(montecarlo) = montecarlo {
            fs::write(&montecarlo_path, serde_json::to_vec_pretty(montecarlo)?)?;
        }

        let manifest = Manifest {
            run_id: run_id.to_owned(),
            strategy: strategy_name.to_owned(),
            config: redact_secrets(config),
            created_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            artifacts: Artifacts {
                trades: "trades.parquet".into(),
                equity_curve: "equity_curve.parquet".into(),
                metrics: "metrics.json".into(),
                montecarlo: montecarlo.map(|_| "montecarlo.json".into()),
            },
            checksums: Checksums {
                trades_sha256: sha256(&trades_path)?,
                equity_curve_sha256: sha256(&equity_path)?,
                metrics_sha256: sha256(&metrics_path)?,
                montecarlo_sha256: montecarlo.map(|_| sha256(&montecarlo_path)).transpose()?,
            },
        };
        fs::write(
            staging.path().join("manifest.json"),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        fs::rename(staging.path(), &final_dir)?;
        Ok(final_dir)
    }

    /// Read a completed run after validating each recorded checksum.
    pub fn read(&self, run_id: &str) -> Result<RunArtifacts, OutputError> {
        validate_run_id(run_id)?;
        let run_dir = self.root.join(run_id);
        if !run_dir.is_dir() {
            return Err(OutputError::NotFound(run_id.to_owned()));
        }
        let manifest_bytes = fs::read(run_dir.join("manifest.json"))?;
        let manifest: Manifest = serde_json::from_slice(&manifest_bytes)?;
        if manifest.artifacts.trades != "trades.parquet"
            || manifest.artifacts.equity_curve != "equity_curve.parquet"
            || manifest.artifacts.metrics != "metrics.json"
        {
            return Err(OutputError::InvalidArtifact);
        }
        if manifest
            .artifacts
            .montecarlo
            .as_deref()
            .is_some_and(|name| name != "montecarlo.json")
            || manifest.artifacts.montecarlo.is_some()
                != manifest.checksums.montecarlo_sha256.is_some()
        {
            return Err(OutputError::InvalidArtifact);
        }
        check_checksum(
            &run_dir.join(&manifest.artifacts.trades),
            &manifest.checksums.trades_sha256,
            "trades",
        )?;
        check_checksum(
            &run_dir.join(&manifest.artifacts.equity_curve),
            &manifest.checksums.equity_curve_sha256,
            "equity_curve",
        )?;
        check_checksum(
            &run_dir.join(&manifest.artifacts.metrics),
            &manifest.checksums.metrics_sha256,
            "metrics",
        )?;
        let metrics =
            serde_json::from_slice(&fs::read(run_dir.join(&manifest.artifacts.metrics))?)?;
        let equity_curve = read_equity(&run_dir.join(&manifest.artifacts.equity_curve))?;
        let trades = read_trades(&run_dir.join(&manifest.artifacts.trades))?;
        let montecarlo = match (
            &manifest.artifacts.montecarlo,
            &manifest.checksums.montecarlo_sha256,
        ) {
            (Some(name), Some(checksum)) => {
                check_checksum(&run_dir.join(name), checksum, "montecarlo")?;
                Some(serde_json::from_slice(&fs::read(run_dir.join(name))?)?)
            }
            (None, None) => None,
            _ => return Err(OutputError::InvalidArtifact),
        };
        Ok(RunArtifacts {
            manifest: serde_json::from_slice(&manifest_bytes)?,
            metrics,
            equity_curve,
            trades,
            montecarlo,
        })
    }
}

fn validate_run_id(run_id: &str) -> Result<(), OutputError> {
    if run_id.is_empty()
        || !run_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(OutputError::InvalidRunId);
    }
    Ok(())
}

fn check_checksum(path: &Path, expected: &str, name: &'static str) -> Result<(), OutputError> {
    if sha256(path)? != expected {
        return Err(OutputError::ChecksumMismatch(name));
    }
    Ok(())
}

fn write_equity(file: File, portfolio: &Portfolio<IndianCostModel>) -> Result<(), OutputError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
            false,
        ),
        Field::new("equity", DataType::Float64, false),
    ]));
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None)?;
    for rows in portfolio.equity_curve.chunks(65_536) {
        let timestamps = TimestampMillisecondArray::from_iter_values(
            rows.iter()
                .map(|(timestamp, _)| timestamp.timestamp_millis()),
        )
        .with_timezone("UTC");
        let equity = Float64Array::from_iter_values(rows.iter().map(|(_, value)| *value));
        writer.write(&RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(timestamps), Arc::new(equity)],
        )?)?;
    }
    writer.close()?;
    Ok(())
}

fn write_trades(file: File, portfolio: &Portfolio<IndianCostModel>) -> Result<(), OutputError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("instrument_key", DataType::Utf8, false),
        Field::new(
            "entry_time",
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
            false,
        ),
        Field::new(
            "exit_time",
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
            false,
        ),
        Field::new("qty", DataType::Int64, false),
        Field::new("entry_price", DataType::Float64, false),
        Field::new("exit_price", DataType::Float64, false),
        Field::new("pnl_gross", DataType::Float64, false),
        Field::new("costs", DataType::Float64, false),
        Field::new("pnl_net", DataType::Float64, false),
        Field::new("reason", DataType::Utf8, false),
        Field::new("signal_indicator", DataType::Utf8, false),
        Field::new("timeframe", DataType::Utf8, false),
        Field::new("signal_candle_open", DataType::Float64, false),
        Field::new("signal_candle_high", DataType::Float64, false),
        Field::new("signal_candle_low", DataType::Float64, false),
        Field::new("signal_candle_close", DataType::Float64, false),
        Field::new("signal_candle_volume", DataType::Float64, false),
        Field::new("entry_reason", DataType::Utf8, false),
        Field::new("exit_reason", DataType::Utf8, false),
        Field::new("vix", DataType::Float64, false),
        Field::new("baiter_filter", DataType::Utf8, false),
        Field::new("tags_json", DataType::Utf8, false),
    ]));
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None)?;
    for rows in portfolio.closed_trades.chunks(65_536) {
        let symbols = StringArray::from_iter_values(rows.iter().map(|trade| trade.symbol.as_str()));
        let instruments =
            StringArray::from_iter_values(rows.iter().map(|trade| trade.instrument_key.as_str()));
        let entries = TimestampMillisecondArray::from_iter_values(
            rows.iter().map(|trade| trade.entry_time.timestamp_millis()),
        )
        .with_timezone("UTC");
        let exits = TimestampMillisecondArray::from_iter_values(
            rows.iter().map(|trade| trade.exit_time.timestamp_millis()),
        )
        .with_timezone("UTC");
        let qty = Int64Array::from_iter_values(rows.iter().map(|trade| trade.qty));
        let entry_price =
            Float64Array::from_iter_values(rows.iter().map(|trade| trade.entry_price));
        let exit_price = Float64Array::from_iter_values(rows.iter().map(|trade| trade.exit_price));
        let gross = Float64Array::from_iter_values(rows.iter().map(|trade| trade.pnl_gross));
        let costs = Float64Array::from_iter_values(rows.iter().map(|trade| trade.costs));
        let net = Float64Array::from_iter_values(rows.iter().map(|trade| trade.pnl_net));
        let reasons = StringArray::from_iter_values(rows.iter().map(|trade| trade.reason.as_str()));
        let tag_str = |trade: &Trade, key: &str| -> String {
            trade
                .tags
                .get(key)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned()
        };
        let tag_f64 = |trade: &Trade, key: &str| -> f64 {
            trade
                .tags
                .get(key)
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0)
        };
        let signal_indicator =
            StringArray::from_iter_values(rows.iter().map(|t| tag_str(t, "signal_indicator")));
        let timeframe = StringArray::from_iter_values(rows.iter().map(|t| tag_str(t, "timeframe")));
        let sig_o = Float64Array::from_iter_values(rows.iter().map(|t| tag_f64(t, "signal_candle_open")));
        let sig_h = Float64Array::from_iter_values(rows.iter().map(|t| tag_f64(t, "signal_candle_high")));
        let sig_l = Float64Array::from_iter_values(rows.iter().map(|t| tag_f64(t, "signal_candle_low")));
        let sig_c = Float64Array::from_iter_values(rows.iter().map(|t| tag_f64(t, "signal_candle_close")));
        let sig_v = Float64Array::from_iter_values(rows.iter().map(|t| tag_f64(t, "signal_candle_volume")));
        let entry_reason =
            StringArray::from_iter_values(rows.iter().map(|t| tag_str(t, "entry_reason")));
        let exit_reason = StringArray::from_iter_values(rows.iter().map(|t| {
            t.tags
                .get("exit_reason")
                .and_then(|v| v.as_str())
                .unwrap_or(t.reason.as_str())
                .to_owned()
        }));
        let vix = Float64Array::from_iter_values(rows.iter().map(|t| tag_f64(t, "vix")));
        let baiter_filter =
            StringArray::from_iter_values(rows.iter().map(|t| tag_str(t, "baiter_filter")));
        let tags_json = StringArray::from_iter_values(
            rows.iter()
                .map(|t| serde_json::to_string(&t.tags).unwrap_or_else(|_| "{}".to_owned())),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(symbols),
                Arc::new(instruments),
                Arc::new(entries),
                Arc::new(exits),
                Arc::new(qty),
                Arc::new(entry_price),
                Arc::new(exit_price),
                Arc::new(gross),
                Arc::new(costs),
                Arc::new(net),
                Arc::new(reasons),
                Arc::new(signal_indicator),
                Arc::new(timeframe),
                Arc::new(sig_o),
                Arc::new(sig_h),
                Arc::new(sig_l),
                Arc::new(sig_c),
                Arc::new(sig_v),
                Arc::new(entry_reason),
                Arc::new(exit_reason),
                Arc::new(vix),
                Arc::new(baiter_filter),
                Arc::new(tags_json),
            ],
        )?;
        writer.write(&batch)?;
    }
    writer.close()?;
    Ok(())
}

fn sha256(path: &Path) -> Result<String, OutputError> {
    Ok(format!("{:x}", Sha256::digest(fs::read(path)?)))
}

fn read_equity(path: &Path) -> Result<Vec<(DateTime<Utc>, f64)>, OutputError> {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let mut rows = Vec::new();
    for batch in &mut reader {
        let batch = batch?;
        let timestamps = batch
            .column_by_name("timestamp")
            .and_then(|array| array.as_any().downcast_ref::<TimestampMillisecondArray>())
            .ok_or(OutputError::InvalidArtifact)?;
        let equity = batch
            .column_by_name("equity")
            .and_then(|array| array.as_any().downcast_ref::<Float64Array>())
            .ok_or(OutputError::InvalidArtifact)?;
        for index in 0..batch.num_rows() {
            let timestamp = DateTime::<Utc>::from_timestamp_millis(timestamps.value(index))
                .ok_or(OutputError::InvalidArtifact)?;
            rows.push((timestamp, equity.value(index)));
        }
    }
    Ok(rows)
}

pub fn read_trades(path: &Path) -> Result<Vec<Trade>, OutputError> {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let mut trades = Vec::new();
    for batch in &mut reader {
        let batch = batch?;
        let symbols = string_column(&batch, "symbol")?;
        let instruments = string_column(&batch, "instrument_key")?;
        let entries = timestamp_column(&batch, "entry_time")?;
        let exits = timestamp_column(&batch, "exit_time")?;
        let qty = batch
            .column_by_name("qty")
            .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
            .ok_or(OutputError::InvalidArtifact)?;
        let entry_price = float_column(&batch, "entry_price")?;
        let exit_price = float_column(&batch, "exit_price")?;
        let gross = float_column(&batch, "pnl_gross")?;
        let costs = float_column(&batch, "costs")?;
        let net = float_column(&batch, "pnl_net")?;
        let reasons = string_column(&batch, "reason")?;
        let tags_json_col = batch
            .column_by_name("tags_json")
            .and_then(|array| array.as_any().downcast_ref::<StringArray>());
        for index in 0..batch.num_rows() {
            let tags: BTreeMap<String, Value> = tags_json_col
                .and_then(|col| serde_json::from_str(col.value(index)).ok())
                .unwrap_or_default();
            trades.push(Trade {
                symbol: symbols.value(index).to_owned(),
                instrument_key: instruments.value(index).to_owned(),
                entry_time: DateTime::<Utc>::from_timestamp_millis(entries.value(index))
                    .ok_or(OutputError::InvalidArtifact)?,
                exit_time: DateTime::<Utc>::from_timestamp_millis(exits.value(index))
                    .ok_or(OutputError::InvalidArtifact)?,
                qty: qty.value(index),
                entry_price: entry_price.value(index),
                exit_price: exit_price.value(index),
                pnl_gross: gross.value(index),
                costs: costs.value(index),
                pnl_net: net.value(index),
                reason: reasons.value(index).to_owned(),
                tags,
            });
        }
    }
    Ok(trades)
}

fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray, OutputError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<StringArray>())
        .ok_or(OutputError::InvalidArtifact)
}

fn float_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Float64Array, OutputError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<Float64Array>())
        .ok_or(OutputError::InvalidArtifact)
}

fn timestamp_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a TimestampMillisecondArray, OutputError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<TimestampMillisecondArray>())
        .ok_or(OutputError::InvalidArtifact)
}

fn redact_secrets(value: Value) -> Value {
    match value {
        Value::Object(entries) => {
            let mut sanitized = Map::new();
            for (key, value) in entries {
                let normalized = key.to_ascii_lowercase().replace(['-', '_'], "");
                let value = if ["token", "apikey", "authorization", "secret", "credential"]
                    .iter()
                    .any(|needle| normalized.contains(needle))
                {
                    Value::String("[REDACTED]".into())
                } else {
                    redact_secrets(value)
                };
                sanitized.insert(key, value);
            }
            Value::Object(sanitized)
        }
        Value::Array(values) => Value::Array(values.into_iter().map(redact_secrets).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bhav_engine::{metrics::compute_metrics, portfolio::Portfolio};

    #[test]
    fn trades_parquet_roundtrips_signal_and_candle_tags() {
        let dir = tempfile::tempdir().expect("tempdir");
        let writer = ResultWriter::new(dir.path());
        let mut p = Portfolio::new(10_000.0, IndianCostModel::flat_10());
        let ts = DateTime::from_timestamp(1_700_000_000, 0).expect("ts");
        p.open("OPT1", "OPT1", 75, 90.0, ts, true, Some(24000), Some("CE".into()))
            .expect("open");
        let mut tags = BTreeMap::new();
        tags.insert("signal_indicator".to_owned(), serde_json::json!("fs_ut_bot"));
        tags.insert("timeframe".to_owned(), serde_json::json!("1m"));
        tags.insert("signal_candle_open".to_owned(), serde_json::json!(24010.0));
        tags.insert("signal_candle_high".to_owned(), serde_json::json!(24025.0));
        tags.insert("signal_candle_low".to_owned(), serde_json::json!(24005.0));
        tags.insert("signal_candle_close".to_owned(), serde_json::json!(24020.0));
        tags.insert("signal_candle_volume".to_owned(), serde_json::json!(12500.0));
        tags.insert("entry_reason".to_owned(), serde_json::json!("ut_flip_up"));
        tags.insert("vix".to_owned(), serde_json::json!(13.45));
        tags.insert("baiter_filter".to_owned(), serde_json::json!("sweep_reclaim"));
        p.set_position_tags("OPT1", tags);
        p.close("OPT1", 93.0, ts, "tp_hit", false, None).expect("close");

        let metrics = compute_metrics(&p);
        writer
            .write("run_tags", &p, &metrics, "fast_scalp", serde_json::json!({}))
            .expect("write");
        let loaded = writer.read("run_tags").expect("read");
        let t = &loaded.trades[0];
        assert_eq!(t.tags.get("signal_indicator").and_then(|v| v.as_str()), Some("fs_ut_bot"));
        assert_eq!(t.tags.get("timeframe").and_then(|v| v.as_str()), Some("1m"));
        assert_eq!(t.tags.get("signal_candle_close").and_then(|v| v.as_f64()), Some(24020.0));
        assert_eq!(t.tags.get("vix").and_then(|v| v.as_f64()), Some(13.45));
        assert_eq!(t.tags.get("exit_reason").and_then(|v| v.as_str()), Some("tp_hit"));
    }

    #[test]
    fn read_trades_parquet_handles_legacy_schema_without_new_columns() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("legacy_trades.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8, false),
            Field::new("instrument_key", DataType::Utf8, false),
            Field::new("entry_time", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), false),
            Field::new("exit_time", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), false),
            Field::new("qty", DataType::Int64, false),
            Field::new("entry_price", DataType::Float64, false),
            Field::new("exit_price", DataType::Float64, false),
            Field::new("pnl_gross", DataType::Float64, false),
            Field::new("costs", DataType::Float64, false),
            Field::new("pnl_net", DataType::Float64, false),
            Field::new("reason", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["OPT1"])),
                Arc::new(StringArray::from(vec!["OPT1"])),
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_000i64]).with_timezone("UTC")),
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_060_000i64]).with_timezone("UTC")),
                Arc::new(Int64Array::from(vec![75i64])),
                Arc::new(Float64Array::from(vec![90.0])),
                Arc::new(Float64Array::from(vec![92.0])),
                Arc::new(Float64Array::from(vec![150.0])),
                Arc::new(Float64Array::from(vec![25.0])),
                Arc::new(Float64Array::from(vec![125.0])),
                Arc::new(StringArray::from(vec!["tp_hit"])),
            ],
        )
        .expect("batch");
        let mut w = ArrowWriter::try_new(File::create(&path).expect("create"), schema, None).expect("writer");
        w.write(&batch).expect("write");
        w.close().expect("close");

        let trades = read_trades(&path).expect("read legacy trades");
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].reason, "tp_hit");
        assert!(trades[0].tags.is_empty());
    }
}
