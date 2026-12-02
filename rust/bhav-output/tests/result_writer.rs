use std::fs::File;

use arrow_array::RecordBatchReader;
use bhav_engine::{
    metrics::compute_metrics,
    portfolio::{IndianCostModel, Portfolio},
};
use bhav_output::ResultWriter;
use chrono::{TimeZone, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::json;

fn fixture() -> Portfolio<IndianCostModel> {
    let mut portfolio = Portfolio::new(1_000.0, IndianCostModel::default());
    let start = Utc.with_ymd_and_hms(2025, 8, 1, 4, 15, 0).unwrap();
    portfolio.mark(start, &Default::default());
    portfolio
        .open("NSE_TEST", "TEST", 1, 100.0, start, false, None, None)
        .unwrap();
    portfolio
        .close("NSE_TEST", 110.0, start, "target", false, None)
        .unwrap();
    portfolio.mark(start + chrono::Duration::minutes(1), &Default::default());
    portfolio
}

#[test]
fn writes_parquet_json_and_a_redacted_manifest_as_one_run_directory() {
    let temp = tempfile::tempdir().unwrap();
    let portfolio = fixture();
    let metrics = compute_metrics(&portfolio);
    let dir = ResultWriter::new(temp.path())
        .write(
            "run-1",
            &portfolio,
            &metrics,
            "smoke",
            json!({"capital":1000,"api_token":"secret-test-token"}),
        )
        .unwrap();

    assert!(dir.join("trades.parquet").exists());
    assert!(dir.join("equity_curve.parquet").exists());
    assert!(dir.join("metrics.json").exists());
    let manifest = std::fs::read_to_string(dir.join("manifest.json")).unwrap();
    assert!(!manifest.contains("secret-test-token"));
    assert!(manifest.contains("[REDACTED]"));

    let trades =
        ParquetRecordBatchReaderBuilder::try_new(File::open(dir.join("trades.parquet")).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
            .map(|batch| batch.num_rows())
            .sum::<usize>();
    let equity = ParquetRecordBatchReaderBuilder::try_new(
        File::open(dir.join("equity_curve.parquet")).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .map(Result::unwrap)
    .map(|batch| batch.num_rows())
    .sum::<usize>();
    assert_eq!(trades, 1);
    assert_eq!(equity, 2);

    let saved_metrics: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("metrics.json")).unwrap()).unwrap();
    assert_eq!(saved_metrics["total_trades"], 1);
    let saved_manifest: serde_json::Value = serde_json::from_str(&manifest).unwrap();
    assert!(
        saved_manifest["checksums"]["metrics_sha256"]
            .as_str()
            .unwrap()
            .len()
            == 64
    );
    let artifacts = ResultWriter::new(temp.path()).read("run-1").unwrap();
    assert_eq!(artifacts.metrics, metrics);
    assert_eq!(artifacts.trades, portfolio.closed_trades);
    assert_eq!(artifacts.equity_curve, portfolio.equity_curve);
}

#[test]
fn reader_rejects_artifacts_changed_after_manifest_publication() {
    let temp = tempfile::tempdir().unwrap();
    let portfolio = fixture();
    let metrics = compute_metrics(&portfolio);
    let dir = ResultWriter::new(temp.path())
        .write("tamper", &portfolio, &metrics, "smoke", json!({}))
        .unwrap();
    std::fs::write(dir.join("metrics.json"), b"{}").unwrap();
    assert!(matches!(
        ResultWriter::new(temp.path()).read("tamper"),
        Err(bhav_output::OutputError::ChecksumMismatch("metrics"))
    ));
}

#[test]
fn rejects_path_traversal_and_duplicate_run_ids() {
    let temp = tempfile::tempdir().unwrap();
    let portfolio = fixture();
    let metrics = compute_metrics(&portfolio);
    let writer = ResultWriter::new(temp.path());
    assert!(
        writer
            .write("../escape", &portfolio, &metrics, "smoke", json!({}))
            .is_err()
    );
    writer
        .write("same", &portfolio, &metrics, "smoke", json!({}))
        .unwrap();
    assert!(
        writer
            .write("same", &portfolio, &metrics, "smoke", json!({}))
            .is_err()
    );
}

#[test]
fn zero_trade_runs_still_publish_readable_empty_parquet_artifacts() {
    let temp = tempfile::tempdir().unwrap();
    let portfolio = Portfolio::new(1_000.0, IndianCostModel::default());
    let metrics = compute_metrics(&portfolio);
    let dir = ResultWriter::new(temp.path())
        .write("empty", &portfolio, &metrics, "smoke", json!({}))
        .unwrap();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(dir.join("trades.parquet")).unwrap())
            .unwrap()
            .build()
            .unwrap();
    assert_eq!(reader.schema().fields().len(), 11);
    assert_eq!(reader.count(), 0);
}
