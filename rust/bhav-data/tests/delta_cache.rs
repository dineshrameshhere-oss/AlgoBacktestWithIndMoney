#![cfg(feature = "delta-cache")]

use std::{collections::BTreeMap, path::PathBuf};

use bhav_data::{
    client::CandleBatch,
    delta_cache::{DeltaCacheError, DeltaCandleCache},
    market_data::{Candle, ParsedCandleResponse},
    planner::RequestWindow,
};
use chrono::{NaiveDate, TimeZone, Utc};
use deltalake::{FilterOp, FilterValue, open_table};
use url::Url;

fn test_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "bhav-delta-{}-{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    ))
}

fn batch(candles: Vec<Candle>, omitted: Vec<String>) -> CandleBatch {
    CandleBatch {
        window: RequestWindow {
            start: NaiveDate::from_ymd_opt(2024, 1, 2).unwrap(),
            end_exclusive: NaiveDate::from_ymd_opt(2024, 1, 4).unwrap(),
        },
        interval: "1minute".into(),
        requested_ids: vec!["NSE:TEST".into()],
        data: ParsedCandleResponse {
            candles: BTreeMap::from([("NSE:TEST".into(), candles)]),
            omitted_keys: omitted,
        },
    }
}

#[tokio::test]
async fn cache_commits_data_and_coverage_and_rejects_missing_keys() {
    let path = test_path();
    let cache = DeltaCandleCache::new(&path);
    let candle = Candle {
        timestamp_utc: Utc.with_ymd_and_hms(2024, 1, 2, 4, 0, 0).unwrap(),
        open: 10.0,
        high: 12.0,
        low: 9.0,
        close: 11.0,
        volume: 100,
    };
    cache
        .append_batch(&batch(vec![candle], vec![]))
        .await
        .unwrap();
    let replacement = Candle {
        timestamp_utc: Utc.with_ymd_and_hms(2024, 1, 2, 4, 0, 0).unwrap(),
        open: 10.0,
        high: 13.0,
        low: 9.0,
        close: 12.0,
        volume: 120,
    };
    cache
        .append_batch(&batch(vec![replacement], vec![]))
        .await
        .unwrap();
    let url = Url::from_directory_path(&path).unwrap();
    let table = open_table(url.clone()).await.unwrap();
    assert_eq!(table.version(), Some(2));

    let writer_two = DeltaCandleCache::new(&path);
    let left = batch(
        vec![Candle {
            timestamp_utc: Utc.with_ymd_and_hms(2024, 1, 2, 4, 0, 0).unwrap(),
            open: 10.0,
            high: 14.0,
            low: 9.0,
            close: 13.0,
            volume: 130,
        }],
        vec![],
    );
    let right = batch(
        vec![Candle {
            timestamp_utc: Utc.with_ymd_and_hms(2024, 1, 2, 4, 0, 0).unwrap(),
            open: 10.0,
            high: 15.0,
            low: 9.0,
            close: 14.0,
            volume: 140,
        }],
        vec![],
    );
    let (left_result, right_result) =
        tokio::join!(cache.append_batch(&left), writer_two.append_batch(&right));
    assert!(
        left_result.is_ok() && right_result.is_ok(),
        "local Delta refresh writers serialize and both finish"
    );
    let table = open_table(url.clone()).await.unwrap();
    let files = table
        .get_files_by_partitions(&[
            ("provider", FilterOp::Eq, FilterValue::Scalar("INDstocks")),
            ("instrument", FilterOp::Eq, FilterValue::Scalar("NSE:TEST")),
            ("interval", FilterOp::Eq, FilterValue::Scalar("1minute")),
            (
                "trading_date",
                FilterOp::Eq,
                FilterValue::Scalar("2024-01-02"),
            ),
        ])
        .await
        .unwrap();
    assert_eq!(
        files.len(),
        1,
        "concurrent refreshes leave one active daily file"
    );
    let files = table
        .get_files_by_partitions(&[
            ("provider", FilterOp::Eq, FilterValue::Scalar("INDstocks")),
            ("instrument", FilterOp::Eq, FilterValue::Scalar("NSE:TEST")),
            ("interval", FilterOp::Eq, FilterValue::Scalar("1minute")),
            (
                "trading_date",
                FilterOp::Eq,
                FilterValue::Scalar("2024-01-02"),
            ),
        ])
        .await
        .unwrap();
    assert_eq!(files.len(), 1, "refresh replaces the daily partition");
    let cached = cache
        .load_range(
            "NSE:TEST",
            "1minute",
            NaiveDate::from_ymd_opt(2024, 1, 2).unwrap(),
            NaiveDate::from_ymd_opt(2024, 1, 3).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cached.candles.len(), 1);
    assert!([13.0, 14.0].contains(&cached.candles[0].close));
    assert_eq!(
        cached.coverage[&NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()].as_str(),
        "present"
    );
    assert_eq!(
        cached.coverage[&NaiveDate::from_ymd_opt(2024, 1, 3).unwrap()].as_str(),
        "empty"
    );

    let error = cache
        .append_batch(&batch(vec![], vec!["NSE:TEST".into()]))
        .await
        .unwrap_err();
    assert!(matches!(error, DeltaCacheError::MissingCoverage(_)));
    let table = open_table(url).await.unwrap();
    assert_eq!(table.version(), Some(4));
}
