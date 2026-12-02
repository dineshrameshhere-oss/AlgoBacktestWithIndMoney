use std::{collections::BTreeMap, env};

use bhav_data::client::IndstocksClient;
use chrono::NaiveDate;
use futures_util::StreamExt;

/// Read-only smoke test for a deliberately bounded request (one index, one session).
/// Run explicitly with INDSTOCKS_TOKEN set; never logs the token.
#[tokio::test]
#[ignore = "requires a live INDstocks token; performs one read-only historical request"]
async fn live_index_fetch_reports_unavailable_signal_coverage_without_treating_it_as_empty() {
    let token = env::var("INDSTOCKS_TOKEN").expect("INDSTOCKS_TOKEN must be set");
    let client = IndstocksClient::new(&token).unwrap();
    let start = NaiveDate::from_ymd_opt(2025, 3, 3).unwrap();
    let end = NaiveDate::from_ymd_opt(2025, 3, 7).unwrap();
    let mut batches = Box::pin(
        client
            .stream_index_range("NSE_INDEX|Nifty 50", "1minute", start, end)
            .await
            .unwrap(),
    );
    let mut counts = BTreeMap::<NaiveDate, usize>::new();
    let mut resolved = String::new();
    while let Some(batch) = batches.next().await {
        let batch = batch.unwrap();
        resolved.clone_from(&batch.requested_ids[0]);
        let candle_count = batch.data.candles.values().map(Vec::len).sum::<usize>();
        if candle_count == 0 {
            assert_eq!(batch.data.omitted_keys, batch.requested_ids);
        } else {
            assert!(batch.data.omitted_keys.is_empty());
        }
        for candle in batch.data.candles.values().flatten() {
            let date = candle
                .timestamp_utc
                .with_timezone(&chrono_tz::Asia::Kolkata)
                .date_naive();
            *counts.entry(date).or_default() += 1;
        }
    }
    assert!(batches.next().await.is_none());

    let mut daily = Box::pin(
        client
            .stream_index_range("NSE_INDEX|Nifty 50", "1day", start, end)
            .await
            .unwrap(),
    );
    let mut daily_counts = BTreeMap::<NaiveDate, usize>::new();
    while let Some(batch) = daily.next().await {
        let batch = batch.unwrap();
        let candle_count = batch.data.candles.values().map(Vec::len).sum::<usize>();
        if candle_count == 0 {
            assert_eq!(batch.data.omitted_keys, batch.requested_ids);
        } else {
            assert!(batch.data.omitted_keys.is_empty());
        }
        for candle in batch.data.candles.values().flatten() {
            let date = candle
                .timestamp_utc
                .with_timezone(&chrono_tz::Asia::Kolkata)
                .date_naive();
            *daily_counts.entry(date).or_default() += 1;
        }
    }
    println!(
        "resolved_scrip_code={resolved} 1minute_daily_counts={counts:?} 1day_daily_counts={daily_counts:?}"
    );
    assert!(daily.next().await.is_none());
}
