use std::collections::BTreeMap;

use bhav_data::{
    backtest::{CandleCounter, run_streaming},
    client::{CandleBatch, IndstocksError},
    market_data::{Candle, ParsedCandleResponse},
    planner::RequestWindow,
};
use chrono::{Datelike, NaiveDate, TimeZone, Timelike, Utc};
use futures_util::{StreamExt, stream};

fn batch(day: u32, timestamps: &[u32]) -> CandleBatch {
    let start = NaiveDate::from_ymd_opt(2024, 1, day).unwrap();
    let next = start.succ_opt().unwrap();
    CandleBatch {
        window: RequestWindow {
            start,
            end_exclusive: next,
        },
        interval: "1minute".into(),
        requested_ids: vec!["NSE:TEST".into()],
        data: ParsedCandleResponse {
            candles: BTreeMap::from([(
                "NSE:TEST".into(),
                timestamps
                    .iter()
                    .map(|minute| Candle {
                        timestamp_utc: Utc.with_ymd_and_hms(2024, 1, day, 4, *minute, 0).unwrap(),
                        open: 1.0,
                        high: 1.0,
                        low: 1.0,
                        close: 1.0,
                        volume: 1,
                    })
                    .collect(),
            )]),
            omitted_keys: vec![],
        },
    }
}

#[tokio::test]
async fn backtest_processes_each_batch_and_emits_progress_incrementally() {
    let source = stream::iter(vec![
        Ok::<_, IndstocksError>(batch(2, &[0, 1])),
        Ok(batch(3, &[0])),
    ]);
    let mut updates = Box::pin(run_streaming(source, CandleCounter::default()));

    let first = updates.next().await.unwrap().unwrap();
    assert_eq!(first.completed_batches, 1);
    assert_eq!(first.processed_candles, 2);
    assert_eq!(first.through_utc.unwrap().minute(), 1);

    let second = updates.next().await.unwrap().unwrap();
    assert_eq!(second.completed_batches, 2);
    assert_eq!(second.processed_candles, 3);
    assert_eq!(second.through_utc.unwrap().day(), 3);
    assert!(updates.next().await.is_none());
}
