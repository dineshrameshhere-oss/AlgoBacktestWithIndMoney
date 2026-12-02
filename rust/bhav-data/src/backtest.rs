//! Incremental backtest consumption of provider batches.
//!
//! The strategy callback is synchronous and runs once per candle. Data acquisition remains
//! asynchronous; progress is emitted after each provider batch, avoiding a five-year in-memory
//! candle collection before the first result is available.

use std::collections::BTreeMap;

use async_stream::try_stream;
use chrono::{DateTime, Utc};
use futures_core::Stream;
use futures_util::StreamExt;
use thiserror::Error;

use crate::{
    client::{CandleBatch, IndstocksError},
    market_data::Candle,
};

#[derive(Clone, Debug, PartialEq)]
pub struct CandleEvent<'a> {
    pub instrument: &'a str,
    pub candle: &'a Candle,
}

/// Strategy logic consumes candles in deterministic timestamp/instrument order.
pub trait StreamingStrategy {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_candle(&mut self, event: CandleEvent<'_>) -> Result<(), Self::Error>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BacktestProgress {
    pub completed_batches: u64,
    pub processed_candles: u64,
    pub through_utc: Option<DateTime<Utc>>,
    /// Number of requested series with no candle rows in this successful batch.
    pub empty_series: usize,
}

#[derive(Debug, Error)]
pub enum BacktestStreamError<E: std::error::Error + 'static> {
    #[error(transparent)]
    Data(#[from] IndstocksError),
    #[error("strategy failed: {0}")]
    Strategy(#[source] E),
}

/// Consume a provider stream and yield progress as soon as each request window has been
/// processed. Batches are required to be chronological; a violated order is rejected rather than
/// silently replaying stateful strategy logic out of order.
pub fn run_streaming<S>(
    batches: impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send + 'static,
    mut strategy: S,
) -> impl Stream<Item = Result<BacktestProgress, BacktestStreamError<S::Error>>> + Send
where
    S: StreamingStrategy + Send + 'static,
{
    try_stream! {
        futures_util::pin_mut!(batches);
        let mut completed_batches = 0_u64;
        let mut processed_candles = 0_u64;
        let mut last_timestamp = None;

        while let Some(batch) = batches.next().await {
            let batch = batch.map_err(BacktestStreamError::Data)?;
            if let Some(id) = batch.data.omitted_keys.first() {
                Err(BacktestStreamError::Data(IndstocksError::MissingResponseKey(id.clone())))?;
            }

            let mut rows: Vec<(&str, &Candle)> = batch.data.candles
                .iter()
                .flat_map(|(id, candles)| candles.iter().map(move |candle| (id.as_str(), candle)))
                .collect();
            rows.sort_by(|(id_a, a), (id_b, b)| a.timestamp_utc.cmp(&b.timestamp_utc).then_with(|| id_a.cmp(id_b)));

            let mut through_utc = None;
            for (instrument, candle) in rows {
                if last_timestamp.is_some_and(|last| candle.timestamp_utc < last) {
                    Err(BacktestStreamError::Data(IndstocksError::OutOfOrderBatch))?;
                }
                strategy.on_candle(CandleEvent { instrument, candle }).map_err(BacktestStreamError::Strategy)?;
                last_timestamp = Some(candle.timestamp_utc);
                through_utc = Some(candle.timestamp_utc);
                processed_candles += 1;
            }
            completed_batches += 1;
            let empty_series = batch.data.candles.values().filter(|candles| candles.is_empty()).count();
            yield BacktestProgress { completed_batches, processed_candles, through_utc, empty_series };
        }
    }
}

/// A small reference strategy useful to validate callback counts and candle ordering.
#[derive(Default)]
pub struct CandleCounter {
    pub count: u64,
    pub last_by_instrument: BTreeMap<String, DateTime<Utc>>,
}

impl StreamingStrategy for CandleCounter {
    type Error = std::convert::Infallible;

    fn on_candle(&mut self, event: CandleEvent<'_>) -> Result<(), Self::Error> {
        self.count += 1;
        self.last_by_instrument
            .insert(event.instrument.to_owned(), event.candle.timestamp_utc);
        Ok(())
    }
}
