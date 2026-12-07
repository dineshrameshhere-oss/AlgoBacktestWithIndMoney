//! Bounded, incremental candle replay with strategy state preserved across batches.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use async_stream::try_stream;
use bhav_data::{
    client::{CandleBatch, IndstocksError},
    market_data::Candle,
};
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use chrono_tz::Asia::Kolkata;
use futures_core::Stream;
use futures_util::StreamExt;
use thiserror::Error;

use crate::portfolio::{IndianCostModel, OppositeSideError, Portfolio, Position};

#[derive(Clone, Debug)]
pub struct BacktestConfig {
    pub starting_capital: f64,
    pub cost_model: IndianCostModel,
    pub square_off_time: NaiveTime,
}

impl Default for BacktestConfig {
    fn default() -> Self {
        Self {
            starting_capital: 500_000.0,
            cost_model: IndianCostModel::default(),
            square_off_time: NaiveTime::from_hms_opt(15, 15, 0).expect("valid time"),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StrategyBar {
    pub instrument: String,
    pub candle: Candle,
    pub trading_date: NaiveDate,
}

#[derive(Debug, Error)]
pub enum StrategyOrderError {
    #[error("orders are disabled during warmup or after square-off")]
    OrdersDisabled,
    #[error("quantity must be nonzero")]
    ZeroQuantity,
    #[error(transparent)]
    OppositeSide(#[from] OppositeSideError),
}

pub struct StrategyContext<'a> {
    pub bar: &'a StrategyBar,
    pub allow_new_orders: bool,
    pub portfolio: &'a mut Portfolio<IndianCostModel>,
    last_prices: &'a BTreeMap<String, f64>,
    option_intents: &'a mut Vec<OptionIntent>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum OptionIntent {
    BuyAtm {
        underlying_key: String,
        option_type: String,
        strike_offset: i64,
        lots: i64,
        lot_size: i64,
        reference_price: f64,
        /// When set, fills outside [min, max] are rejected before a position opens.
        premium_band: Option<(f64, f64)>,
        tags: BTreeMap<String, serde_json::Value>,
    },
    Close {
        instrument_key: String,
        reason: String,
        /// Extra diagnostic tags merged into the position before it is closed.
        tags: BTreeMap<String, serde_json::Value>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct OptionFill {
    pub instrument_key: String,
    pub symbol: String,
    pub price: f64,
    pub strike: i64,
    pub option_type: String,
}

pub type OptionExecutionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<OptionFill>, String>> + Send + 'a>>;
pub type OptionMarksFuture<'a> =
    Pin<Box<dyn Future<Output = Result<BTreeMap<String, f64>, String>> + Send + 'a>>;

#[derive(Clone, Debug, PartialEq)]
pub enum OptionOrderResult {
    Filled { intent: OptionIntent },
    Rejected { intent: OptionIntent },
}

/// An async host resolves instruments and fetches option candles outside strategy callbacks.
/// Returning `None` means a valid contract had no eligible candle at the signal timestamp.
pub trait OptionExecutor: Send {
    fn execute<'a>(
        &'a mut self,
        intent: OptionIntent,
        bar: &'a StrategyBar,
    ) -> OptionExecutionFuture<'a>;

    fn marks<'a>(
        &'a mut self,
        _positions: Vec<Position>,
        _bar: &'a StrategyBar,
    ) -> OptionMarksFuture<'a> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }
}

impl StrategyContext<'_> {
    /// Enter the current signal instrument at this bar's close, with quantity signed by side.
    pub fn order(&mut self, qty: i64) -> Result<(), StrategyOrderError> {
        if !self.allow_new_orders {
            return Err(StrategyOrderError::OrdersDisabled);
        }
        if qty == 0 {
            return Err(StrategyOrderError::ZeroQuantity);
        }
        self.portfolio.open(
            self.bar.instrument.clone(),
            self.bar.instrument.clone(),
            qty,
            self.bar.candle.close,
            self.bar.candle.timestamp_utc,
            false,
            None,
            None,
        )?;
        Ok(())
    }

    pub fn close(&mut self, instrument: &str, reason: &str) {
        if self
            .portfolio
            .positions
            .get(instrument)
            .is_some_and(|position| position.is_option)
        {
            self.option_intents.push(OptionIntent::Close {
                instrument_key: instrument.to_owned(),
                reason: reason.to_owned(),
                tags: BTreeMap::new(),
            });
            return;
        }
        if let Some(price) = self.last_prices.get(instrument) {
            self.portfolio.close(
                instrument,
                *price,
                self.bar.candle.timestamp_utc,
                reason,
                false,
                None,
            );
        }
    }

    /// Close an option position, merging extra diagnostic tags into the closed trade.
    pub fn close_option_tagged(
        &mut self,
        instrument: &str,
        reason: &str,
        tags: BTreeMap<String, serde_json::Value>,
    ) {
        if self
            .portfolio
            .positions
            .get(instrument)
            .is_some_and(|position| position.is_option)
        {
            self.option_intents.push(OptionIntent::Close {
                instrument_key: instrument.to_owned(),
                reason: reason.to_owned(),
                tags,
            });
            return;
        }
        self.close(instrument, reason);
    }

    pub fn close_all(&mut self, reason: &str) {
        let positions = self.portfolio.positions.keys().cloned().collect::<Vec<_>>();
        for instrument in positions {
            self.close(&instrument, reason);
        }
    }

    /// Latest option premium mark for an open position, as of the current bar.
    pub fn mark_price(&self, instrument: &str) -> Option<f64> {
        self.last_prices.get(instrument).copied()
    }

    /// Queue a long option request. The host resolves the expiry/strike and price after this
    /// callback, without network or filesystem work inside user strategy code.
    pub fn buy_option(
        &mut self,
        underlying_key: impl Into<String>,
        option_type: impl Into<String>,
        strike_offset: i64,
        lots: i64,
        lot_size: i64,
        reference_price: f64,
    ) -> Result<(), StrategyOrderError> {
        if !self.allow_new_orders {
            return Err(StrategyOrderError::OrdersDisabled);
        }
        if lots == 0 || lot_size <= 0 {
            return Err(StrategyOrderError::ZeroQuantity);
        }
        let option_type = option_type.into();
        if !matches!(option_type.as_str(), "CE" | "PE")
            || !reference_price.is_finite()
            || reference_price <= 0.0
        {
            return Err(StrategyOrderError::ZeroQuantity);
        }
        self.option_intents.push(OptionIntent::BuyAtm {
            underlying_key: underlying_key.into(),
            option_type,
            strike_offset,
            lots,
            lot_size,
            reference_price,
            premium_band: None,
            tags: BTreeMap::new(),
        });
        Ok(())
    }

    /// Queue a long option request that is only filled when the premium is inside the band.
    pub fn buy_option_banded(
        &mut self,
        underlying_key: impl Into<String>,
        option_type: impl Into<String>,
        strike_offset: i64,
        lots: i64,
        lot_size: i64,
        reference_price: f64,
        premium_band: Option<(f64, f64)>,
    ) -> Result<(), StrategyOrderError> {
        self.buy_option(underlying_key, option_type, strike_offset, lots, lot_size, reference_price)?;
        if let Some(OptionIntent::BuyAtm { premium_band: band, .. }) = self.option_intents.last_mut() {
            *band = premium_band;
        }
        Ok(())
    }

    /// Queue a banded option entry with structured trade tags propagated into `Trade.tags`.
    #[allow(clippy::too_many_arguments)]
    pub fn buy_option_banded_tagged(
        &mut self,
        underlying_key: impl Into<String>,
        option_type: impl Into<String>,
        strike_offset: i64,
        lots: i64,
        lot_size: i64,
        reference_price: f64,
        premium_band: Option<(f64, f64)>,
        tags: BTreeMap<String, serde_json::Value>,
    ) -> Result<(), StrategyOrderError> {
        self.buy_option_banded(
            underlying_key,
            option_type,
            strike_offset,
            lots,
            lot_size,
            reference_price,
            premium_band,
        )?;
        if let Some(OptionIntent::BuyAtm { tags: intent_tags, .. }) = self.option_intents.last_mut() {
            *intent_tags = tags;
        }
        Ok(())
    }
}

pub trait Strategy: Send + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_start(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        Ok(())
    }
    fn on_day_start(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        Ok(())
    }
    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error>;
    fn on_day_end(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        Ok(())
    }
    fn on_end(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        Ok(())
    }
    fn on_option_order(&mut self, _result: OptionOrderResult) {}
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BacktestProgress {
    pub completed_batches: u64,
    pub processed_candles: u64,
    pub through_utc: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug)]
pub struct BacktestResult {
    pub processed_candles: u64,
    pub portfolio: Portfolio<IndianCostModel>,
}

#[derive(Clone, Debug)]
pub enum BacktestEvent {
    Progress(BacktestProgress),
    Completed(BacktestResult),
}

#[derive(Debug, Error)]
pub enum BacktestError<E: std::error::Error + 'static> {
    #[error(transparent)]
    Data(#[from] IndstocksError),
    #[error("INDstocks omitted requested signal series {0}")]
    MissingSignalSeries(String),
    #[error("provider batches arrived out of timestamp order")]
    OutOfOrder,
    #[error("strategy failed: {0}")]
    Strategy(#[source] E),
    #[error("option execution failed: {0}")]
    OptionExecution(String),
    #[error("no signal candles were returned for the requested range")]
    NoCandles,
}

/// Replay each bounded provider batch immediately. The strategy is called in timestamp order,
/// progress is emitted batch-by-batch, and a completion result is emitted only after the full
/// stream succeeds. An omitted requested signal key aborts the run without a completion event.
pub fn run_streaming<S>(
    batches: impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send,
    strategy: S,
    config: BacktestConfig,
) -> impl Stream<Item = Result<BacktestEvent, BacktestError<S::Error>>> + Send
where
    S: Strategy,
{
    run_streaming_with_options(batches, strategy, config, NoOptionExecutor)
}

/// Streaming replay with an asynchronous option host. Strategy callbacks only enqueue typed
/// requests; the host resolves/fetches contracts between callbacks, preserving exactly-once
/// strategy state transitions and backpressure from the data stream.
pub fn run_streaming_with_options<S, E>(
    batches: impl Stream<Item = Result<CandleBatch, IndstocksError>> + Send,
    mut strategy: S,
    config: BacktestConfig,
    mut option_executor: E,
) -> impl Stream<Item = Result<BacktestEvent, BacktestError<S::Error>>> + Send
where
    S: Strategy,
    E: OptionExecutor + 'static,
{
    try_stream! {
        futures_util::pin_mut!(batches);
        let mut portfolio = Portfolio::new(config.starting_capital, config.cost_model.clone());
        let mut last_timestamp = None;
        let mut current_day = None;
        let mut current_bar: Option<StrategyBar> = None;
        let mut last_prices = BTreeMap::new();
        let mut started = false;
        let mut processed_candles = 0_u64;
        let mut completed_batches = 0_u64;

        while let Some(batch) = batches.next().await {
            let batch = batch.map_err(BacktestError::Data)?;
            if let Some(id) = batch.data.omitted_keys.first() {
                Err(BacktestError::MissingSignalSeries(id.clone()))?;
            }
            let mut rows = batch.data.candles.iter()
                .flat_map(|(id, candles)| candles.iter().map(move |candle| (id, candle)))
                .collect::<Vec<_>>();
            rows.sort_by(|(id_a, a), (id_b, b)| a.timestamp_utc.cmp(&b.timestamp_utc).then_with(|| id_a.cmp(id_b)));
            let mut through_utc = None;

            for (instrument, candle) in rows {
                if last_timestamp.is_some_and(|last| candle.timestamp_utc < last) {
                    Err(BacktestError::OutOfOrder)?;
                }
                let local = candle.timestamp_utc.with_timezone(&Kolkata);
                let trading_date = local.date_naive();
                let allow_new_orders = local.time() < config.square_off_time;
                let bar = StrategyBar { instrument: instrument.clone(), candle: candle.clone(), trading_date };
                last_prices.insert(instrument.clone(), candle.close);

                if current_day.is_some_and(|day| day != trading_date) {
                    if let Some(previous) = current_bar.as_ref() {
                        let mut intents = Vec::new();
                        {
                            let mut ctx = StrategyContext { bar: previous, allow_new_orders: false, portfolio: &mut portfolio, last_prices: &last_prices, option_intents: &mut intents };
                            ctx.close_all("eod_square_off");
                            strategy.on_day_end(&mut ctx).map_err(BacktestError::Strategy)?;
                        }
                        process_option_intents(&mut strategy, &mut option_executor, intents, previous, &mut portfolio).await?;
                    }
                    current_day = None;
                }
                if current_day.is_none() {
                    current_day = Some(trading_date);
                    if !started {
                        let mut intents = Vec::new();
                        {
                            let mut ctx = StrategyContext { bar: &bar, allow_new_orders, portfolio: &mut portfolio, last_prices: &last_prices, option_intents: &mut intents };
                            strategy.on_start(&mut ctx).map_err(BacktestError::Strategy)?;
                        }
                        process_option_intents(&mut strategy, &mut option_executor, intents, &bar, &mut portfolio).await?;
                        started = true;
                    }
                    let mut intents = Vec::new();
                    {
                        let mut ctx = StrategyContext { bar: &bar, allow_new_orders, portfolio: &mut portfolio, last_prices: &last_prices, option_intents: &mut intents };
                        strategy.on_day_start(&mut ctx).map_err(BacktestError::Strategy)?;
                    }
                    process_option_intents(&mut strategy, &mut option_executor, intents, &bar, &mut portfolio).await?;
                }

                let open_options = portfolio
                    .positions
                    .values()
                    .filter(|position| position.is_option)
                    .cloned()
                    .collect();
                let option_marks = option_executor
                    .marks(open_options, &bar)
                    .await
                    .map_err(BacktestError::OptionExecution)?;
                last_prices.extend(option_marks);

                let mut intents = Vec::new();
                {
                    let mut ctx = StrategyContext { bar: &bar, allow_new_orders, portfolio: &mut portfolio, last_prices: &last_prices, option_intents: &mut intents };
                    if !allow_new_orders {
                        ctx.close_all("eod_square_off");
                    }
                    strategy.on_bar(&mut ctx).map_err(BacktestError::Strategy)?;
                }
                process_option_intents(&mut strategy, &mut option_executor, intents, &bar, &mut portfolio).await?;
                portfolio.mark(candle.timestamp_utc, &last_prices);
                current_bar = Some(bar);
                last_timestamp = Some(candle.timestamp_utc);
                through_utc = Some(candle.timestamp_utc);
                processed_candles += 1;
            }
            completed_batches += 1;
            yield BacktestEvent::Progress(BacktestProgress { completed_batches, processed_candles, through_utc });
        }

        if processed_candles == 0 {
            Err(BacktestError::NoCandles)?;
        }
        if let Some(last_bar) = current_bar.as_ref() {
            let mut intents = Vec::new();
            {
                let mut ctx = StrategyContext { bar: last_bar, allow_new_orders: false, portfolio: &mut portfolio, last_prices: &last_prices, option_intents: &mut intents };
                ctx.close_all("eod_square_off");
                strategy.on_day_end(&mut ctx).map_err(BacktestError::Strategy)?;
                strategy.on_end(&mut ctx).map_err(BacktestError::Strategy)?;
            }
            process_option_intents(&mut strategy, &mut option_executor, intents, last_bar, &mut portfolio).await?;
            portfolio.mark(last_bar.candle.timestamp_utc, &last_prices);
        }
        yield BacktestEvent::Completed(BacktestResult { processed_candles, portfolio });
    }
}

struct NoOptionExecutor;

impl OptionExecutor for NoOptionExecutor {
    fn execute<'a>(
        &'a mut self,
        _intent: OptionIntent,
        _bar: &'a StrategyBar,
    ) -> OptionExecutionFuture<'a> {
        Box::pin(async { Err("this replay has no option execution provider".to_owned()) })
    }
}

async fn process_option_intents<S, E>(
    strategy: &mut S,
    executor: &mut E,
    intents: Vec<OptionIntent>,
    bar: &StrategyBar,
    portfolio: &mut Portfolio<IndianCostModel>,
) -> Result<(), BacktestError<S::Error>>
where
    S: Strategy,
    E: OptionExecutor,
{
    for intent in intents {
        let fill = executor
            .execute(intent.clone(), bar)
            .await
            .map_err(BacktestError::OptionExecution)?;
        let filled = match (&intent, fill) {
            (OptionIntent::BuyAtm { lots, lot_size, premium_band, tags, .. }, Some(fill)) => {
                let qty = lots.checked_mul(*lot_size);
                let affordable =
                    qty.is_some_and(|qty| qty <= 0 || fill.price * qty as f64 <= portfolio.cash);
                let band_ok = premium_band.is_none_or(|(lo, hi)| fill.price >= lo && fill.price <= hi);
                if let Some(qty) = qty.filter(|qty| *qty != 0 && affordable)
                    && fill.price.is_finite()
                    && fill.price > 0.0
                    && band_ok
                {
                    let key = fill.instrument_key.clone();
                    if portfolio
                        .open(
                            fill.instrument_key,
                            fill.symbol,
                            qty,
                            fill.price,
                            bar.candle.timestamp_utc,
                            true,
                            Some(fill.strike),
                            Some(fill.option_type),
                        )
                        .is_ok()
                    {
                        if !tags.is_empty() {
                            portfolio.set_position_tags(&key, tags.clone());
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            (
                OptionIntent::Close {
                    instrument_key,
                    reason,
                    tags,
                },
                Some(fill),
            ) => {
                if !tags.is_empty() {
                    portfolio.set_position_tags(instrument_key, tags.clone());
                }
                portfolio
                    .close(
                        instrument_key,
                        fill.price,
                        bar.candle.timestamp_utc,
                        reason,
                        false,
                        None,
                    )
                    .is_some()
            }
            (_, None) => false,
        };
        let result = if filled {
            OptionOrderResult::Filled { intent }
        } else {
            OptionOrderResult::Rejected { intent }
        };
        strategy.on_option_order(result);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portfolio::IndianCostModel;

    struct FillAll;

    impl OptionExecutor for FillAll {
        fn execute<'a>(
            &'a mut self,
            _intent: OptionIntent,
            _bar: &'a StrategyBar,
        ) -> OptionExecutionFuture<'a> {
            Box::pin(async {
                Ok(Some(OptionFill {
                    instrument_key: "OPT1".to_owned(),
                    symbol: "OPT1".to_owned(),
                    price: 95.0,
                    strike: 24_000,
                    option_type: "CE".to_owned(),
                }))
            })
        }
    }

    struct NoopStrategy;

    impl Strategy for NoopStrategy {
        type Error = std::convert::Infallible;

        fn on_bar(&mut self, _ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    fn bar() -> StrategyBar {
        StrategyBar {
            instrument: "FUT".to_owned(),
            candle: Candle {
                timestamp_utc: DateTime::from_timestamp(1_700_000_000, 0).expect("valid ts"),
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.5,
                volume: 10,
            },
            trading_date: NaiveDate::from_ymd_opt(2023, 11, 14).expect("valid date"),
        }
    }

    #[tokio::test]
    async fn close_option_tagged_merges_exit_tags_into_trade() {
        let mut portfolio = Portfolio::new(100_000.0, IndianCostModel::flat_10());
        let ts = DateTime::from_timestamp(1_700_000_000, 0).expect("valid ts");
        portfolio
            .open("OPT1", "OPT1", 75, 90.0, ts, true, Some(24_000), Some("CE".into()))
            .expect("open");
        let mut entry_tags = BTreeMap::new();
        entry_tags.insert("signal_indicator".to_owned(), serde_json::json!("ut_bot"));
        portfolio.set_position_tags("OPT1", entry_tags);

        let bar = bar();
        let mut intents = Vec::new();
        let mut last_prices = BTreeMap::new();
        last_prices.insert("OPT1".to_owned(), 95.0);
        {
            let mut ctx = StrategyContext {
                bar: &bar,
                allow_new_orders: true,
                portfolio: &mut portfolio,
                last_prices: &last_prices,
                option_intents: &mut intents,
            };
            let mut exit_tags = BTreeMap::new();
            exit_tags.insert("exit_reason_detail".to_owned(), serde_json::json!("tp_hit"));
            ctx.close_option_tagged("OPT1", "tp_hit", exit_tags);
        }
        assert_eq!(intents.len(), 1);
        assert!(
            matches!(
                &intents[0],
                OptionIntent::Close { tags, .. } if tags.get("exit_reason_detail").is_some()
            ),
            "close intent carries the exit tags"
        );

        let mut strategy = NoopStrategy;
        let mut executor = FillAll;
        process_option_intents(
            &mut strategy,
            &mut executor,
            intents,
            &bar,
            &mut portfolio,
        )
        .await
        .expect("intents processed");

        let trade = portfolio.closed_trades.first().expect("trade closed");
        assert_eq!(
            trade.tags.get("signal_indicator").and_then(|v| v.as_str()),
            Some("ut_bot")
        );
        assert_eq!(
            trade.tags.get("exit_reason_detail").and_then(|v| v.as_str()),
            Some("tp_hit")
        );
        assert_eq!(
            trade.tags.get("exit_reason").and_then(|v| v.as_str()),
            Some("tp_hit")
        );
    }
}
