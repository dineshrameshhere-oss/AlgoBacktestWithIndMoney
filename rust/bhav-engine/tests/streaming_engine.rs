use std::convert::Infallible;

use bhav_data::{
    client::CandleBatch,
    market_data::{Candle, ParsedCandleResponse},
    planner::RequestWindow,
};
use bhav_engine::{
    engine::{
        BacktestConfig, BacktestEvent, OptionExecutionFuture, OptionExecutor, OptionFill,
        OptionIntent, OptionMarksFuture, OptionOrderResult, Strategy, StrategyBar, StrategyContext,
        run_streaming, run_streaming_with_options,
    },
    portfolio::IndianCostModel,
};
use chrono::{NaiveDate, TimeZone, Utc};
use futures_util::{StreamExt, stream};
use std::collections::BTreeMap;

fn candle(hour: u32, minute: u32, price: f64) -> Candle {
    Candle {
        timestamp_utc: Utc.with_ymd_and_hms(2025, 8, 1, hour, minute, 0).unwrap(),
        open: price,
        high: price,
        low: price,
        close: price,
        volume: 10,
    }
}

fn batch(candles: Vec<Candle>) -> CandleBatch {
    CandleBatch {
        window: RequestWindow {
            start: NaiveDate::from_ymd_opt(2025, 8, 1).unwrap(),
            end_exclusive: NaiveDate::from_ymd_opt(2025, 8, 2).unwrap(),
        },
        interval: "1minute".into(),
        requested_ids: vec!["NSE_TEST".into()],
        data: ParsedCandleResponse {
            candles: BTreeMap::from([("NSE_TEST".into(), candles)]),
            omitted_keys: vec![],
        },
    }
}

#[derive(Default)]
struct BuyThenClose(bool);

impl Strategy for BuyThenClose {
    type Error = Infallible;

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        if !self.0 {
            ctx.order(1).unwrap();
            self.0 = true;
        } else {
            ctx.close("NSE_TEST", "test-exit");
        }
        Ok(())
    }
}

struct PremiumBandBuyer {
    requested: bool,
    filled: bool,
}

impl Strategy for PremiumBandBuyer {
    type Error = Infallible;

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        if !self.requested {
            // Out-of-band relative to the fixture's 100.0 fill price.
            ctx.buy_option_banded(
                "NSE_INDEX|Nifty 50", "CE", 0, 1, 65, ctx.bar.candle.close,
                Some((110.0, 120.0)),
            ).unwrap();
            self.requested = true;
        }
        Ok(())
    }

    fn on_option_order(&mut self, result: OptionOrderResult) {
        if matches!(result, OptionOrderResult::Filled { .. }) {
            self.filled = true;
        }
    }
}

#[tokio::test]
async fn out_of_band_premium_fill_is_rejected_without_opening_a_position() {
    let batches = stream::iter([Ok(batch(vec![candle(4, 15, 100.0)]))]);
    let events = run_streaming_with_options(
        batches,
        PremiumBandBuyer { requested: false, filled: false },
        BacktestConfig {
            starting_capital: 100_000.0,
            cost_model: IndianCostModel { slippage_ticks: 0.0, ..Default::default() },
            ..Default::default()
        },
        FixtureOptionExecutor,
    );
    futures_util::pin_mut!(events);
    let mut completed = None;
    while let Some(event) = events.next().await {
        if let BacktestEvent::Completed(r) = event.unwrap() { completed = Some(r); }
    }
    let result = completed.unwrap();
    assert!(result.portfolio.positions.is_empty(), "out-of-band fill must not open a position");
    assert!(result.portfolio.closed_trades.is_empty(), "out-of-band fill must not book a trade: {:?}", result.portfolio.closed_trades);
}

#[tokio::test]
async fn streams_strategy_replay_and_progress_before_final_result() {
    let batches = stream::iter([
        Ok(batch(vec![candle(4, 15, 100.0)])),
        Ok(batch(vec![candle(4, 16, 110.0)])),
    ]);
    let events = run_streaming(
        batches,
        BuyThenClose::default(),
        BacktestConfig {
            starting_capital: 100_000.0,
            cost_model: IndianCostModel {
                slippage_ticks: 0.0,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    futures_util::pin_mut!(events);
    let mut progress = 0;
    let mut completed = None;
    while let Some(event) = events.next().await {
        match event.unwrap() {
            BacktestEvent::Progress(_) => progress += 1,
            BacktestEvent::Completed(result) => completed = Some(result),
        }
    }
    let result = completed.unwrap();
    assert_eq!(progress, 2);
    assert_eq!(result.processed_candles, 2);
    assert_eq!(result.portfolio.closed_trades.len(), 1);
    assert!(result.portfolio.closed_trades[0].pnl_net > 0.0);
}

struct OptionBuyer {
    requested: bool,
    filled: bool,
}

impl Strategy for OptionBuyer {
    type Error = Infallible;

    fn on_bar(&mut self, ctx: &mut StrategyContext<'_>) -> Result<(), Self::Error> {
        if !self.requested {
            ctx.buy_option("NSE_INDEX|Nifty 50", "CE", 0, 1, 65, ctx.bar.candle.close)
                .unwrap();
            self.requested = true;
        }
        Ok(())
    }

    fn on_option_order(&mut self, result: OptionOrderResult) {
        if matches!(result, OptionOrderResult::Filled { .. }) {
            self.filled = true;
        }
    }
}

#[derive(Default)]
struct FixtureOptionExecutor;

impl OptionExecutor for FixtureOptionExecutor {
    fn execute<'a>(
        &'a mut self,
        intent: OptionIntent,
        _bar: &'a StrategyBar,
    ) -> OptionExecutionFuture<'a> {
        Box::pin(async move {
            let instrument_key = match intent {
                OptionIntent::BuyAtm { .. } => "NFO_OPTION".to_owned(),
                OptionIntent::Close { instrument_key, .. } => instrument_key,
            };
            Ok(Some(OptionFill {
                instrument_key,
                symbol: "NIFTY_OPTION".into(),
                price: 100.0,
                strike: 25_000,
                option_type: "CE".into(),
            }))
        })
    }

    fn marks<'a>(
        &'a mut self,
        positions: Vec<bhav_engine::portfolio::Position>,
        bar: &'a StrategyBar,
    ) -> OptionMarksFuture<'a> {
        Box::pin(async move {
            Ok(positions
                .into_iter()
                .map(|position| {
                    (
                        position.instrument_key,
                        if bar.candle.close > 25_000.0 {
                            200.0
                        } else {
                            100.0
                        },
                    )
                })
                .collect())
        })
    }
}

#[tokio::test]
async fn async_option_fill_happens_after_callback_and_square_off_uses_executor() {
    let events = run_streaming_with_options(
        stream::iter([Ok(batch(vec![
            candle(4, 15, 25_000.0),
            candle(4, 16, 25_001.0),
            candle(4, 17, 25_002.0),
        ]))]),
        OptionBuyer {
            requested: false,
            filled: false,
        },
        BacktestConfig {
            cost_model: IndianCostModel {
                slippage_ticks: 0.0,
                ..Default::default()
            },
            ..Default::default()
        },
        FixtureOptionExecutor,
    );
    futures_util::pin_mut!(events);
    let mut result = None;
    while let Some(event) = events.next().await {
        if let BacktestEvent::Completed(value) = event.unwrap() {
            result = Some(value);
        }
    }
    let result = result.unwrap();
    assert_eq!(result.portfolio.closed_trades.len(), 1);
    assert!(result.portfolio.closed_trades[0].instrument_key == "NFO_OPTION");
    assert_eq!(
        result.portfolio.equity_curve[1].1 - result.portfolio.equity_curve[0].1,
        6_500.0
    );
}
