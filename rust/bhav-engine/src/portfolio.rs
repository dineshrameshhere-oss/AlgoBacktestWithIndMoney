//! Position accounting and Indian options transaction costs.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CostBreakdown {
    pub brokerage: f64,
    pub stt: f64,
    pub exchange_txn: f64,
    pub sebi: f64,
    pub stamp: f64,
    pub gst: f64,
}

impl CostBreakdown {
    pub fn total(&self) -> f64 {
        self.brokerage + self.stt + self.exchange_txn + self.sebi + self.stamp + self.gst
    }
}

pub trait CostModel: Clone + Send + Sync + 'static {
    fn fill_price(&self, price: f64, is_buy: bool) -> f64;
    fn costs(&self, price: f64, qty: u64, is_buy: bool, exercised_itm: bool) -> CostBreakdown;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IndianCostModel {
    pub slippage_ticks: f64,
    pub tick_size: f64,
    pub brokerage_per_order: f64,
    pub exchange_txn_rate: f64,
    pub sebi_rate: f64,
    pub stamp_rate_buy: f64,
    pub stt_sell_rate: f64,
    pub stt_exercised_rate: f64,
    pub gst_rate: f64,
    #[serde(default)]
    pub flat_brokerage: bool,
}

impl Default for IndianCostModel {
    fn default() -> Self {
        Self {
            slippage_ticks: 1.0,
            tick_size: 0.05,
            brokerage_per_order: 20.0,
            // NSE rates effective Oct 1 2024 (Budget-2024); backtest windows are entirely post-change.
            exchange_txn_rate: 0.0003503, // 0.03503% of premium (was 10x too low)
            sebi_rate: 0.000001,
            stamp_rate_buy: 0.00003,
            stt_sell_rate: 0.001,      // 0.1% of premium on sell (was 0.0625% pre-Oct-2024)
            stt_exercised_rate: 0.002, // 0.2% intrinsic on exercised ITM (was 0.125%)
            gst_rate: 0.18,
            flat_brokerage: false,
        }
    }
}

impl IndianCostModel {
    pub fn flat_10() -> Self {
        Self {
            brokerage_per_order: 10.0,
            flat_brokerage: true,
            ..Self::default()
        }
    }

    /// Pre-correction NSE rates (exchange txn 0.003503%, STT 0.0625% sell / 0.125% exercised).
    /// The deployed `BB_Pivot_ST_VIX_H15_SL65_TP180` headline (+519.75%) was measured on this
    /// scale; `default()` is the corrected scale. Kept so both scales can be reproduced and
    /// compared without re-deriving the gap.
    pub fn legacy() -> Self {
        Self {
            exchange_txn_rate: 0.00003503,
            stt_sell_rate: 0.000625,
            stt_exercised_rate: 0.00125,
            ..Self::default()
        }
    }
}

impl CostModel for IndianCostModel {
    fn fill_price(&self, price: f64, is_buy: bool) -> f64 {
        let direction = if is_buy { 1.0 } else { -1.0 };
        (price + self.slippage_ticks * self.tick_size * direction).max(self.tick_size)
    }

    fn costs(&self, price: f64, qty: u64, is_buy: bool, exercised_itm: bool) -> CostBreakdown {
        let turnover = price * qty as f64;
        let mut out = CostBreakdown {
            brokerage: if turnover == 0.0 {
                0.0
            } else if self.flat_brokerage {
                self.brokerage_per_order
            } else {
                self.brokerage_per_order.min(0.0003 * turnover)
            },
            exchange_txn: self.exchange_txn_rate * turnover,
            sebi: self.sebi_rate * turnover,
            ..Default::default()
        };
        if is_buy {
            out.stamp = self.stamp_rate_buy * turnover;
        } else if exercised_itm {
            out.stt = self.stt_exercised_rate * turnover;
        } else {
            out.stt = self.stt_sell_rate * turnover;
        }
        out.gst = self.gst_rate * (out.brokerage + out.exchange_txn + out.sebi);
        out
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Position {
    pub instrument_key: String,
    pub symbol: String,
    pub qty: i64,
    pub avg_price: f64,
    pub entry_time: DateTime<Utc>,
    pub is_option: bool,
    pub strike: Option<i64>,
    pub option_type: Option<String>,
    #[serde(default)]
    pub tags: BTreeMap<String, serde_json::Value>,
}

impl Position {
    pub fn mtm(&self, mark: f64) -> f64 {
        (mark - self.avg_price) * self.qty as f64
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub symbol: String,
    pub instrument_key: String,
    pub entry_time: DateTime<Utc>,
    pub exit_time: DateTime<Utc>,
    pub qty: i64,
    pub entry_price: f64,
    pub exit_price: f64,
    pub pnl_gross: f64,
    pub costs: f64,
    pub pnl_net: f64,
    pub reason: String,
    pub tags: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error(
    "open() on {instrument_key} would reduce/flip an existing {qty:+} position; close it first"
)]
pub struct OppositeSideError {
    pub instrument_key: String,
    pub qty: i64,
}

#[derive(Clone, Debug)]
pub struct Portfolio<M: CostModel = IndianCostModel> {
    pub starting_capital: f64,
    pub cost_model: M,
    pub cash: f64,
    pub positions: BTreeMap<String, Position>,
    pub closed_trades: Vec<Trade>,
    pub equity_curve: Vec<(DateTime<Utc>, f64)>,
    pub exposure_curve: Vec<bool>,
    total_costs: f64,
}

impl<M: CostModel> Portfolio<M> {
    pub fn new(starting_capital: f64, cost_model: M) -> Self {
        Self {
            starting_capital,
            cost_model,
            cash: starting_capital,
            positions: BTreeMap::new(),
            closed_trades: Vec::new(),
            equity_curve: Vec::new(),
            exposure_curve: Vec::new(),
            total_costs: 0.0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open(
        &mut self,
        instrument_key: impl Into<String>,
        symbol: impl Into<String>,
        qty: i64,
        price: f64,
        ts: DateTime<Utc>,
        is_option: bool,
        strike: Option<i64>,
        option_type: Option<String>,
    ) -> Result<&Position, OppositeSideError> {
        let instrument_key = instrument_key.into();
        let symbol = symbol.into();
        let is_buy = qty > 0;
        if let Some(existing) = self.positions.get(&instrument_key)
            && (existing.qty > 0) != is_buy
        {
            return Err(OppositeSideError {
                instrument_key,
                qty: existing.qty,
            });
        }
        let fill = self.cost_model.fill_price(price, is_buy);
        let costs = self
            .cost_model
            .costs(fill, qty.unsigned_abs(), is_buy, false);
        self.cash -= fill * qty as f64 + costs.total();
        self.total_costs += costs.total();

        if let Some(existing) = self.positions.get_mut(&instrument_key) {
            let total_qty = existing.qty + qty;
            existing.avg_price =
                (existing.avg_price * existing.qty as f64 + fill * qty as f64) / total_qty as f64;
            existing.qty = total_qty;
            return Ok(self
                .positions
                .get(&instrument_key)
                .expect("position remains present"));
        }

        self.positions.insert(
            instrument_key.clone(),
            Position {
                instrument_key: instrument_key.clone(),
                symbol,
                qty,
                avg_price: fill,
                entry_time: ts,
                is_option,
                strike,
                option_type,
                tags: BTreeMap::new(),
            },
        );
        Ok(self
            .positions
            .get(&instrument_key)
            .expect("position was inserted"))
    }

    pub fn set_position_tags(
        &mut self,
        instrument_key: &str,
        tags: BTreeMap<String, serde_json::Value>,
    ) {
        if let Some(pos) = self.positions.get_mut(instrument_key) {
            pos.tags.extend(tags);
        }
    }

    pub fn close(
        &mut self,
        instrument_key: &str,
        price: f64,
        ts: DateTime<Utc>,
        reason: impl Into<String>,
        exercised_itm: bool,
        qty: Option<i64>,
    ) -> Option<Trade> {
        let pos = self.positions.get(instrument_key)?;
        let (close_qty, remainder) =
            if qty.is_none_or(|q| q.unsigned_abs() >= pos.qty.unsigned_abs()) {
                (pos.qty, 0)
            } else {
                let magnitude = qty.expect("checked some").unsigned_abs() as i64;
                let close_qty = if pos.qty > 0 { magnitude } else { -magnitude };
                (close_qty, pos.qty - close_qty)
            };
        let pos = self
            .positions
            .get(instrument_key)
            .expect("position was checked");
        let fill = self.cost_model.fill_price(price, close_qty < 0);
        let costs =
            self.cost_model
                .costs(fill, close_qty.unsigned_abs(), close_qty < 0, exercised_itm);
        self.cash += fill * close_qty as f64 - costs.total();
        self.total_costs += costs.total();
        let pnl_gross = (fill - pos.avg_price) * close_qty as f64;
        let reason = reason.into();
        let mut tags = pos.tags.clone();
        tags.insert("exit_reason".to_owned(), serde_json::json!(reason));
        let trade = Trade {
            symbol: pos.symbol.clone(),
            instrument_key: instrument_key.to_owned(),
            entry_time: pos.entry_time,
            exit_time: ts,
            qty: close_qty,
            entry_price: pos.avg_price,
            exit_price: fill,
            pnl_gross,
            costs: costs.total(),
            pnl_net: pnl_gross - costs.total(),
            reason,
            tags,
        };
        if remainder == 0 {
            self.positions.remove(instrument_key);
        } else {
            self.positions
                .get_mut(instrument_key)
                .expect("position remains present")
                .qty = remainder;
        }
        self.closed_trades.push(trade.clone());
        Some(trade)
    }

    pub fn mark(&mut self, ts: DateTime<Utc>, marks: &BTreeMap<String, f64>) -> f64 {
        let equity = self.cash
            + self
                .positions
                .iter()
                .map(|(key, pos)| marks.get(key).copied().unwrap_or(pos.avg_price) * pos.qty as f64)
                .sum::<f64>();
        if let Some((last_ts, last_equity)) = self.equity_curve.last_mut()
            && *last_ts == ts
        {
            *last_equity = equity;
            if let Some(last_exposure) = self.exposure_curve.last_mut() {
                *last_exposure = !self.positions.is_empty();
            }
        } else {
            self.equity_curve.push((ts, equity));
            self.exposure_curve.push(!self.positions.is_empty());
        }
        equity
    }

    pub fn total_costs(&self) -> f64 {
        self.total_costs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_10_charges_flat_brokerage_even_on_small_turnover() {
        let model = IndianCostModel::flat_10();
        let c = model.costs(90.0, 75, true, false);
        assert!((c.brokerage - 10.0).abs() < 1e-9);
        assert_eq!(model.costs(0.0, 0, true, false).brokerage, 0.0);
    }

    #[test]
    fn position_tags_flow_into_closed_trade() {
        let mut p = Portfolio::new(10_000.0, IndianCostModel::flat_10());
        let ts = DateTime::from_timestamp(1_700_000_000, 0).expect("valid ts");
        p.open("OPT1", "OPT1", 75, 90.0, ts, true, Some(24000), Some("CE".into()))
            .expect("open");
        let mut tags = BTreeMap::new();
        tags.insert("signal_indicator".to_owned(), serde_json::json!("ut_bot"));
        p.set_position_tags("OPT1", tags);
        let trade = p
            .close("OPT1", 93.0, ts, "tp_hit", false, None)
            .expect("close");
        assert_eq!(
            trade.tags.get("signal_indicator").and_then(|v| v.as_str()),
            Some("ut_bot")
        );
        assert_eq!(
            trade.tags.get("exit_reason").and_then(|v| v.as_str()),
            Some("tp_hit")
        );
    }
}
