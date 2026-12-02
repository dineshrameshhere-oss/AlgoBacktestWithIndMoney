//! Trade and equity statistics ported from `bhav.metrics.report`.

use serde::{Deserialize, Serialize};

use crate::portfolio::Portfolio;

const PERIODS_PER_YEAR: f64 = 252.0 * 375.0;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetricsReport {
    pub starting_capital: f64,
    pub ending_equity: f64,
    pub total_return_pct: f64,
    pub cagr_pct: f64,
    pub sharpe: f64,
    pub sortino: Option<f64>,
    pub max_drawdown_pct: f64,
    pub max_drawdown_amount: f64,
    pub total_trades: usize,
    pub winning_trades: usize,
    pub losing_trades: usize,
    pub win_rate_pct: f64,
    pub avg_win: f64,
    pub avg_loss: f64,
    pub profit_factor: Option<f64>,
    pub expectancy: f64,
    pub total_costs: f64,
    pub exposure_time_pct: f64,
}

pub const DEFAULT_MONTE_CARLO_SIMS: usize = 1_000;
pub const DEFAULT_MONTE_CARLO_SEED: u64 = 42;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MonteCarloReport {
    pub n_sims: usize,
    pub n_trades: usize,
    pub starting_capital: f64,
    pub ruin_threshold: f64,
    pub mean_ending_equity: f64,
    pub median_ending_equity: f64,
    pub p5_ending_equity: f64,
    pub p95_ending_equity: f64,
    pub p5_total_return_pct: f64,
    pub p95_total_return_pct: f64,
    pub median_max_drawdown_pct: f64,
    pub p95_max_drawdown_pct: f64,
    pub prob_profit: f64,
    pub risk_of_ruin_pct: f64,
}

impl MetricsReport {
    pub fn to_dict(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("metrics serialize")
    }
}

pub fn compute_metrics<M: crate::portfolio::CostModel>(portfolio: &Portfolio<M>) -> MetricsReport {
    let equity = &portfolio.equity_curve;
    let ending_equity = equity
        .last()
        .map(|(_, value)| *value)
        .unwrap_or(portfolio.starting_capital);
    let total_return_pct =
        (ending_equity - portfolio.starting_capital) / portfolio.starting_capital * 100.0;
    let duration_days = equity
        .first()
        .zip(equity.last())
        .map(|((first, _), (last, _))| (last.date_naive() - first.date_naive()).num_days().max(1))
        .unwrap_or(1);
    let years = duration_days as f64 / 365.25;
    let cagr_pct = ((ending_equity / portfolio.starting_capital).powf(1.0 / years) - 1.0) * 100.0;

    let returns = equity
        .windows(2)
        .filter_map(|pair| {
            let previous = pair[0].1;
            (previous != 0.0).then_some((pair[1].1 - previous) / previous)
        })
        .collect::<Vec<_>>();
    let sharpe = sharpe(&returns);
    let sortino = sortino(&returns);

    let (mut peak, mut max_drawdown_pct, mut max_drawdown_amount) = (f64::NEG_INFINITY, 0.0, 0.0);
    for (_, value) in equity {
        peak = peak.max(*value);
        let amount = peak - value;
        let percent = if peak == 0.0 { 0.0 } else { amount / peak };
        if percent > max_drawdown_pct {
            max_drawdown_pct = percent;
            max_drawdown_amount = amount;
        }
    }

    let trades = &portfolio.closed_trades;
    let wins = trades
        .iter()
        .filter(|trade| trade.pnl_net > 0.0)
        .collect::<Vec<_>>();
    let losses = trades
        .iter()
        .filter(|trade| trade.pnl_net < 0.0)
        .collect::<Vec<_>>();
    let gross_win = wins.iter().map(|trade| trade.pnl_net).sum::<f64>();
    let gross_loss = losses.iter().map(|trade| trade.pnl_net.abs()).sum::<f64>();
    let profit_factor = if gross_loss > 0.0 {
        Some(gross_win / gross_loss)
    } else if gross_win > 0.0 {
        None
    } else {
        Some(0.0)
    };
    let exposure_pct = if portfolio.exposure_curve.is_empty() {
        0.0
    } else {
        portfolio
            .exposure_curve
            .iter()
            .filter(|in_position| **in_position)
            .count() as f64
            / portfolio.exposure_curve.len() as f64
            * 100.0
    };

    MetricsReport {
        starting_capital: portfolio.starting_capital,
        ending_equity,
        total_return_pct,
        cagr_pct,
        sharpe,
        sortino,
        max_drawdown_pct: max_drawdown_pct * 100.0,
        max_drawdown_amount,
        total_trades: trades.len(),
        winning_trades: wins.len(),
        losing_trades: losses.len(),
        win_rate_pct: if trades.is_empty() {
            0.0
        } else {
            wins.len() as f64 / trades.len() as f64 * 100.0
        },
        avg_win: if wins.is_empty() {
            0.0
        } else {
            gross_win / wins.len() as f64
        },
        avg_loss: if losses.is_empty() {
            0.0
        } else {
            losses.iter().map(|trade| trade.pnl_net).sum::<f64>() / losses.len() as f64
        },
        profit_factor,
        expectancy: if trades.is_empty() {
            0.0
        } else {
            trades.iter().map(|trade| trade.pnl_net).sum::<f64>() / trades.len() as f64
        },
        total_costs: portfolio.total_costs(),
        exposure_time_pct: exposure_pct,
    }
}

/// Deterministic trade-sequence bootstrap. Uses SplitMix64 for a stable Rust-specific sequence.
pub fn run_monte_carlo<M: crate::portfolio::CostModel>(
    portfolio: &Portfolio<M>,
    n_sims: usize,
    seed: u64,
    ruin_fraction: f64,
) -> Option<MonteCarloReport> {
    let pnls = portfolio
        .closed_trades
        .iter()
        .map(|trade| trade.pnl_net)
        .collect::<Vec<_>>();
    if pnls.len() < 5
        || n_sims == 0
        || !ruin_fraction.is_finite()
        || !(0.0..=1.0).contains(&ruin_fraction)
        || pnls.iter().any(|pnl| !pnl.is_finite())
    {
        return None;
    }

    let start = portfolio.starting_capital;
    let ruin_threshold = start * ruin_fraction;
    let n = pnls.len();
    let mut rng = SplitMix64(seed);
    let mut ending_equities = Vec::with_capacity(n_sims);
    let mut drawdowns = Vec::with_capacity(n_sims);
    let mut ruined = 0;
    for _ in 0..n_sims {
        let (mut equity, mut peak, mut worst_dd, mut hit_ruin) = (start, start, 0.0_f64, false);
        for _ in 0..n {
            equity += pnls[rng.index(n)];
            peak = peak.max(equity);
            if peak > 0.0 {
                worst_dd = worst_dd.max((peak - equity) / peak * 100.0);
            }
            hit_ruin |= equity <= ruin_threshold;
        }
        ending_equities.push(equity);
        drawdowns.push(worst_dd);
        ruined += usize::from(hit_ruin);
    }
    ending_equities.sort_by(f64::total_cmp);
    drawdowns.sort_by(f64::total_cmp);
    let p5 = percentile(&ending_equities, 5.0);
    let p95 = percentile(&ending_equities, 95.0);
    Some(MonteCarloReport {
        n_sims,
        n_trades: n,
        starting_capital: start,
        ruin_threshold,
        mean_ending_equity: ending_equities.iter().sum::<f64>() / n_sims as f64,
        median_ending_equity: percentile(&ending_equities, 50.0),
        p5_ending_equity: p5,
        p95_ending_equity: p95,
        p5_total_return_pct: (p5 - start) / start * 100.0,
        p95_total_return_pct: (p95 - start) / start * 100.0,
        median_max_drawdown_pct: percentile(&drawdowns, 50.0),
        p95_max_drawdown_pct: percentile(&drawdowns, 95.0),
        prob_profit: ending_equities
            .iter()
            .filter(|equity| **equity > start)
            .count() as f64
            / n_sims as f64
            * 100.0,
        risk_of_ruin_pct: ruined as f64 / n_sims as f64 * 100.0,
    })
}

fn percentile(values: &[f64], percent: f64) -> f64 {
    if values.len() == 1 {
        return values[0];
    }
    let rank = percent / 100.0 * (values.len() - 1) as f64;
    let low = rank.floor() as usize;
    let high = rank.ceil() as usize;
    if low == high {
        values[low]
    } else {
        values[low] * (1.0 - (rank - low as f64)) + values[high] * (rank - low as f64)
    }
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        value ^ (value >> 31)
    }

    fn index(&mut self, upper: usize) -> usize {
        ((self.next() as u128 * upper as u128) >> 64) as usize
    }
}

fn sharpe(returns: &[f64]) -> f64 {
    if returns.is_empty() {
        return 0.0;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let variance = returns
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / returns.len() as f64;
    let deviation = variance.sqrt();
    if deviation == 0.0 {
        0.0
    } else {
        mean / deviation * PERIODS_PER_YEAR.sqrt()
    }
}

fn sortino(returns: &[f64]) -> Option<f64> {
    if returns.is_empty() {
        return Some(0.0);
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let downside = returns
        .iter()
        .filter(|value| **value < 0.0)
        .map(|value| value * value)
        .sum::<f64>();
    if downside == 0.0 {
        return None;
    }
    let deviation = (downside / returns.len() as f64).sqrt();
    (deviation != 0.0).then_some(mean / deviation * PERIODS_PER_YEAR.sqrt())
}
