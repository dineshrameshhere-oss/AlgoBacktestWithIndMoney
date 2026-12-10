//! Loss-streak guards (intraday, multi-day, pattern) and streak metrics over closed trades.

use std::collections::BTreeMap;

use chrono::{Datelike, NaiveDate, Timelike, Weekday};
use chrono_tz::Asia::Kolkata;
use serde::{Deserialize, Serialize};

use crate::portfolio::Trade;

/// Guard switches; every field at its default (0 / false) disables that guard.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct GuardParams {
    /// GD1: no new entries in a session once this many losing trades happened (0 = off).
    pub day_loss_cap: u32,
    /// GD2: skip this many sessions after a session with a loss.
    pub skip_sessions_after_loss_day: u32,
    /// GD3: block the same 30-minute slot and side for this many sessions after a loss there.
    pub slot_blacklist_sessions: u32,
    /// GD4: wait `base * 3^losses_today` minutes after an exit (0 = off).
    pub loss_cooldown_base_min: i64,
    /// GD5: after a loss on one side block that side until the other side trades or the session ends.
    pub side_lockout: bool,
}

const SLOT_MINUTES: i64 = 30;

#[derive(Clone, Debug)]
pub struct StreakGuard {
    params: GuardParams,
    session_no: u64,
    day_losses: u32,
    skip_remaining: u32,
    blacklist: Vec<(i64, bool, u64)>,
    last_exit_minute: Option<i64>,
    locked_side: Option<bool>,
}

impl StreakGuard {
    pub fn new(params: GuardParams) -> Self {
        Self { params, session_no: 0, day_losses: 0, skip_remaining: 0, blacklist: Vec::new(), last_exit_minute: None, locked_side: None }
    }

    pub fn start_session(&mut self) {
        self.session_no += 1;
        if self.day_losses > 0 && self.params.skip_sessions_after_loss_day > 0 {
            self.skip_remaining = self.params.skip_sessions_after_loss_day;
        } else if self.skip_remaining > 0 {
            self.skip_remaining -= 1;
        }
        self.day_losses = 0;
        self.last_exit_minute = None;
        self.locked_side = None;
        let now = self.session_no;
        self.blacklist.retain(|&(_, _, expires)| expires >= now);
    }

    /// Record a closed trade: net pnl, entry minute-of-day, exit minute-of-day, long (CE) side.
    pub fn record_trade(&mut self, pnl_net: f64, entry_minute: i64, exit_minute: i64, long: bool) {
        self.last_exit_minute = Some(exit_minute);
        if pnl_net < 0.0 {
            self.day_losses += 1;
            if self.params.slot_blacklist_sessions > 0 {
                let expires = self.session_no + self.params.slot_blacklist_sessions as u64;
                self.blacklist.push((entry_minute / SLOT_MINUTES, long, expires));
            }
            if self.params.side_lockout {
                self.locked_side = Some(long);
            }
        } else if self.locked_side == Some(!long) {
            self.locked_side = None;
        }
    }

    /// Whether an entry on `long` side at `minute` (minute-of-day) is permitted.
    pub fn allows(&self, minute: i64, long: bool) -> bool {
        if self.skip_remaining > 0 {
            return false;
        }
        if self.params.day_loss_cap > 0 && self.day_losses >= self.params.day_loss_cap {
            return false;
        }
        if self.params.loss_cooldown_base_min > 0 {
            if let Some(exit) = self.last_exit_minute {
                let wait = self.params.loss_cooldown_base_min * 3_i64.pow(self.day_losses);
                if minute - exit < wait {
                    return false;
                }
            }
        }
        if self.locked_side == Some(long) {
            return false;
        }
        let slot = minute / SLOT_MINUTES;
        !self.blacklist.iter().any(|&(s, side, expires)| s == slot && side == long && expires >= self.session_no)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct StreakMetrics {
    pub max_consecutive_loss_trades: usize,
    pub max_consecutive_win_trades: usize,
    /// Consecutive weekdays that each closed with negative net pnl (a weekday without trades breaks the run).
    pub max_consecutive_loss_days: usize,
    /// Most losses inside any window of 5 consecutive trades, and that window as L/W letters.
    pub worst_cluster_losses_in_5: usize,
    pub worst_cluster_pattern: String,
    /// Adjacent losing trades that entered in the same 30-minute slot of the day.
    pub same_slot_adjacent_losses: usize,
}

fn next_weekday(day: NaiveDate) -> NaiveDate {
    let mut next = day.succ_opt().unwrap_or(day);
    while matches!(next.weekday(), Weekday::Sat | Weekday::Sun) {
        next = next.succ_opt().unwrap_or(next);
    }
    next
}

fn longest_run(flags: &[bool]) -> usize {
    flags.iter().fold((0, 0), |(best, run), &flag| {
        let run = if flag { run + 1 } else { 0 };
        (best.max(run), run)
    }).0
}

pub fn streak_metrics(trades: &[Trade]) -> StreakMetrics {
    let losses: Vec<bool> = trades.iter().map(|t| t.pnl_net < 0.0).collect();
    let wins: Vec<bool> = trades.iter().map(|t| t.pnl_net > 0.0).collect();
    let mut by_day: BTreeMap<NaiveDate, f64> = BTreeMap::new();
    for t in trades {
        *by_day.entry(t.exit_time.with_timezone(&Kolkata).date_naive()).or_default() += t.pnl_net;
    }
    let (mut best_days, mut run, mut prev): (usize, usize, Option<NaiveDate>) = (0, 0, None);
    for (&day, &pnl) in &by_day {
        let consecutive = prev.map(|p| next_weekday(p) == day).unwrap_or(false);
        run = if pnl < 0.0 { if consecutive { run + 1 } else { 1 } } else { 0 };
        best_days = best_days.max(run);
        prev = Some(day);
    }
    let (mut worst, mut pattern) = (0, String::new());
    for start in 0..losses.len().saturating_sub(4) {
        let window = &losses[start..start + 5];
        let count = window.iter().filter(|&&l| l).count();
        if count > worst {
            worst = count;
            pattern = window.iter().map(|&l| if l { 'L' } else { 'W' }).collect();
        }
    }
    let slot = |t: &Trade| t.entry_time.with_timezone(&Kolkata).time().num_seconds_from_midnight() as i64 / 60 / SLOT_MINUTES;
    let same_slot = trades.windows(2).filter(|w| w[0].pnl_net < 0.0 && w[1].pnl_net < 0.0 && slot(&w[0]) == slot(&w[1])).count();
    StreakMetrics {
        max_consecutive_loss_trades: longest_run(&losses),
        max_consecutive_win_trades: longest_run(&wins),
        max_consecutive_loss_days: best_days,
        worst_cluster_losses_in_5: worst,
        worst_cluster_pattern: pattern,
        same_slot_adjacent_losses: same_slot,
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::portfolio::Trade;
    use chrono::{TimeZone, Utc};
    use std::collections::BTreeMap;

    fn strict() -> GuardParams {
        GuardParams { day_loss_cap: 1, skip_sessions_after_loss_day: 1, slot_blacklist_sessions: 5, loss_cooldown_base_min: 0, side_lockout: false }
    }

    #[test]
    fn default_guard_allows_everything() {
        let mut g = StreakGuard::new(GuardParams::default());
        g.start_session();
        g.record_trade(-100.0, 570, 575, true);
        assert!(g.allows(580, true));
    }

    #[test]
    fn day_loss_cap_blocks_after_first_loss_but_not_after_a_win() {
        let mut g = StreakGuard::new(GuardParams { day_loss_cap: 1, ..GuardParams::default() });
        g.start_session();
        g.record_trade(50.0, 570, 575, true);
        assert!(g.allows(600, true));
        g.record_trade(-50.0, 600, 605, true);
        assert!(!g.allows(700, false));
    }

    #[test]
    fn losing_day_skips_exactly_the_next_session() {
        let mut g = StreakGuard::new(strict());
        g.start_session();
        g.record_trade(-1.0, 570, 575, true);
        g.start_session();
        assert!(!g.allows(600, true), "skipped session");
        g.start_session();
        assert!(g.allows(600, false), "session after the skip is open");
    }

    #[test]
    fn slot_blacklist_blocks_same_slot_and_side_only() {
        let mut g = StreakGuard::new(GuardParams { slot_blacklist_sessions: 2, ..GuardParams::default() });
        g.start_session();
        g.record_trade(-1.0, 575, 580, true);
        g.start_session();
        assert!(!g.allows(585, true), "same 30m slot and side");
        assert!(g.allows(585, false), "other side");
        assert!(g.allows(660, true), "other slot");
        g.start_session();
        g.start_session();
        assert!(g.allows(585, true), "expired");
    }

    #[test]
    fn escalating_cooldown_triples_per_loss() {
        let mut g = StreakGuard::new(GuardParams { loss_cooldown_base_min: 10, ..GuardParams::default() });
        g.start_session();
        g.record_trade(-1.0, 570, 575, true);
        assert!(!g.allows(584, true), "needs 30 minutes after first loss");
        assert!(g.allows(605, true));
        g.record_trade(-1.0, 605, 610, true);
        assert!(!g.allows(690, true), "needs 90 minutes after second loss");
        assert!(g.allows(700, true));
    }

    #[test]
    fn side_lockout_clears_when_the_other_side_trades() {
        let mut g = StreakGuard::new(GuardParams { side_lockout: true, ..GuardParams::default() });
        g.start_session();
        g.record_trade(-1.0, 570, 575, true);
        assert!(!g.allows(600, true));
        assert!(g.allows(600, false));
        g.record_trade(5.0, 600, 605, false);
        assert!(g.allows(650, true));
    }

    fn trade(day: u32, hour: u32, minute: u32, pnl: f64) -> Trade {
        let entry = Utc.with_ymd_and_hms(2025, 4, day, hour, minute, 0).unwrap();
        Trade {
            symbol: "X".into(), instrument_key: "X".into(), entry_time: entry,
            exit_time: entry + chrono::Duration::minutes(10), qty: 1, entry_price: 1.0, exit_price: 1.0,
            pnl_gross: pnl, costs: 0.0, pnl_net: pnl, reason: "t".into(), tags: BTreeMap::new(),
        }
    }

    #[test]
    fn metrics_count_trade_runs_day_runs_and_the_worst_cluster() {
        // Apr 1..4 2025 are Tue..Fri; pnl signs L L W L L L (one trade per day, then 2 on day 4)
        let trades = vec![
            trade(1, 4, 0, -1.0), trade(2, 4, 0, -1.0), trade(3, 4, 0, 1.0),
            trade(4, 4, 0, -1.0), trade(4, 5, 0, -1.0), trade(4, 6, 0, -1.0),
        ];
        let m = streak_metrics(&trades);
        assert_eq!(m.max_consecutive_loss_trades, 3);
        assert_eq!(m.max_consecutive_loss_days, 2);
        assert_eq!(m.max_consecutive_win_trades, 1);
        assert_eq!(m.worst_cluster_losses_in_5, 4);
        assert_eq!(m.worst_cluster_pattern, "LLWLL");
    }

    #[test]
    fn metrics_on_empty_input_are_zero() {
        let m = streak_metrics(&[]);
        assert_eq!(m.max_consecutive_loss_trades, 0);
        assert_eq!(m.worst_cluster_pattern, "");
    }
}
