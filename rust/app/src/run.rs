//! One-call backtest of a named strategy preset on the standard config:
//! same capital, same underlying, same IndMoney window (its ~18 months of option data).

use chrono::NaiveDate;

use super::*;
use crate::enhanced_variants::{EnhancedPivotStVariant, enhanced_bb_futures_variants, enhanced_pivot_st_variants};

pub const DEFAULT_CAPITAL: f64 = 10_000.0;
pub const DEFAULT_UNDERLYING: &str = "NSE_INDEX|Nifty 50";
const DEFAULT_RUNS_DIR: &str = "runs";
const CACHE_ROOT: &str = "cache/indstocks";

/// First day of the IndMoney window the project backtests on (documented in rust/README.md).
pub fn window_start() -> NaiveDate {
    NaiveDate::from_ymd_opt(2025, 4, 1).expect("valid date")
}

/// Last day of that window.
pub fn window_end() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 10, 29).expect("valid date")
}

pub enum Preset {
    BbFutures(VariantSpec),
    PivotSt(EnhancedPivotStVariant),
}

impl Preset {
    pub fn name(&self) -> &str {
        match self {
            Preset::BbFutures(spec) => &spec.name,
            Preset::PivotSt(preset) => preset.name,
        }
    }
}

fn all_presets() -> Vec<Preset> {
    default_bb_futures_variants()
        .into_iter()
        .chain(enhanced_bb_futures_variants())
        .chain(crate::enhanced_variants::loss_rule_variants())
        .chain(crate::enhanced_variants::vix_floor_variants())
        .map(Preset::BbFutures)
        .chain(enhanced_pivot_st_variants().into_iter().map(Preset::PivotSt))
        .chain(crate::bb_research_variants::bb_research_variants().into_iter().map(Preset::PivotSt))
        .collect()
}

pub fn strategy_names() -> Vec<String> {
    all_presets().iter().map(|preset| preset.name().to_owned()).collect()
}

pub fn find_strategy(name: &str) -> Result<Preset, String> {
    all_presets()
        .into_iter()
        .find(|preset| preset.name() == name)
        .ok_or_else(|| format!("unknown strategy: {name} (see `bhav run --list`)"))
}

/// Clamp a requested range to the IndMoney window; error when nothing overlaps.
pub fn clamp_window(start: NaiveDate, end: NaiveDate) -> Result<(NaiveDate, NaiveDate), String> {
    let (clamped_start, clamped_end) = (start.max(window_start()), end.min(window_end()));
    if clamped_start > clamped_end {
        return Err(format!(
            "{start}..{end} is outside the IndMoney window {}..{}",
            window_start(),
            window_end()
        ));
    }
    Ok((clamped_start, clamped_end))
}

/// Explicit token wins over the environment, so a fresh token can replace an expired one.
pub fn resolve_token(arg: Option<&str>, env: Option<&str>) -> Result<String, String> {
    [arg, env]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|token| !token.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "pass --token or set INDSTOCKS_TOKEN".to_owned())
}

/// Turn an HTTP 401/403 rejection into an actionable expired-token message.
pub fn explain_error(error: String) -> String {
    let rejected = error.contains("INDstocks rejected request");
    if rejected && (error.contains("HTTP 401") || error.contains("HTTP 403")) {
        "INDstocks token expired or invalid (tokens expire 07:00 IST). Pass a fresh one with --token; \
         cached data is kept, so the run resumes."
            .to_owned()
    } else {
        error
    }
}

/// Fill the futures cache for the whole window, one provider-sized request window at a time,
/// so the cache-only backtest reader never sees a gap it cannot fetch itself.
async fn warm_futures_cache(token: &str, start: NaiveDate, end: NaiveDate) -> Result<(), String> {
    let client = IndstocksClient::new(token).map_err(|error| error.to_string())?;
    let cache = DeltaCandleCache::new(CACHE_ROOT);
    let interval = "1minute";
    let exchange = underlying_by_key(DEFAULT_UNDERLYING)
        .ok_or_else(|| format!("unsupported underlying: {DEFAULT_UNDERLYING}"))?
        .exchange;
    let segment = if exchange == "BSE" { "BFO" } else { "NFO" };
    let roll = client
        .futures_roll(DEFAULT_UNDERLYING, start, end)
        .await
        .map_err(|error| error.to_string())?;
    for contract in roll.segments(start, end).map_err(|error| error.to_string())? {
        let windows = plan_request_windows(contract.start, contract.end_inclusive, interval)
            .map_err(|error| error.to_string())?;
        for window in windows {
            let last_day = window.end_exclusive.pred_opt().ok_or("date overflow")?;
            let cached = cache
                .load_range(&contract.identifier, interval, window.start, last_day)
                .await
                .map_err(|error| error.to_string())?;
            if coverage_is_complete(&cached.coverage, window) {
                continue;
            }
            let ids = [contract.identifier.clone()];
            let fetched: std::pin::Pin<Box<dyn Stream<Item = Result<CandleBatch, IndstocksError>> + Send + '_>> =
                if contract.identifier.starts_with("NFO_") || contract.identifier.starts_with("BFO_") {
                    Box::pin(client.stream_live_range(&ids, interval, window.start, last_day).map_err(|e| e.to_string())?)
                } else {
                    Box::pin(
                        client
                            .stream_expired_range(&ids, segment, interval, window.start, last_day)
                            .map_err(|e| e.to_string())?,
                    )
                };
            // append_batch rejects omitted keys, so an auth/permission failure is never cached as empty.
            let forwarded = cache_then_forward(fetched, cache.clone());
            futures_util::pin_mut!(forwarded);
            while let Some(batch) = forwarded.next().await {
                batch.map_err(|error| error.to_string())?;
            }
        }
    }
    Ok(())
}

/// Look up every name (request order, duplicates dropped); fail before any data is touched.
pub fn resolve_presets(names: &[String]) -> Result<Vec<Preset>, String> {
    let mut seen = std::collections::BTreeSet::new();
    names
        .iter()
        .filter(|name| seen.insert(name.as_str()))
        .map(|name| find_strategy(name))
        .collect()
}

/// Backtest one named preset on the standard config. See `run_strategies`.
pub async fn run_strategy(
    name: &str,
    token: Option<&str>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
) -> Result<VariantOutcome, String> {
    run_strategies(&[name.to_owned()], token, start, end)
        .await?
        .pop()
        .ok_or_else(|| "backtest produced no outcome".to_owned())
}

/// Backtest named presets on the standard config. `token` overrides INDSTOCKS_TOKEN;
/// `start`/`end` default to the full IndMoney window and are clamped to it. The data is
/// prefetched once, BB-futures presets run together as one parallel sweep (see `BHAV_JOBS`),
/// and outcomes come back in request order.
pub async fn run_strategies(
    names: &[String],
    token: Option<&str>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
) -> Result<Vec<VariantOutcome>, String> {
    let presets = resolve_presets(names)?;
    let env_token = std::env::var("INDSTOCKS_TOKEN").ok();
    let token = if crate::offline::requested() { crate::offline::SENTINEL_TOKEN.to_owned() } else { resolve_token(token, env_token.as_deref())? };
    let (start, end) = clamp_window(start.unwrap_or_else(window_start), end.unwrap_or_else(window_end))?;
    execute(presets, &token, start, end).await.map_err(explain_error)
}

async fn execute(
    presets: Vec<Preset>,
    token: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<Vec<VariantOutcome>, String> {
    if crate::offline::requested() { crate::offline::verify_cache_covers(CACHE_ROOT, DEFAULT_UNDERLYING, start, end).await? } else { warm_futures_cache(token, start, end).await? }
    let order = presets.iter().map(|preset| preset.name().to_owned()).collect::<Vec<_>>();
    let mut bb_futures = Vec::new();
    let mut pivot_st = Vec::new();
    for preset in presets {
        match preset {
            Preset::BbFutures(spec) => bb_futures.push(spec),
            Preset::PivotSt(preset) => pivot_st.push(preset),
        }
    }
    let mut finished = std::collections::BTreeMap::new();
    if !bb_futures.is_empty() {
        let outcomes = run_bb_futures_sweep_with_cost(
            token,
            start,
            end,
            DEFAULT_CAPITAL,
            DEFAULT_UNDERLYING,
            &bb_futures,
            DEFAULT_RUNS_DIR.into(),
            CostScale::Corrected,
        )
        .await?;
        finished.extend(outcomes.into_iter().map(|outcome| (outcome.name.clone(), outcome)));
    }
    for preset in pivot_st {
        let outcome = run_enhanced_bb_pivot_st_backtest(
            token,
            start,
            end,
            DEFAULT_CAPITAL,
            DEFAULT_UNDERLYING,
            DEFAULT_RUNS_DIR.into(),
            preset.params,
            preset.name,
            CostScale::Corrected,
        )
        .await?;
        finished.insert(outcome.name.clone(), outcome);
    }
    order
        .into_iter()
        .map(|name| finished.remove(&name).ok_or_else(|| format!("no outcome for {name}")))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    #[test]
    fn finds_bb_futures_presets_from_both_lists() {
        assert!(matches!(find_strategy("exit_80_140"), Ok(Preset::BbFutures(_))));
        assert!(matches!(
            find_strategy("v21_penetration_guard_recycle"),
            Ok(Preset::BbFutures(_))
        ));
    }

    #[test]
    fn finds_pivot_st_preset() {
        assert!(matches!(find_strategy("bb_h15_sl65_tp180"), Ok(Preset::PivotSt(_))));
    }

    #[test]
    fn resolve_presets_keeps_request_order_and_drops_duplicates() {
        let names = ["hold45".to_owned(), "bb_h15_sl65_tp180".to_owned(), "hold45".to_owned()];
        let presets = resolve_presets(&names).unwrap();
        let resolved = presets.iter().map(Preset::name).collect::<Vec<_>>();
        assert_eq!(resolved, ["hold45", "bb_h15_sl65_tp180"]);
    }

    #[test]
    fn resolve_presets_fails_on_the_first_unknown_name() {
        let names = ["hold45".to_owned(), "nope".to_owned()];
        assert!(resolve_presets(&names).err().unwrap().contains("unknown strategy: nope"));
    }

    #[test]
    fn unknown_strategy_is_an_error_naming_it() {
        let error = find_strategy("nope").err().unwrap();
        assert!(error.contains("unknown strategy: nope"), "{error}");
    }

    #[test]
    fn strategy_names_are_unique() {
        let names = strategy_names();
        let unique: std::collections::BTreeSet<_> = names.iter().collect();
        assert_eq!(names.len(), unique.len());
    }

    #[test]
    fn window_inside_bounds_is_unchanged() {
        assert_eq!(
            clamp_window(d(2025, 6, 1), d(2026, 1, 1)),
            Ok((d(2025, 6, 1), d(2026, 1, 1)))
        );
    }

    #[test]
    fn window_outside_bounds_is_clamped() {
        assert_eq!(
            clamp_window(d(2024, 1, 1), d(2027, 1, 1)),
            Ok((window_start(), window_end()))
        );
    }

    #[test]
    fn window_with_no_overlap_is_an_error() {
        assert!(clamp_window(d(2023, 1, 1), d(2023, 6, 1)).is_err());
    }

    #[test]
    fn explicit_token_beats_env() {
        assert_eq!(resolve_token(Some("new"), Some("old")).unwrap(), "new");
    }

    #[test]
    fn env_token_used_when_no_arg_or_arg_blank() {
        assert_eq!(resolve_token(None, Some("old")).unwrap(), "old");
        assert_eq!(resolve_token(Some("  "), Some("old")).unwrap(), "old");
    }

    #[test]
    fn missing_token_is_an_error() {
        assert!(resolve_token(None, None).is_err());
    }

    #[test]
    fn auth_rejection_maps_to_expired_token_hint() {
        for status in [401, 403] {
            let raw = format!("INDstocks rejected request to /market/x (HTTP {status})");
            let hint = explain_error(raw);
            assert!(hint.contains("token expired"), "{hint}");
            assert!(hint.contains("--token"), "{hint}");
        }
    }

    #[test]
    fn other_errors_pass_through() {
        let raw = "INDstocks request failed with HTTP status 500".to_owned();
        assert_eq!(explain_error(raw.clone()), raw);
    }

    #[test]
    fn defaults_match_documented_config() {
        assert_eq!(DEFAULT_CAPITAL, 10_000.0);
        assert_eq!(DEFAULT_UNDERLYING, "NSE_INDEX|Nifty 50");
    }
}
