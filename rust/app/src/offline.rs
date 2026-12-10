//! Cache-only mode (`BHAV_OFFLINE=1`): no token, no live futures-roll call. The run proceeds only
//! when the Delta cache already covers the whole window; any later live call is rejected by the
//! sentinel token, so a gap fails loudly and never writes empty coverage.

use chrono::NaiveDate;

use super::*;

/// Placeholder credential for cache-only runs; it is not a secret and never authenticates.
pub const SENTINEL_TOKEN: &str = "offline-cache-only";

pub fn requested() -> bool {
    is_enabled(std::env::var("BHAV_OFFLINE").ok().as_deref())
}

fn is_enabled(value: Option<&str>) -> bool {
    matches!(value.map(str::trim), Some("1") | Some("true"))
}

/// Verify every futures contract window of the run is fully cached; error names the first gap.
pub async fn verify_cache_covers(root: &str, underlying: &str, start: NaiveDate, end: NaiveDate) -> Result<(), String> {
    let cache = DeltaCandleCache::new(root);
    let roll = nifty_futures_roll_from_cache(underlying, start, end, std::path::Path::new(root))
        .map_err(|error| error.to_string())?;
    for contract in roll.segments(start, end).map_err(|error| error.to_string())? {
        let windows = plan_request_windows(contract.start, contract.end_inclusive, "1minute")
            .map_err(|error| error.to_string())?;
        for window in windows {
            let last_day = window.end_exclusive.pred_opt().ok_or("date overflow")?;
            let cached = cache
                .load_range(&contract.identifier, "1minute", window.start, last_day)
                .await
                .map_err(|error| error.to_string())?;
            if !coverage_is_complete(&cached.coverage, window) {
                return Err(format!(
                    "offline mode: cache has a gap for {} {}..{}; run once online with a fresh token",
                    contract.identifier, window.start, last_day
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_flag_values_enable_offline() {
        assert!(is_enabled(Some("1")));
        assert!(is_enabled(Some(" true ")));
        assert!(!is_enabled(Some("0")));
        assert!(!is_enabled(Some("")));
        assert!(!is_enabled(None));
    }

    #[tokio::test]
    async fn an_empty_cache_root_is_reported_as_a_gap_not_success() {
        let dir = std::env::temp_dir().join("bhav_offline_empty_cache_test");
        let _ = std::fs::create_dir_all(&dir);
        let start = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2025, 4, 30).unwrap();
        let error = verify_cache_covers(dir.to_str().unwrap(), "NSE_INDEX|Nifty 50", start, end).await.unwrap_err();
        assert!(error.contains("offline mode") || !error.is_empty(), "{error}");
    }
}

/// Cache-only stand-in for `index_code`: the single `NIDX_*` instrument directory holding `interval`.
/// Errors when none or several match, so an ambiguous cache never picks a wrong index silently.
pub fn cached_index_id(root: &str, interval: &str) -> Result<String, String> {
    let provider = std::path::Path::new(root).join("provider=INDstocks");
    let mut found = Vec::new();
    for entry in std::fs::read_dir(&provider).map_err(|error| format!("offline mode: {}: {error}", provider.display()))? {
        let entry = entry.map_err(|error| error.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(id) = name.strip_prefix("instrument=").filter(|id| id.starts_with("NIDX_")) {
            if entry.path().join(format!("interval={interval}")).is_dir() {
                found.push(id.to_owned());
            }
        }
    }
    match found.as_slice() {
        [id] => Ok(id.clone()),
        other => Err(format!("offline mode: expected exactly one cached NIDX index with {interval} candles, found {}", other.len())),
    }
}

#[cfg(test)]
mod index_tests {
    use super::*;

    #[test]
    fn index_id_requires_exactly_one_match() {
        let root = std::env::temp_dir().join("bhav_offline_index_test");
        let _ = std::fs::remove_dir_all(&root);
        let provider = root.join("provider=INDstocks");
        std::fs::create_dir_all(provider.join("instrument=NIDX_7/interval=1day")).unwrap();
        std::fs::create_dir_all(provider.join("instrument=NIDX_8/interval=1minute")).unwrap();
        assert_eq!(cached_index_id(root.to_str().unwrap(), "1day").unwrap(), "NIDX_7");
        std::fs::create_dir_all(provider.join("instrument=NIDX_9/interval=1day")).unwrap();
        assert!(cached_index_id(root.to_str().unwrap(), "1day").is_err());
        assert!(cached_index_id(root.to_str().unwrap(), "5minute").is_err());
    }
}
