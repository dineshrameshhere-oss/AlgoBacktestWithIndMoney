//! Local NIFTY expiry calculation - no API call needed
//! NIFTY weekly: Every Thursday
//! NIFTY monthly: Last Thursday of each month

use chrono::{Datelike, NaiveDate, Weekday};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Generate all NIFTY weekly expiries (Thursdays) in a date range
pub fn nifty_weekly_expiries(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    let mut expiries = Vec::new();
    let mut day = start;

    // Find first Thursday on or after start
    while day.weekday() != Weekday::Thu {
        if let Some(next) = day.succ_opt() {
            day = next;
        } else {
            break;
        }
    }

    while day <= end {
        expiries.push(day);
        // Next Thursday = +7 days
        if let Some(next) = day.checked_add_days(chrono::Days::new(7)) {
            day = next;
        } else {
            break;
        }
    }
    expiries
}

/// Get the last Thursday of a given month/year
fn last_thursday_of_month(year: i32, month: u32) -> NaiveDate {
    // Start from first day of next month, go back to find last Thursday
    let next_month = if month == 12 { 1 } else { month + 1 };
    let next_year = if month == 12 { year + 1 } else { year };

    let first_of_next = NaiveDate::from_ymd_opt(next_year, next_month, 1).expect("valid date");

    let mut day = first_of_next.pred_opt().expect("valid date");
    while day.weekday() != Weekday::Thu {
        day = day.pred_opt().expect("valid date");
    }
    day
}

/// Generate all NIFTY monthly expiries (last Thursday of each month) in range
pub fn nifty_monthly_expiries(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    let mut expiries = Vec::new();
    let mut year = start.year();
    let mut month = start.month();

    while true {
        let expiry = last_thursday_of_month(year, month);
        if expiry > end {
            break;
        }
        if expiry >= start {
            expiries.push(expiry);
        }

        month += 1;
        if month > 12 {
            month = 1;
            year += 1;
        }

        // Safety break
        if year > end.year() + 1 {
            break;
        }
    }
    expiries
}

/// Generate all NIFTY expiries (weekly + monthly) in range
/// Returns sorted unique expiries
pub fn nifty_all_expiries(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    let mut all = nifty_weekly_expiries(start, end);
    all.extend(nifty_monthly_expiries(start, end));
    all.sort();
    all.dedup();
    all
}

/// Get blocked dates (2-3 days before monthly expiry) - same logic as original
pub fn blocked_monthly_expiry_dates_from(
    expiries: &[NaiveDate],
    start: NaiveDate,
    end: NaiveDate,
) -> BTreeSet<NaiveDate> {
    use std::collections::BTreeMap;

    let mut monthly: BTreeMap<(i32, u32), NaiveDate> = BTreeMap::new();
    for &expiry in expiries {
        monthly
            .entry((expiry.year(), expiry.month()))
            .and_modify(|latest| {
                if expiry > *latest {
                    *latest = expiry;
                }
            })
            .or_insert(expiry);
    }
    let mut blocked = BTreeSet::new();
    let mut day = start;
    while day <= end {
        if let Some(expiry) = monthly.get(&(day.year(), day.month())) {
            let days = (*expiry - day).num_days();
            if days == 2 || days == 3 {
                blocked.insert(day);
            }
        }
        let Some(next) = day.succ_opt() else { break };
        day = next;
    }
    blocked
}

/// Generate NIFTY futures roll locally - no API call needed
/// Returns FuturesRoll with contracts for each MONTHLY expiry (last Thursday)
/// Matches cache structure which has monthly expiry contracts
pub fn nifty_futures_roll_local(
    underlying_key: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<crate::futures::FuturesRoll, crate::client::IndstocksError> {
    let spec = crate::instrument::underlying_by_key(underlying_key).ok_or_else(|| {
        crate::client::IndstocksError::UnsupportedUnderlying(underlying_key.to_owned())
    })?;

    // Generate monthly expiries (last Thursday of each month) from start-45d to end+45d
    let calc_start = start
        .checked_sub_days(chrono::Days::new(45))
        .unwrap_or(start);
    let calc_end = end.checked_add_days(chrono::Days::new(45)).unwrap_or(end);

    let expiries = nifty_monthly_expiries(calc_start, calc_end);

    // Build FuturesContract for each monthly expiry
    // Cache uses format: NIFTY{YY}{MON}{DD}FUT (e.g., NIFTY25APR24FUT)
    let month_abbr = [
        "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
    ];
    let mut contracts = Vec::new();
    for expiry in expiries {
        if expiry > calc_end {
            break;
        }
        let year_2digit = expiry.year() % 100;
        let month_str = month_abbr[(expiry.month() - 1) as usize];
        let day_2digit = format!("{:02}", expiry.day());
        let identifier = format!(
            "NIFTY{:02}{}{}{}",
            year_2digit, month_str, day_2digit, "FUT"
        );

        contracts.push(crate::futures::FuturesContract { expiry, identifier });
    }

    Ok(crate::futures::FuturesRoll::new(contracts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_weekly_expiries() {
        let start = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2025, 4, 30).unwrap();
        let expiries = nifty_weekly_expiries(start, end);
        // April 2025 Thursdays: 3, 10, 17, 24
        assert_eq!(expiries.len(), 4);
        assert_eq!(expiries[0], NaiveDate::from_ymd_opt(2025, 4, 3).unwrap());
        assert_eq!(expiries[3], NaiveDate::from_ymd_opt(2025, 4, 24).unwrap());
    }

    #[test]
    fn test_monthly_expiries() {
        let start = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2025, 12, 31).unwrap();
        let expiries = nifty_monthly_expiries(start, end);
        // Last Thursdays: Apr 24, May 29, Jun 26, Jul 31, Aug 28, Sep 25, Oct 30, Nov 27, Dec 25* (2025)
        assert_eq!(expiries.len(), 9);
        assert_eq!(expiries[0], NaiveDate::from_ymd_opt(2025, 4, 24).unwrap());
    }

    #[test]
    fn test_blocked_dates() {
        let expiries = vec![
            NaiveDate::from_ymd_opt(2025, 4, 24).unwrap(), // Monthly expiry
            NaiveDate::from_ymd_opt(2025, 4, 17).unwrap(), // Weekly
        ];
        let start = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2025, 4, 30).unwrap();
        let blocked = blocked_monthly_expiry_dates_from(&expiries, start, end);
        // 2-3 days before monthly (Apr 24) = Apr 21, 22
        assert!(blocked.contains(&NaiveDate::from_ymd_opt(2025, 4, 21).unwrap()));
        assert!(blocked.contains(&NaiveDate::from_ymd_opt(2025, 4, 22).unwrap()));
        assert_eq!(blocked.len(), 2);
    }

    #[test]
    fn test_futures_roll_local() {
        let start = NaiveDate::from_ymd_opt(2025, 4, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2025, 4, 30).unwrap();
        let roll = nifty_futures_roll_local("NSE_INDEX|Nifty 50", start, end).unwrap();
        assert!(!roll.contracts().is_empty());
        println!("Contracts: {:?}", roll.contracts());
    }
}

/// Scan cache directory for available NIFTY futures contract identifiers
/// Returns a map of expiry date -> contract identifier
pub fn scan_cache_for_futures_contracts(
    cache_root: &Path,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<BTreeMap<NaiveDate, String>, std::io::Error> {
    let mut contracts = BTreeMap::new();
    let provider_dir = cache_root.join("provider=INDstocks");

    if !provider_dir.exists() {
        return Ok(contracts);
    }

    for entry in std::fs::read_dir(provider_dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();

        // Look for instrument=NIFTY...FUT
        if name.starts_with("instrument=NIFTY") && name.ends_with("FUT") {
            // Extract identifier: NIFTY25APR24FUT
            let identifier = name.strip_prefix("instrument=").unwrap_or(&name);

            // Parse date from identifier: NIFTY{YY}{MON}{DD}FUT
            // e.g., NIFTY25APR24FUT -> 2025-04-24
            if identifier.len() >= 13
                && identifier.starts_with("NIFTY")
                && identifier.ends_with("FUT")
            {
                let date_part = &identifier[5..identifier.len() - 3]; // "25APR24"
                if date_part.len() == 7 {
                    let year_str = &date_part[0..2];
                    let month_str = &date_part[2..5];
                    let day_str = &date_part[5..7];

                    let year = 2000 + year_str.parse::<i32>().unwrap_or(0);
                    let month = month_str_to_num(month_str);
                    let day = day_str.parse::<u32>().unwrap_or(0);

                    if let Some(expiry) = NaiveDate::from_ymd_opt(year, month, day) {
                        if expiry >= start && expiry <= end {
                            contracts.insert(expiry, identifier.to_string());
                        }
                    }
                }
            }
        }
    }

    Ok(contracts)
}

fn month_str_to_num(s: &str) -> u32 {
    match s {
        "JAN" => 1,
        "FEB" => 2,
        "MAR" => 3,
        "APR" => 4,
        "MAY" => 5,
        "JUN" => 6,
        "JUL" => 7,
        "AUG" => 8,
        "SEP" => 9,
        "OCT" => 10,
        "NOV" => 11,
        "DEC" => 12,
        _ => 0,
    }
}

/// Generate futures roll using cache-scanned contracts (matches cache exactly)
pub fn nifty_futures_roll_from_cache(
    underlying_key: &str,
    start: NaiveDate,
    end: NaiveDate,
    cache_root: &Path,
) -> Result<crate::futures::FuturesRoll, crate::client::IndstocksError> {
    let spec = crate::instrument::underlying_by_key(underlying_key).ok_or_else(|| {
        crate::client::IndstocksError::UnsupportedUnderlying(underlying_key.to_owned())
    })?;

    // Extend range for roll calculation
    let calc_start = start
        .checked_sub_days(chrono::Days::new(45))
        .unwrap_or(start);
    let calc_end = end.checked_add_days(chrono::Days::new(45)).unwrap_or(end);

    // Scan cache for available contracts
    let cache_contracts = scan_cache_for_futures_contracts(cache_root, calc_start, calc_end)
        .map_err(|e| crate::client::IndstocksError::Cache(e.to_string()))?;

    // Use ONLY cache contracts - they define the actual expiries with data
    let mut all_contracts: Vec<_> = cache_contracts
        .into_iter()
        .map(|(expiry, identifier)| crate::futures::FuturesContract { expiry, identifier })
        .collect();

    // Sort by expiry
    all_contracts.sort_by_key(|c| c.expiry);

    // If no cache contracts found, fall back to local calculation
    if all_contracts.is_empty() {
        let local_expiries = nifty_monthly_expiries(calc_start, calc_end);
        let month_abbr = [
            "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
        ];
        for expiry in local_expiries {
            let year_2digit = expiry.year() % 100;
            let month_str = month_abbr[(expiry.month() - 1) as usize];
            let day_2digit = format!("{:02}", expiry.day());
            let identifier = format!(
                "NIFTY{:02}{}{}{}",
                year_2digit, month_str, day_2digit, "FUT"
            );
            all_contracts.push(crate::futures::FuturesContract { expiry, identifier });
        }
    }

    Ok(crate::futures::FuturesRoll::new(all_contracts))
}
