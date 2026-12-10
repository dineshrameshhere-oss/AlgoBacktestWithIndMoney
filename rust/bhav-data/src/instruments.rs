//! INDstocks option catalogue and expiry/strike resolution.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use chrono::NaiveDate;
use thiserror::Error;
use tokio::sync::{OnceCell, RwLock};

use crate::{
    client::{IndstocksClient, IndstocksError},
    instrument::underlying_by_key,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OptionContract {
    pub identifier: String,
    pub strike: i64,
    pub option_type: String,
    pub expiry: NaiveDate,
    pub live: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedOption {
    pub contract: OptionContract,
    pub adjusted: bool,
}

#[derive(Debug, Error)]
pub enum InstrumentResolverError {
    #[error(transparent)]
    Data(#[from] IndstocksError),
    #[error("no option expiry is available on or after {0}")]
    NoExpiry(NaiveDate),
    #[error("unsupported option underlying: {0}")]
    UnsupportedUnderlying(String),
}

#[derive(Clone)]
pub struct InstrumentResolver {
    client: IndstocksClient,
    underlying_key: String,
    option_prefix: String,
    cache_root: PathBuf,
    atm_step: i64,
    fallback_offsets: Vec<i64>,
    expiries: Arc<OnceCell<Vec<NaiveDate>>>,
    chains: Arc<RwLock<BTreeMap<NaiveDate, Vec<OptionContract>>>>,
}

impl InstrumentResolver {
    pub fn new(
        client: IndstocksClient,
        underlying_key: impl Into<String>,
    ) -> Result<Self, InstrumentResolverError> {
        let underlying_key = underlying_key.into();
        let spec = underlying_by_key(&underlying_key).ok_or_else(|| {
            InstrumentResolverError::UnsupportedUnderlying(underlying_key.clone())
        })?;
        Ok(Self {
            client,
            atm_step: spec.atm_step as i64,
            option_prefix: spec.futures_name.to_string(),
            cache_root: PathBuf::from("cache/indstocks"),
            underlying_key,
            fallback_offsets: vec![1, -1, 2, -2],
            expiries: Arc::new(OnceCell::new()),
            chains: Arc::new(RwLock::new(BTreeMap::new())),
        })
    }

    pub fn with_resolution(mut self, atm_step: i64, fallback_offsets: Vec<i64>) -> Self {
        self.atm_step = atm_step;
        self.fallback_offsets = fallback_offsets;
        self
    }

    pub fn atm_strike(&self, reference_price: f64) -> Option<i64> {
        atm_strike(reference_price, self.atm_step)
    }

    pub fn atm_step(&self) -> i64 {
        self.atm_step
    }

    /// Set expiries directly (bypasses API call) - for local expiry calculation
    pub fn set_expiries(&self, expiries: Vec<NaiveDate>) -> Result<(), InstrumentResolverError> {
        self.expiries
            .set(expiries)
            .map_err(|_| InstrumentResolverError::Data(IndstocksError::InvalidOptionCatalogue))
    }

    pub async fn expiries(&self) -> Result<&[NaiveDate], InstrumentResolverError> {
        let today = chrono::Utc::now()
            .with_timezone(&chrono_tz::Asia::Kolkata)
            .date_naive();
        let start = today
            .checked_sub_days(chrono::Days::new(365 * 5))
            .unwrap_or(today);
        let end = today
            .checked_add_days(chrono::Days::new(365))
            .unwrap_or(today);
        let expiries = self
            .expiries
            .get_or_try_init(|| async {
                // Cached option contracts define the real expiries; the API is a fallback.
                let cached =
                    cache_option_expiries(&self.cache_root, &self.option_prefix, start, end);
                if !cached.is_empty() {
                    return Ok(cached);
                }
                self.client
                    .option_expiries(&self.underlying_key, start, end)
                    .await
            })
            .await?;
        Ok(expiries)
    }

    pub async fn nearest_expiry(
        &self,
        on_date: NaiveDate,
    ) -> Result<NaiveDate, InstrumentResolverError> {
        self.expiries()
            .await?
            .iter()
            .copied()
            .find(|expiry| *expiry >= on_date)
            .ok_or(InstrumentResolverError::NoExpiry(on_date))
    }

    pub async fn resolve(
        &self,
        expiry: NaiveDate,
        strike: i64,
        option_type: &str,
    ) -> Result<Option<ResolvedOption>, InstrumentResolverError> {
        if !matches!(option_type, "CE" | "PE") {
            return Ok(None);
        }
        if !self.chains.read().await.contains_key(&expiry) {
            let mut chains = self.chains.write().await;
            if !chains.contains_key(&expiry) {
                let cached = cache_option_chain(&self.cache_root, &self.option_prefix, expiry);
                let chain = if cached.is_empty() {
                    self.client
                        .option_chain(&self.underlying_key, expiry)
                        .await?
                } else {
                    cached
                };
                chains.insert(expiry, chain);
            }
        }
        let cache = self.chains.read().await;
        let contracts = cache.get(&expiry).expect("chain inserted");
        Ok(resolve_option(
            contracts,
            expiry,
            strike,
            option_type,
            self.atm_step,
            &self.fallback_offsets,
        ))
    }
}

const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];

/// Parse `instrument=NIFTY25APR0323200CE` into (expiry, strike, type, identifier).
fn parse_cached_option_name(name: &str, prefix: &str) -> Option<(NaiveDate, i64, String, String)> {
    let identifier = name.strip_prefix("instrument=")?;
    let body = identifier.strip_prefix(prefix)?;
    let option_type = if body.ends_with("CE") {
        "CE"
    } else if body.ends_with("PE") {
        "PE"
    } else {
        return None;
    };
    let body = &body[..body.len() - 2]; // YY MON DD STRIKE
    if body.len() < 8 {
        return None;
    }
    let year = 2000 + body.get(0..2)?.parse::<i32>().ok()?;
    let month_str = body.get(2..5)?;
    let month = MONTHS.iter().position(|m| *m == month_str)? as u32 + 1;
    let day = body.get(5..7)?.parse::<u32>().ok()?;
    let strike = body.get(7..)?.parse::<i64>().ok()?;
    let expiry = NaiveDate::from_ymd_opt(year, month, day)?;
    Some((
        expiry,
        strike,
        option_type.to_owned(),
        identifier.to_owned(),
    ))
}

fn cached_option_dir(cache_root: &Path) -> PathBuf {
    cache_root.join("provider=INDstocks")
}

/// Expiries that actually have cached option contracts in the range.
pub fn cache_option_expiries(
    cache_root: &Path,
    prefix: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Vec<NaiveDate> {
    let dir = cached_option_dir(cache_root);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut expiries = BTreeSet::new();
    for entry in entries.flatten() {
        if let Some((expiry, _, _, _)) =
            parse_cached_option_name(&entry.file_name().to_string_lossy(), prefix)
            && expiry >= start
            && expiry <= end
        {
            expiries.insert(expiry);
        }
    }
    expiries.into_iter().collect()
}

/// Option chain for one expiry, built from cached contract identifiers.
pub fn cache_option_chain(
    cache_root: &Path,
    prefix: &str,
    expiry: NaiveDate,
) -> Vec<OptionContract> {
    let dir = cached_option_dir(cache_root);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut contracts: Vec<OptionContract> = entries
        .flatten()
        .filter_map(|entry| {
            let (cached_expiry, strike, option_type, identifier) =
                parse_cached_option_name(&entry.file_name().to_string_lossy(), prefix)?;
            (cached_expiry == expiry).then_some(OptionContract {
                identifier,
                strike,
                option_type,
                expiry,
                live: false,
            })
        })
        .collect();
    contracts.sort_by(|a, b| {
        a.strike
            .cmp(&b.strike)
            .then(a.option_type.cmp(&b.option_type))
    });
    contracts
}

/// Python-compatible round-to-nearest, ties-to-even ATM strike calculation.
pub fn atm_strike(reference_price: f64, step: i64) -> Option<i64> {
    if !reference_price.is_finite() || step <= 0 {
        return None;
    }
    let rounded = (reference_price / step as f64).round_ties_even();
    if rounded < i64::MIN as f64 || rounded >= i64::MAX as f64 {
        return None;
    }
    (rounded as i64).checked_mul(step)
}

pub fn resolve_option(
    contracts: &[OptionContract],
    expiry: NaiveDate,
    strike: i64,
    option_type: &str,
    atm_step: i64,
    fallback_offsets: &[i64],
) -> Option<ResolvedOption> {
    let key = (strike, option_type);
    if let Some(contract) = contracts
        .iter()
        .find(|c| c.expiry == expiry && (c.strike, c.option_type.as_str()) == key)
    {
        return Some(ResolvedOption {
            contract: contract.clone(),
            adjusted: false,
        });
    }
    fallback_offsets.iter().find_map(|offset| {
        let fallback_strike = strike.checked_add(offset.checked_mul(atm_step)?)?;
        contracts
            .iter()
            .find(|c| {
                c.expiry == expiry && c.strike == fallback_strike && c.option_type == option_type
            })
            .cloned()
            .map(|contract| ResolvedOption {
                contract,
                adjusted: true,
            })
    })
}

pub fn supported_option_underlying(key: &str) -> bool {
    underlying_by_key(key).is_some()
}
