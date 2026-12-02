//! INDstocks option catalogue and expiry/strike resolution.

use std::{collections::BTreeMap, sync::Arc};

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

pub struct InstrumentResolver {
    client: IndstocksClient,
    underlying_key: String,
    atm_step: i64,
    fallback_offsets: Vec<i64>,
    expiries: OnceCell<Vec<NaiveDate>>,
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
            underlying_key,
            fallback_offsets: vec![1, -1, 2, -2],
            expiries: OnceCell::new(),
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
            let chain = self
                .client
                .option_chain(&self.underlying_key, expiry)
                .await?;
            self.chains.write().await.entry(expiry).or_insert(chain);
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
