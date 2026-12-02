//! INDstocks front-month futures catalogue and date-range segmentation.

use chrono::{Days, NaiveDate};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesContract {
    pub expiry: NaiveDate,
    /// A live `NFO_...`/`BFO_...` scrip code or an expired trading symbol.
    pub identifier: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesWindow {
    pub start: NaiveDate,
    pub end_inclusive: NaiveDate,
    pub identifier: String,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum FuturesRollError {
    #[error("no INDstocks futures contracts cover {start} through {end}")]
    NoCoverage { start: NaiveDate, end: NaiveDate },
    #[error("date overflow while building futures roll")]
    DateOverflow,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FuturesRoll {
    contracts: Vec<FuturesContract>,
}

impl FuturesRoll {
    pub fn new(mut contracts: Vec<FuturesContract>) -> Self {
        contracts.sort_by_key(|contract| contract.expiry);
        contracts.dedup_by(|a, b| a.expiry == b.expiry);
        Self { contracts }
    }

    pub fn front_month(&self, date: NaiveDate) -> Option<&str> {
        self.contracts
            .iter()
            .find(|contract| contract.expiry >= date)
            .map(|contract| contract.identifier.as_str())
    }

    /// Split a run into consecutive front-month ranges. Expiry date stays with the expiring
    /// contract; the next contract starts the following calendar day, matching Bhav's behavior.
    pub fn segments(
        &self,
        start: NaiveDate,
        end: NaiveDate,
    ) -> Result<Vec<FuturesWindow>, FuturesRollError> {
        if start > end {
            return Err(FuturesRollError::NoCoverage { start, end });
        }
        let mut cursor = start;
        let mut segments = Vec::new();
        for contract in self
            .contracts
            .iter()
            .filter(|contract| contract.expiry >= start)
        {
            if cursor > end {
                break;
            }
            let segment_end = contract.expiry.min(end);
            if cursor <= segment_end {
                segments.push(FuturesWindow {
                    start: cursor,
                    end_inclusive: segment_end,
                    identifier: contract.identifier.clone(),
                });
                cursor = segment_end
                    .checked_add_days(Days::new(1))
                    .ok_or(FuturesRollError::DateOverflow)?;
            }
        }
        if cursor <= end || segments.is_empty() {
            return Err(FuturesRollError::NoCoverage { start, end });
        }
        Ok(segments)
    }

    pub fn contracts(&self) -> &[FuturesContract] {
        &self.contracts
    }
}
