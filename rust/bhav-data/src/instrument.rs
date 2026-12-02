//! INDstocks instrument-master parsing and index lookup helpers.

use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnderlyingSpec {
    pub key: &'static str,
    pub display: &'static str,
    pub exchange: &'static str,
    pub index_name: &'static str,
    pub lot_size: u32,
    pub atm_step: u32,
    pub futures_name: &'static str,
    pub futures_segment: &'static str,
}

pub const UNDERLYINGS: [UnderlyingSpec; 8] = [
    UnderlyingSpec {
        key: "NSE_INDEX|Nifty 50",
        display: "NIFTY 50",
        exchange: "NSE",
        index_name: "NIFTY 50",
        lot_size: 65,
        atm_step: 50,
        futures_name: "NIFTY",
        futures_segment: "NSE_FO",
    },
    UnderlyingSpec {
        key: "NSE_INDEX|Nifty Bank",
        display: "BANK NIFTY",
        exchange: "NSE",
        index_name: "NIFTY BANK",
        lot_size: 25,
        atm_step: 100,
        futures_name: "BANKNIFTY",
        futures_segment: "NSE_FO",
    },
    UnderlyingSpec {
        key: "NSE_INDEX|Nifty Fin Service",
        display: "FIN NIFTY",
        exchange: "NSE",
        index_name: "NIFTY FIN SERVICE",
        lot_size: 65,
        atm_step: 50,
        futures_name: "FINNIFTY",
        futures_segment: "NSE_FO",
    },
    UnderlyingSpec {
        key: "NSE_INDEX|NIFTY MID SELECT",
        display: "MIDCAP NIFTY",
        exchange: "NSE",
        index_name: "NIFTY MID SELECT",
        lot_size: 120,
        atm_step: 25,
        futures_name: "MIDCPNIFTY",
        futures_segment: "NSE_FO",
    },
    UnderlyingSpec {
        key: "NSE_INDEX|Nifty Next 50",
        display: "NIFTY NEXT 50",
        exchange: "NSE",
        index_name: "NIFTY NEXT 50",
        lot_size: 25,
        atm_step: 100,
        futures_name: "NIFTYNXT50",
        futures_segment: "NSE_FO",
    },
    UnderlyingSpec {
        key: "BSE_INDEX|SENSEX",
        display: "SENSEX",
        exchange: "BSE",
        index_name: "SENSEX",
        lot_size: 20,
        atm_step: 100,
        futures_name: "SENSEX",
        futures_segment: "BSE_FO",
    },
    UnderlyingSpec {
        key: "BSE_INDEX|BANKEX",
        display: "BANKEX",
        exchange: "BSE",
        index_name: "BANKEX",
        lot_size: 30,
        atm_step: 100,
        futures_name: "BANKEX",
        futures_segment: "BSE_FO",
    },
    UnderlyingSpec {
        key: "BSE_INDEX|SENSEX 50",
        display: "SENSEX 50",
        exchange: "BSE",
        index_name: "SENSEX 50",
        lot_size: 60,
        atm_step: 100,
        futures_name: "SENSEX50",
        futures_segment: "BSE_FO",
    },
];

pub fn underlying_by_key(key: &str) -> Option<&'static UnderlyingSpec> {
    UNDERLYINGS.iter().find(|spec| spec.key == key)
}

pub fn default_lot_size(key: &str) -> u32 {
    underlying_by_key(key).map_or(65, |spec| spec.lot_size)
}

pub fn default_atm_step(key: &str) -> u32 {
    underlying_by_key(key).map_or(50, |spec| spec.atm_step)
}

pub fn index_alias(key: &str) -> Option<(&'static str, &'static str)> {
    if matches!(key.to_ascii_uppercase().as_str(), "INDIA VIX" | "INDIA_VIX") {
        return Some(("NSE", "INDIA VIX"));
    }
    underlying_by_key(key).map(|spec| (spec.exchange, spec.index_name))
}

/// Parse the INDstocks index CSV into normalized `EXCHANGE:INDEX NAME` keys.
/// Rows missing any of the first three columns or containing blank values are ignored.
pub fn parse_index_master(csv_text: &str) -> Result<BTreeMap<String, String>, csv::Error> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(csv_text.as_bytes());
    let mut instruments = BTreeMap::new();
    for row in reader.records() {
        let row = row?;
        if row.len() < 3 {
            continue;
        }
        let exchange = row[0].trim().to_ascii_uppercase();
        let name = row[1].trim().to_ascii_uppercase();
        let id = row[2].trim();
        if !exchange.is_empty() && !name.is_empty() && !id.is_empty() {
            instruments.insert(format!("{exchange}:{name}"), id.to_owned());
        }
    }
    Ok(instruments)
}
