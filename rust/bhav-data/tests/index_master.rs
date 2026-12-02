use bhav_data::instrument::{index_alias, parse_index_master};

#[test]
fn index_master_parses_exchange_name_and_security_id_from_csv() {
    let csv = "exchange,name,security_id\nNSE,NIFTY 50,13\nBSE,SENSEX,1\n";
    let master = parse_index_master(csv).unwrap();
    assert_eq!(master.get("NSE:NIFTY 50").map(String::as_str), Some("13"));
    assert_eq!(master.get("BSE:SENSEX").map(String::as_str), Some("1"));
}

#[test]
fn supported_underlyings_resolve_to_indstocks_exchange_and_index_names() {
    assert_eq!(index_alias("NSE_INDEX|Nifty 50"), Some(("NSE", "NIFTY 50")));
    assert_eq!(index_alias("BSE_INDEX|SENSEX"), Some(("BSE", "SENSEX")));
    assert_eq!(index_alias("INDIA_VIX"), Some(("NSE", "INDIA VIX")));
    assert_eq!(index_alias("unknown"), None);
}

#[test]
fn index_master_handles_quoted_names_and_rejects_malformed_rows() {
    let csv = "exchange,name,security_id\nNSE,\"NIFTY FIN SERVICE\",37\nNSE,\"BAD,ROW\"\n";
    let master = parse_index_master(csv).unwrap();
    assert_eq!(
        master.get("NSE:NIFTY FIN SERVICE").map(String::as_str),
        Some("37")
    );
    assert_eq!(master.len(), 1);
}
