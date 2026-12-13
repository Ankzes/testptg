#[cfg(test)]
mod v04_rules_tests {
    use super::*;

    fn meta() -> Value {
        serde_json::json!({"symbol":"TTMIONUSDT","status":"1","baseAsset":"TTMION",
            "baseAssetPrecision":3,"quoteAsset":"USDT","quotePrecision":2,
            "quoteAssetPrecision":2,"orderTypes":["LIMIT","MARKET","LIMIT_MAKER"],
            "isSpotTradingAllowed":true,"quoteAmountPrecision":"1","baseSizePrecision":"0",
            "quoteAmountPrecisionMarket":"1","tradeSideType":1,"st":false,
            "filters":[{"filterType":"PERCENT_PRICE_BY_SIDE","bidMultiplierUp":"0.2","askMultiplierDown":"0.2"}]})
    }

    #[test]
    fn zero_base_min_uses_step() {
        let r = Api::rules_from_symbol(&meta()).unwrap();
        assert_eq!(r.min_qty, D::new(1,3));
        assert_eq!(r.step, D::new(1,3));
        assert_eq!(r.min_notional, D::ONE);
    }
    #[test]
    fn negative_base_min_rejected() {
        let mut x = meta(); x["baseSizePrecision"] = serde_json::json!("-1");
        assert!(Api::rules_from_symbol(&x).is_err());
    }
    #[test]
    fn st_and_unknown_st_rejected() {
        for v in [serde_json::json!(true), serde_json::json!("true"), Value::Null] {
            let mut x=meta(); x["st"]=v;
            assert!(Api::rules_from_symbol(&x).is_err());
        }
        let mut x=meta(); x["st"]=serde_json::json!("false");
        assert!(Api::rules_from_symbol(&x).is_ok());
    }
    #[test]
    fn invalid_order_type_and_side_rejected() {
        let mut x=meta(); x["orderTypes"]=serde_json::json!(["LIMIT","MARKET"]);
        assert!(Api::rules_from_symbol(&x).is_err());
        let mut x=meta(); x["tradeSideType"]=serde_json::json!(2);
        assert!(Api::rules_from_symbol(&x).is_err());
    }
}
