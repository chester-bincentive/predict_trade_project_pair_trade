use serde_json::{Value, json};

/// Pure parity port for pairtrading.strategy_signal.decide, with no I/O.
pub(crate) fn decide(features: &Value) -> Value {
    if features.get("history_ready").and_then(Value::as_bool) != Some(true) {
        return no_trade("spread_history_not_ready");
    }
    let (
        Some(min_ou),
        Some(ou_count),
        Some(min_rv),
        Some(rv_count),
        Some(seconds_left),
        Some(min_seconds_left),
    ) = (
        integer(features.get("min_ou_history_markets")),
        integer(features.get("ou_history_count")),
        integer(features.get("min_rv_history_markets")),
        integer(features.get("rv_history_count")),
        finite_number(features.get("market_seconds_left")),
        finite_number(features.get("min_market_time_left_seconds")),
    )
    else {
        return no_trade("incomplete_readiness_features");
    };
    if ou_count < min_ou {
        return no_trade("ou_history_not_ready");
    }
    if rv_count < min_rv {
        return no_trade("rv_history_not_ready");
    }
    if seconds_left <= min_seconds_left {
        return no_trade("market_entry_cutoff");
    }

    let (Some(ou), Some(rv10), Some(rv_q90), Some(threshold)) = (
        finite_number(features.get("ou_score")),
        finite_number(features.get("rv10")),
        finite_number(features.get("rv_q90")),
        finite_number(features.get("ou_entry_threshold")),
    ) else {
        return no_trade("incomplete_features");
    };
    if threshold <= 0.0 {
        return no_trade("invalid_threshold");
    }
    if rv10 < 0.0 || rv_q90 < 0.0 {
        return no_trade("invalid_rv_feature");
    }
    if ou.abs() <= threshold {
        return no_trade("ou_threshold_not_met");
    }
    if rv10 <= rv_q90 {
        return no_trade("rv10_q90_not_met");
    }

    let direction = if ou < 0.0 { "UP" } else { "DOWN" };
    json!({
        "action":"BUY", "direction":direction,
        "signal":if direction == "UP" { "LOW_SPREAD" } else { "HIGH_SPREAD" },
        "reason":"ou_and_rv_filters_met"
    })
}

fn no_trade(reason: &str) -> Value {
    json!({"action":"NO_TRADE", "direction":null, "reason":reason})
}

fn finite_number(value: Option<&Value>) -> Option<f64> {
    let value = value?;
    let number = match value {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.parse::<f64>().ok()?,
        _ => return None,
    };
    number.is_finite().then_some(number)
}

fn integer(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    match value {
        Value::Number(n) => n.as_i64().or_else(|| {
            let n = n.as_f64()?;
            n.is_finite().then_some(n.trunc() as i64)
        }),
        Value::String(s) => s.parse::<i64>().ok().or_else(|| {
            let n = s.parse::<f64>().ok()?;
            n.is_finite().then_some(n.trunc() as i64)
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::decide;
    use serde_json::{Value, json};

    fn ready() -> Value {
        json!({
            "history_ready":true, "min_ou_history_markets":100, "ou_history_count":100,
            "min_rv_history_markets":100, "rv_history_count":100,
            "market_seconds_left":90.0, "min_market_time_left_seconds":20.0,
            "ou_score":-3.1, "rv10":0.012, "rv_q90":0.01, "ou_entry_threshold":3.0
        })
    }
    fn reason(value: &Value) -> String {
        decide(value)["reason"].as_str().unwrap().to_owned()
    }

    #[test]
    fn parity_for_buy_directions_and_all_entry_gates() {
        let mut f = ready();
        assert_eq!(
            decide(&f),
            json!({
                "action":"BUY","direction":"UP","signal":"LOW_SPREAD","reason":"ou_and_rv_filters_met"
            })
        );
        f["ou_score"] = json!(3.1);
        assert_eq!(decide(&f)["direction"], "DOWN");
        assert_eq!(decide(&f)["signal"], "HIGH_SPREAD");

        f = ready();
        f["history_ready"] = json!(false);
        assert_eq!(reason(&f), "spread_history_not_ready");
        f = ready();
        f["ou_history_count"] = json!(99);
        assert_eq!(reason(&f), "ou_history_not_ready");
        f = ready();
        f["rv_history_count"] = json!(99);
        assert_eq!(reason(&f), "rv_history_not_ready");
        f = ready();
        f["market_seconds_left"] = json!(20.0);
        assert_eq!(reason(&f), "market_entry_cutoff");
        f = ready();
        f["ou_score"] = json!(-3.0);
        assert_eq!(reason(&f), "ou_threshold_not_met");
        f = ready();
        f["rv10"] = json!(0.01);
        assert_eq!(reason(&f), "rv10_q90_not_met");
    }

    #[test]
    fn parity_for_invalid_and_incomplete_features() {
        let mut f = ready();
        f["ou_entry_threshold"] = json!(0.0);
        assert_eq!(reason(&f), "invalid_threshold");
        f = ready();
        f["rv10"] = json!(-0.1);
        assert_eq!(reason(&f), "invalid_rv_feature");
        f = ready();
        f.as_object_mut().unwrap().remove("ou_score");
        assert_eq!(reason(&f), "incomplete_features");
        f = ready();
        f["ou_score"] = json!(true);
        assert_eq!(reason(&f), "incomplete_features");
        f = json!({"history_ready":true});
        assert_eq!(reason(&f), "incomplete_readiness_features");
    }
}
