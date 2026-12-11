use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::{Instant, interval, sleep, timeout};

use crate::Engine;
use crate::book_state::{BookCache, BookState};
use crate::feature_engine::{FeatureEngine, FeatureSettings};
use crate::market_data::{FeedConfig, FeedEvent, MarketPair, run_feed};

const GAMMA_API: &str = "https://gamma-api.polymarket.com";

#[derive(Clone)]
struct RuntimeSettings {
    live_db_path: PathBuf,
    history_db_path: PathBuf,
    binance_key: String,
    binance_secret: String,
    match_tolerance_seconds: f64,
    max_quote_age_seconds: f64,
    max_book_age_seconds: f64,
    bucket_seconds: u32,
    history_window: usize,
    rv_history_window: usize,
    min_history: usize,
    min_ou_history: usize,
    min_rv_history: usize,
    entry_threshold: f64,
    exit_threshold: f64,
    trade_mode: TradeMode,
    min_market_left: f64,
    max_hold_seconds: f64,
    shares: f64,
    min_order_size: f64,
    fee_coefficient: f64,
    buy_offset_ticks: u32,
    buy_ttl_seconds: f64,
    poll_seconds: f64,
    resolution_grace_seconds: f64,
    duration_seconds: Option<f64>,
    discord_webhook_url: Option<String>,
    discord_mention_user_id: String,
    discord_interval_seconds: f64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum TradeMode {
    Standard,
    HoldToSettlement,
}

impl Default for TradeMode {
    fn default() -> Self {
        Self::Standard
    }
}

impl TradeMode {
    fn from_env() -> Result<Self, String> {
        match std::env::var("PAIR_RUST_TRADE_MODE")
            .unwrap_or_else(|_| "standard".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "standard" => Ok(Self::Standard),
            "hold_to_settlement" => Ok(Self::HoldToSettlement),
            value => Err(format!(
                "PAIR_RUST_TRADE_MODE must be standard or hold_to_settlement, got {value}"
            )),
        }
    }

    fn skips_exits(self) -> bool {
        self == Self::HoldToSettlement
    }
}

fn entry_price_allowed(mode: TradeMode, ask: f64) -> bool {
    ask.is_finite() && ask > 0.0 && (!mode.skips_exits() || ask >= 0.20)
}

impl RuntimeSettings {
    fn from_env() -> Result<Self, String> {
        let parse_f64 = |name: &str, default: f64, min: f64| -> Result<f64, String> {
            let value = std::env::var(name)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(|s| {
                    s.parse::<f64>()
                        .map_err(|_| format!("{name} must be numeric"))
                })
                .transpose()?
                .unwrap_or(default);
            if !value.is_finite() || value < min {
                return Err(format!("{name} must be >= {min}"));
            }
            Ok(value)
        };
        let parse_usize = |name: &str, default: usize, min: usize| -> Result<usize, String> {
            let value = std::env::var(name)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(|s| {
                    s.parse::<usize>()
                        .map_err(|_| format!("{name} must be an integer"))
                })
                .transpose()?
                .unwrap_or(default);
            if value < min {
                return Err(format!("{name} must be >= {min}"));
            }
            Ok(value)
        };
        let default_db = PathBuf::from("data/live_pair_trading.sqlite3");
        let live_db_path = std::env::var_os("PAIR_LIVE_DB_PATH")
            .map(PathBuf::from)
            .unwrap_or(default_db);
        let history_db_path = std::env::var_os("PAIR_DB_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data/pair_trading.sqlite3"));
        let min_market_left = parse_f64("PAIR_MIN_MARKET_TIME_LEFT_SECONDS", 60.0, 1.0)?.max(60.0);
        let max_hold_seconds = parse_f64("PAIR_MAX_HOLD_SECONDS", 60.0, 1.0)?;
        let result = Self {
            live_db_path,
            history_db_path,
            binance_key: std::env::var("BINANCE_API_KEY").unwrap_or_default(),
            binance_secret: std::env::var("BINANCE_API_SECRET").unwrap_or_default(),
            match_tolerance_seconds: parse_f64("PAIR_MATCH_TOLERANCE_SECONDS", 2.0, 0.0)?,
            max_quote_age_seconds: parse_f64("PAIR_MAX_QUOTE_AGE_SECONDS", 3.0, 0.1)?,
            max_book_age_seconds: parse_f64("PAIR_LIVE_MAX_BOOK_AGE_SECONDS", 2.0, 0.1)?,
            bucket_seconds: parse_usize("PAIR_BUCKET_SECONDS", 60, 1)? as u32,
            history_window: parse_usize("PAIR_HISTORY_WINDOW_MARKETS", 100, 2)?,
            rv_history_window: parse_usize("PAIR_RV_HISTORY_WINDOW_MARKETS", 100, 2)?,
            min_history: parse_usize("PAIR_MIN_HISTORY_MARKETS", 50, 2)?,
            min_ou_history: parse_usize("PAIR_MIN_OU_HISTORY_MARKETS", 100, 2)?,
            min_rv_history: parse_usize("PAIR_MIN_RV_HISTORY_MARKETS", 100, 2)?,
            entry_threshold: parse_f64("PAIR_OU_ENTRY_THRESHOLD", 3.0, 0.1)?,
            exit_threshold: parse_f64("PAIR_OU_EXIT_THRESHOLD", 1.5, 0.1)?,
            trade_mode: TradeMode::from_env()?,
            min_market_left,
            max_hold_seconds,
            shares: parse_f64("PAIR_MIN_SHARES", 5.0, 1.0)?,
            min_order_size: parse_f64("PAIR_POLY_MIN_ORDER_SIZE", 5.0, 1.0)?,
            fee_coefficient: parse_f64("PAIR_TAKER_FEE_COEFFICIENT", 0.07, 0.0)?,
            buy_offset_ticks: parse_usize("PAIR_LIVE_BUY_PRICE_OFFSET_TICKS", 3, 1)? as u32,
            buy_ttl_seconds: parse_f64("PAIR_LIVE_BUY_UNFILLED_TTL_SECONDS", 2.0, 0.1)?,
            poll_seconds: parse_f64("PAIR_LIVE_RETRY_INTERVAL_SECONDS", 1.0, 0.1)?,
            resolution_grace_seconds: parse_f64("PAIR_RESOLUTION_GRACE_SECONDS", 900.0, 0.0)?,
            duration_seconds: std::env::var("PAIR_RUNTIME_DURATION_SECONDS")
                .ok()
                .and_then(|raw| raw.parse::<f64>().ok())
                .filter(|n| n.is_finite() && *n > 0.0),
            discord_webhook_url: std::env::var("PAIR_DISCORD_WEBHOOK_URL")
                .ok()
                .filter(|value| !value.trim().is_empty()),
            discord_mention_user_id: std::env::var("PAIR_DISCORD_MENTION_USER_ID")
                .unwrap_or_else(|_| "1560213041126187019".to_owned()),
            discord_interval_seconds: parse_f64("PAIR_DISCORD_PNL_INTERVAL_SECONDS", 1800.0, 30.0)?,
        };
        if result.min_history > result.history_window
            || result.min_ou_history > result.history_window
            || result.min_rv_history > result.rv_history_window
        {
            return Err(
                "minimum calibration history exceeds its configured rolling window".to_owned(),
            );
        }
        if result.exit_threshold >= result.entry_threshold {
            return Err("PAIR_OU_EXIT_THRESHOLD must be below PAIR_OU_ENTRY_THRESHOLD".to_owned());
        }
        if !result.discord_mention_user_id.is_empty()
            && !result
                .discord_mention_user_id
                .chars()
                .all(|c| c.is_ascii_digit())
        {
            return Err("PAIR_DISCORD_MENTION_USER_ID must contain only digits".to_owned());
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Position {
    trade_id: i64,
    run_id: String,
    market_key: String,
    condition_id: String,
    market_start: f64,
    market_end: f64,
    up_token: String,
    down_token: String,
    outcome: String,
    token_id: String,
    signal: String,
    features: Value,
    requested_shares: f64,
    #[serde(default)]
    trade_mode: TradeMode,
    entry_intent_id: Option<String>,
    entry_order_id: Option<String>,
    entry_order_state: String,
    entry_order_price: Option<String>,
    entry_order_created: Option<f64>,
    #[serde(default)]
    entry_order_ack_epoch: Option<f64>,
    entry_filled: f64,
    entry_cost: f64,
    entry_fee: f64,
    entry_fill_epoch: Option<f64>,
    exit_intent_id: Option<String>,
    exit_order_id: Option<String>,
    exit_order_state: String,
    exit_order_created: Option<f64>,
    exit_order_price: Option<String>,
    exit_requested_shares: f64,
    exit_filled: f64,
    exit_value: f64,
    exit_fee: f64,
    exit_current_order_filled: f64,
    exit_current_order_value: f64,
    #[serde(default)]
    last_exit_attempt_epoch: f64,
    exit_triggered: bool,
    exit_reason: Option<String>,
    max_hold_due_epoch: Option<f64>,
    last_cancel_epoch: f64,
    status: String,
    closed_at: Option<String>,
    settlement_winner: Option<String>,
    settlement_payout: f64,
    net_pnl: Option<f64>,
}

impl Position {
    fn remaining(&self) -> f64 {
        (self.entry_filled - self.exit_filled).max(0.0)
    }

    fn legacy_payload(&self) -> Value {
        let entry_order = json!({
            "requested": self.requested_shares, "live_order_type": "GTC",
            "live_gtc_order_id": self.entry_order_id, "live_order_id": self.entry_order_id,
            "live_order_intent_id": self.entry_intent_id,
            "live_gtc_pending": self.entry_order_id.is_some() && !is_entry_terminal(&self.entry_order_state),
            "live_order_unknown": matches!(self.entry_order_state.as_str(),"OUTCOME_UNKNOWN"|"RECONCILIATION_PENDING"|"POSTING"),
            "live_order_state": self.entry_order_state, "live_limit_price": self.entry_order_price,
            "created": self.entry_order_created, "live_order_ack_epoch": self.entry_order_ack_epoch,
            "live_fill_epoch": self.entry_fill_epoch,
        });
        let exit_order = json!({
            "requested": self.remaining(), "live_order_type": "FAK",
            "live_order_id": self.exit_order_id, "live_order_intent_id": self.exit_intent_id,
            "live_order_state": self.exit_order_state, "created": self.exit_order_created,
            "live_order_unknown": matches!(self.exit_order_state.as_str(),"OUTCOME_UNKNOWN"|"RECONCILIATION_PENDING"|"POSTING"),
        });
        json!({
            "run_id": self.run_id, "execution_mode": "polymarket_only", "trading_mode": "live",
            "exit_mode": if self.trade_mode.skips_exits() { "hold_to_settlement" } else { "directional_ou_threshold" },
            "market_key": self.market_key,
            "rust_trade_mode": self.trade_mode,
            "signal": self.signal, "outcome": self.outcome, "token_id": self.token_id,
            "trade_id": self.trade_id, "scenario_key": "rust_owned_live_runtime",
            "decision_epoch": self.features.get("captured_at").and_then(Value::as_f64).unwrap_or(0.0),
            "decision_at": iso_epoch(self.features.get("captured_at").and_then(Value::as_f64).unwrap_or(0.0)),
            "bucket": self.features.get("bucket"), "zscore": self.features.get("zscore"),
            "ou_score": self.features.get("ou_score"), "ou_mean": self.features.get("ou_mean"),
            "ou_stdev": self.features.get("ou_stdev"), "ou_phi": self.features.get("ou_phi"),
            "ou_model": self.features.get("ou_model"),
            "ou_history_markets": self.features.get("ou_history_count"),
            "rv10": self.features.get("rv10"), "rv_q90": self.features.get("rv_q90"),
            "rv_history_markets": self.features.get("rv_history_count"),
            "history_markets": self.features.get("ou_history_count"),
            "requested_shares": self.requested_shares, "paired_shares": self.entry_filled,
            "position_shares": self.remaining(), "entry_cost": self.entry_cost,
            "entry_fee": self.entry_fee, "exit_value": self.exit_value,
            "exit_fee": self.exit_fee, "status": self.status, "closed_at": self.closed_at,
            "market_end": self.market_end, "exit_triggered": self.exit_triggered,
            "exit_reason": self.exit_reason, "max_hold_due_epoch": self.max_hold_due_epoch,
            "entries_resolved": self.entry_order_state == "FILLED" || self.entry_order_state == "CANCELED_PARTIAL" || self.entry_order_state == "ZERO_FILL_CONFIRMED",
            "resolution_market": {"key": self.market_key, "condition_id": self.condition_id,
                "up_token": self.up_token, "down_token": self.down_token,
                "start_at": self.market_start, "end_at": self.market_end},
            "settlement_winning_asset_id": self.settlement_winner,
            "settlement_payout": self.settlement_payout, "net_pnl": self.net_pnl,
            "legs": [{"name": "position", "venue": "polymarket", "outcome": self.outcome,
                "token_id": self.token_id, "entry_filled": self.entry_filled,
                "entry_cost": self.entry_cost, "entry_fee": self.entry_fee,
                "entry_attempted": self.entry_order_state != "PREPARING",
                "entry_fill_epoch": self.entry_fill_epoch, "entry_order": entry_order,
                "exit_remaining": self.remaining(), "exit_filled": self.exit_filled,
                "exit_value": self.exit_value, "exit_fee": self.exit_fee, "exit_order": exit_order}],
        })
    }
}

#[derive(Clone)]
struct MarketMetadata {
    tick_size: String,
    minimum_order_size: f64,
}

#[derive(Clone)]
struct Fill {
    trade_id: String,
    order_id: String,
    asset_id: String,
    side: String,
    size: f64,
    price: f64,
    status: String,
    matched_at: f64,
    updated_at: f64,
}

struct ReconcileData {
    order: Option<Value>,
    order_not_found: bool,
    fills: Vec<Fill>,
    complete: bool,
}

fn is_order_not_found_error(error: &Value) -> bool {
    let status = error
        .get("error")
        .and_then(|e| e.get("status"))
        .and_then(Value::as_u64);
    if status == Some(404) {
        return true;
    }
    let msg = error_message(error).to_ascii_lowercase();
    msg.contains("unable to find")
        || msg.contains("not found")
        || msg.contains("doesn't exist")
        || msg.contains("does not exist")
        || msg.contains("can't be found")
}

async fn reconcile_order(
    engine: Arc<Engine>,
    condition_id: String,
    order_id: String,
) -> Result<ReconcileData, String> {
    let order_request = json!({"order_id":order_id});
    let trade_request = json!({"condition_id":condition_id});
    let (order, trades) = tokio::join!(
        timeout(Duration::from_secs(5), engine.get_order(&order_request)),
        timeout(
            Duration::from_secs(7),
            engine.list_account_trades(&trade_request)
        )
    );
    let complete = order.as_ref().is_ok_and(|r| r.as_ref().is_ok())
        && trades.as_ref().is_ok_and(|r| r.as_ref().is_ok());
    let mut order_not_found = false;
    let order = match order {
        Ok(Ok(value)) => Some(value),
        Ok(Err(error)) => {
            order_not_found = is_order_not_found_error(&error);
            eprintln!(
                "RUST_GET_ORDER_RECONCILE_ERROR order_id={order_id} not_found={order_not_found} error={}",
                error_message(&error)
            );
            None
        }
        Err(_) => {
            eprintln!("RUST_GET_ORDER_RECONCILE_TIMEOUT order_id={order_id}");
            None
        }
    };
    let trade_rows = match trades {
        Ok(Ok(value)) => value
            .get("trades")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        Ok(Err(error)) => {
            return Err(format!(
                "account trade query failed: {}",
                error_message(&error)
            ));
        }
        Err(_) => return Err("account trade query timed out".to_owned()),
    };
    let mut fills = Vec::new();
    for trade in trade_rows {
        let status = trade
            .get("status")
            .and_then(Value::as_str)
            .map(normalize_trade_status)
            .unwrap_or_else(|| "UNKNOWN".to_owned());
        if status == "FAILED" {
            continue;
        }
        let trade_id = trade
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let at = trade
            .get("match_time")
            .or_else(|| trade.get("matchtime"))
            .or_else(|| trade.get("matched_at"))
            .and_then(parse_epoch_seconds)
            .unwrap_or_else(epoch_seconds);
        let updated_at = trade
            .get("last_update")
            .or_else(|| trade.get("updated_at"))
            .or_else(|| trade.get("timestamp"))
            .and_then(parse_epoch_seconds)
            .unwrap_or(at);
        let asset = trade
            .get("asset_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let side = trade
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_uppercase();
        if trade.get("taker_order_id").and_then(Value::as_str) == Some(order_id.as_str()) {
            if let (Some(size), Some(price)) = (
                trade.get("size").and_then(parse_number),
                trade.get("price").and_then(parse_number),
            ) {
                fills.push(Fill {
                    trade_id: trade_id.clone(),
                    order_id: order_id.clone(),
                    asset_id: asset.clone(),
                    side: side.clone(),
                    size,
                    price,
                    status: status.clone(),
                    matched_at: at,
                    updated_at,
                });
            }
        }
        if let Some(makers) = trade.get("maker_orders").and_then(Value::as_array) {
            for maker in makers.iter().filter(|maker| {
                maker.get("order_id").and_then(Value::as_str) == Some(order_id.as_str())
            }) {
                let Some(size) = maker.get("matched_amount").and_then(parse_number) else {
                    continue;
                };
                let Some(price) = maker
                    .get("price")
                    .and_then(parse_number)
                    .or_else(|| trade.get("price").and_then(parse_number))
                else {
                    continue;
                };
                fills.push(Fill {
                    trade_id: trade_id.clone(),
                    order_id: order_id.clone(),
                    asset_id: maker
                        .get("asset_id")
                        .and_then(Value::as_str)
                        .unwrap_or(&asset)
                        .to_owned(),
                    side: maker
                        .get("side")
                        .and_then(Value::as_str)
                        .unwrap_or(&side)
                        .to_ascii_uppercase(),
                    size,
                    price,
                    status: status.clone(),
                    matched_at: at,
                    updated_at,
                });
            }
        }
    }
    Ok(ReconcileData {
        order,
        order_not_found,
        fills,
        complete,
    })
}

async fn discover_order_id(
    engine: Arc<Engine>,
    position: Position,
    phase: &str,
) -> Result<Option<String>, String> {
    if position.condition_id.is_empty() {
        return Err("cannot discover order without a condition ID".into());
    }
    let (asset, side, expected_size, expected_price, created) = if phase == "ENTRY" {
        (
            position.token_id.clone(),
            "BUY",
            position.requested_shares,
            position.entry_order_price.clone(),
            position.entry_order_created.unwrap_or_else(|| {
                position
                    .features
                    .get("captured_at")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0)
            }),
        )
    } else {
        (
            position.token_id.clone(),
            "SELL",
            position.exit_requested_shares.max(position.remaining()),
            position.exit_order_price.clone(),
            position.exit_order_created.unwrap_or_else(epoch_seconds),
        )
    };
    let Some(expected_price) = expected_price.and_then(|p| p.parse::<f64>().ok()) else {
        return Err("order discovery is missing the persisted limit price".into());
    };
    let open_request = json!({"condition_id":position.condition_id,"asset_id":asset});
    let trade_request = json!({"condition_id":position.condition_id});
    let (open, trades) = tokio::join!(
        timeout(
            Duration::from_secs(6),
            engine.list_open_orders(&open_request)
        ),
        timeout(
            Duration::from_secs(8),
            engine.list_account_trades(&trade_request)
        )
    );
    let open = match open {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return Err(format!("open order query: {}", error_message(&e))),
        Err(_) => return Err("open order query timeout".into()),
    };
    let trades = match trades {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return Err(format!("account trade query: {}", error_message(&e))),
        Err(_) => return Err("account trade query timeout".into()),
    };
    let mut candidates = HashSet::<String>::new();
    if let Some(rows) = open.get("orders").and_then(Value::as_array) {
        for order in rows {
            if order
                .get("market")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.eq_ignore_ascii_case(&position.condition_id))
                || order.get("asset_id").and_then(Value::as_str) != Some(asset.as_str())
                || order
                    .get("side")
                    .and_then(Value::as_str)
                    .is_none_or(|v| !v.eq_ignore_ascii_case(side))
            {
                continue;
            }
            let size = order
                .get("original_size")
                .and_then(parse_number)
                .unwrap_or(-1.0);
            let price = order.get("price").and_then(parse_number).unwrap_or(-1.0);
            let at = order
                .get("created_at")
                .and_then(parse_number)
                .unwrap_or(0.0);
            if (size - expected_size).abs() > 0.001
                || (price - expected_price).abs() > 0.011
                || at < created - 10.0
                || at > epoch_seconds() + 1.0
            {
                continue;
            }
            if let Some(id) = order.get("id").and_then(Value::as_str) {
                candidates.insert(id.to_owned());
            }
        }
    }
    if let Some(rows) = trades.get("trades").and_then(Value::as_array) {
        for trade in rows {
            if trade
                .get("market")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.eq_ignore_ascii_case(&position.condition_id))
                || trade.get("asset_id").and_then(Value::as_str) != Some(asset.as_str())
            {
                continue;
            }
            let at = trade
                .get("match_time")
                .or_else(|| trade.get("last_update"))
                .and_then(parse_number)
                .unwrap_or(0.0);
            if at < created - 10.0 || at > epoch_seconds() + 2.0 {
                continue;
            }
            let price = trade.get("price").and_then(parse_number).unwrap_or(-1.0);
            let price_in_bounds = if side == "BUY" {
                price > 0.0 && price <= expected_price + 0.011
            } else {
                price >= expected_price - 0.011 && price < 1.0
            };
            if !price_in_bounds {
                continue;
            }
            let status = trade.get("status").and_then(Value::as_str).unwrap_or("");
            if normalize_trade_status(status) == "FAILED" {
                continue;
            }
            if trade
                .get("side")
                .and_then(Value::as_str)
                .is_some_and(|v| v.eq_ignore_ascii_case(side))
            {
                if let Some(id) = trade.get("taker_order_id").and_then(Value::as_str) {
                    candidates.insert(id.to_owned());
                }
            }
            if let Some(makers) = trade.get("maker_orders").and_then(Value::as_array) {
                for maker in makers {
                    if maker
                        .get("asset_id")
                        .and_then(Value::as_str)
                        .is_some_and(|v| v != asset)
                        || maker
                            .get("side")
                            .and_then(Value::as_str)
                            .is_some_and(|v| !v.eq_ignore_ascii_case(side))
                    {
                        continue;
                    }
                    if let Some(id) = maker.get("order_id").and_then(Value::as_str) {
                        candidates.insert(id.to_owned());
                    }
                }
            }
        }
    }
    match candidates.len() {
        0 => Ok(None),
        1 => Ok(candidates.into_iter().next()),
        count => Err(format!(
            "order ownership discovery ambiguous: {count} candidate order IDs"
        )),
    }
}

async fn resolve_market(
    client: &reqwest::Client,
    market_key: &str,
    condition_id: &str,
    up_token: &str,
    down_token: &str,
) -> Result<Option<String>, String> {
    let response = client
        .get(format!("{GAMMA_API}/markets"))
        .query(&[("slug", market_key)])
        .send()
        .await
        .map_err(|e| format!("Gamma resolution request: {e}"))?;
    let status = response.status();
    let body: Value = response
        .error_for_status()
        .map_err(|e| format!("Gamma resolution HTTP {status}: {e}"))?
        .json()
        .await
        .map_err(|e| format!("Gamma resolution JSON: {e}"))?;
    let rows = body
        .as_array()
        .cloned()
        .unwrap_or_else(|| vec![body.clone()]);
    for row in rows {
        let condition = row
            .get("conditionId")
            .or_else(|| row.get("condition_id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if !condition_id.is_empty()
            && !condition.is_empty()
            && !condition.eq_ignore_ascii_case(condition_id)
        {
            continue;
        }
        let tokens = json_array(row.get("clobTokenIds").or_else(|| row.get("tokenIds")));
        let prices = json_array(row.get("outcomePrices"));
        if tokens.len() != prices.len() {
            continue;
        }
        for (token, price) in tokens.iter().zip(prices.iter()) {
            let token = token.as_str().unwrap_or("");
            let price = parse_number(price).unwrap_or(0.0);
            if price >= 0.999 && (token == up_token || token == down_token) {
                return Ok(Some(token.to_owned()));
            }
        }
    }
    Ok(None)
}

async fn record_resolution(
    path: PathBuf,
    market_key: String,
    condition_id: String,
    winner: String,
) -> Result<(), String> {
    with_db(path,move|db|{
        let now=iso_epoch(epoch_seconds());
        db.execute("INSERT INTO market_resolutions(market_key,condition_id,winning_asset_id,resolved_at)
            VALUES(?1,?2,?3,?4) ON CONFLICT(market_key) DO UPDATE SET condition_id=excluded.condition_id,
            winning_asset_id=excluded.winning_asset_id,resolved_at=excluded.resolved_at",
            params![market_key,condition_id,winner,now]).map_err(|e|format!("persist market resolution: {e}"))?;
        Ok(())
    }).await
}

fn normalize_trade_status(status: &str) -> String {
    let upper = status.trim().to_ascii_uppercase();
    upper
        .strip_prefix("TRADE_STATUS_")
        .unwrap_or(&upper)
        .to_owned()
}

fn parse_number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse::<f64>().ok())
        .filter(|n| n.is_finite())
}

fn parse_epoch_seconds(value: &Value) -> Option<f64> {
    let raw = value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.parse::<f64>().ok()));
    let epoch = if let Some(raw) = raw {
        if raw.abs() >= 100_000_000_000_000_000.0 {
            raw / 1_000_000_000.0
        } else if raw.abs() >= 100_000_000_000_000.0 {
            raw / 1_000_000.0
        } else if raw.abs() >= 100_000_000_000.0 {
            raw / 1_000.0
        } else {
            raw
        }
    } else {
        chrono::DateTime::parse_from_rfc3339(value.as_str()?)
            .ok()?
            .timestamp() as f64
            + chrono::DateTime::parse_from_rfc3339(value.as_str()?)
                .ok()?
                .timestamp_subsec_nanos() as f64
                / 1_000_000_000.0
    };
    (epoch.is_finite() && epoch > 0.0).then_some(epoch)
}
fn json_array(value: Option<&Value>) -> Vec<Value> {
    let Some(value) = value else {
        return Vec::new();
    };
    if let Some(array) = value.as_array() {
        return array.clone();
    }
    value
        .as_str()
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}
fn ask_plus_ticks(ask: f64, tick_text: &str, offset: u32) -> Option<String> {
    let tick = tick_text.parse::<f64>().ok()?;
    if !ask.is_finite()
        || !tick.is_finite()
        || ask <= 0.0
        || ask >= 1.0
        || tick <= 0.0
        || tick >= 1.0
    {
        return None;
    }
    let level = (ask / tick - 1e-9).ceil() as u32 + offset;
    let price = level as f64 * tick;
    if price >= 1.0 {
        return None;
    }
    let digits = tick_text
        .split('.')
        .nth(1)
        .map(str::len)
        .unwrap_or(0)
        .min(8);
    Some(format!("{price:.digits$}"))
}
fn sell_floor(tick_text: &str) -> Option<String> {
    let tick = tick_text.parse::<f64>().ok()?;
    if !tick.is_finite() || tick <= 0.0 || tick >= 1.0 {
        return None;
    }
    let floor = (0.01 / tick - 1e-9).ceil().max(1.0) as u32 as f64 * tick;
    let digits = tick_text
        .split('.')
        .nth(1)
        .map(str::len)
        .unwrap_or(0)
        .min(8);
    Some(format!("{floor:.digits$}"))
}
fn is_zero_fill_terminal(status: &str) -> bool {
    matches!(
        status,
        "canceled"
            | "cancelled"
            | "canceled_market_resolved"
            | "cancelled_market_resolved"
            | "expired"
            | "rejected"
            | "invalid"
    ) || status.starts_with("canceled")
        || status.starts_with("cancelled")
}
fn order_terminal(status: &str, reported: f64, filled: f64, requested: f64) -> bool {
    is_zero_fill_terminal(status)
        || (matches!(status, "matched" | "filled") && reported > 0.0 && filled + 1e-8 >= reported)
        || (requested > 0.0 && filled + 1e-8 >= requested)
}
fn is_entry_terminal(state: &str) -> bool {
    matches!(
        state,
        "FILLED" | "CANCELED_PARTIAL" | "ZERO_FILL_CONFIRMED" | "REJECTED" | "PREPARATION_FAILED"
    )
}
fn is_exit_terminal(state: &str) -> bool {
    matches!(
        state,
        "ZERO_FILL_CONFIRMED"
            | "PARTIALLY_FILLED_CANCELLED"
            | "DUST_RESIDUAL_CONFIRMED"
            | "FILLED"
            | "REJECTED"
            | "PREPARATION_FAILED"
    )
}

fn sellable_shares_lot2(remaining: f64) -> f64 {
    if !remaining.is_finite() || remaining <= 0.0 {
        return 0.0;
    }
    ((remaining + 1e-12) * 100.0).floor() / 100.0
}

enum RuntimeMessage {
    Metadata {
        market_key: String,
        result: Result<MarketMetadata, String>,
    },
    StrategyDecision {
        market_key: String,
        feature: Value,
        result: Result<Value, String>,
    },
    PoolReady {
        key: String,
        token_id: String,
        price: String,
        size: f64,
        side: String,
        result: Result<Value, String>,
    },
    Prepared {
        trade_id: i64,
        phase: String,
        intent_id: String,
        price: String,
        size: f64,
        result: Result<Value, String>,
        presign_hit: bool,
    },
    Posted {
        trade_id: i64,
        phase: String,
        intent_id: String,
        result: Result<Value, String>,
        timing: Value,
    },
    Canceled {
        trade_id: i64,
        phase: String,
        order_id: String,
        result: Result<Value, String>,
    },
    CancelDue {
        trade_id: i64,
        phase: String,
    },
    Discovered {
        trade_id: i64,
        phase: String,
        result: Result<Option<String>, String>,
    },
    Reconciled {
        trade_id: i64,
        phase: String,
        order_id: String,
        result: Result<ReconcileData, String>,
    },
    Resolved {
        trade_id: i64,
        result: Result<Option<String>, String>,
    },
}

async fn with_db<T, F>(path: PathBuf, operation: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(&mut Connection) -> Result<T, String> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create live DB directory: {e}"))?;
        }
        let mut db =
            Connection::open(&path).map_err(|e| format!("open live DB {}: {e}", path.display()))?;
        db.busy_timeout(Duration::from_secs(5))
            .map_err(|e| e.to_string())?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
            .map_err(|e| format!("set live DB pragmas: {e}"))?;
        operation(&mut db)
    })
    .await
    .map_err(|e| format!("live DB task failed: {e}"))?
}

async fn initialize_store(path: PathBuf) -> Result<(), String> {
    with_db(path, |db| {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS shadow_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, market_key TEXT NOT NULL,
                scenario_key TEXT NOT NULL, signal TEXT NOT NULL, decision_at TEXT NOT NULL,
                decision_epoch REAL NOT NULL, bucket INTEGER NOT NULL, zscore REAL NOT NULL,
                history_markets INTEGER NOT NULL, requested_shares REAL NOT NULL, status TEXT NOT NULL,
                paired_shares REAL NOT NULL DEFAULT 0, entry_cost REAL NOT NULL DEFAULT 0,
                entry_fee REAL NOT NULL DEFAULT 0, exit_value REAL NOT NULL DEFAULT 0,
                exit_fee REAL NOT NULL DEFAULT 0, entry_legs_json TEXT NOT NULL DEFAULT '[]',
                exit_legs_json TEXT NOT NULL DEFAULT '[]', net_pnl REAL, closed_at TEXT, payload_json TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS shadow_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id INTEGER NOT NULL, event_at TEXT NOT NULL,
                phase TEXT NOT NULL, venue TEXT, outcome TEXT, side TEXT, snapshot_id INTEGER,
                requested_shares REAL, filled_shares REAL, vwap REAL, notional REAL, fee REAL,
                request_started_at REAL, book_received_at REAL, book_source_at REAL, request_rtt_ms REAL,
                source_age_ms REAL, network_delay_ms REAL, api_delay_ms REAL, jitter_ms REAL,
                order_created_at REAL, order_arrive_at REAL, status TEXT NOT NULL,
                details_json TEXT NOT NULL DEFAULT '{}');
             CREATE INDEX IF NOT EXISTS shadow_events_trade_id ON shadow_events(trade_id, id);
             CREATE TABLE IF NOT EXISTS live_order_intents (
                intent_id TEXT PRIMARY KEY, trade_id INTEGER NOT NULL, market_key TEXT NOT NULL,
                condition_id TEXT, asset_id TEXT NOT NULL, side TEXT NOT NULL, order_type TEXT NOT NULL,
                requested_qty REAL NOT NULL, limit_price TEXT, state TEXT NOT NULL, order_id TEXT,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL, details_json TEXT NOT NULL DEFAULT '{}');
             CREATE INDEX IF NOT EXISTS live_order_intents_order_id ON live_order_intents(order_id);
             CREATE INDEX IF NOT EXISTS live_order_intents_trade ON live_order_intents(trade_id, created_at);
             CREATE TABLE IF NOT EXISTS live_order_intent_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, intent_id TEXT NOT NULL, event_at TEXT NOT NULL,
                state TEXT NOT NULL, event_type TEXT NOT NULL, order_id TEXT, details_json TEXT NOT NULL DEFAULT '{}');
             CREATE TABLE IF NOT EXISTS live_order_trade_fills (
                trade_id TEXT NOT NULL, order_id TEXT NOT NULL, condition_id TEXT, asset_id TEXT, side TEXT,
                size TEXT NOT NULL, price TEXT NOT NULL, status TEXT NOT NULL, source TEXT NOT NULL DEFAULT 'UNKNOWN',
                matched_at REAL, updated_at REAL NOT NULL, payload_json TEXT NOT NULL,
                PRIMARY KEY(trade_id,order_id));
             CREATE TABLE IF NOT EXISTS rust_live_positions (
                trade_id INTEGER PRIMARY KEY, market_key TEXT NOT NULL, condition_id TEXT NOT NULL,
                status TEXT NOT NULL, state_json TEXT NOT NULL, updated_at REAL NOT NULL);
             CREATE TABLE IF NOT EXISTS runtime_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, event_at TEXT NOT NULL,
                event_type TEXT NOT NULL, market_key TEXT, venue TEXT, details_json TEXT NOT NULL DEFAULT '{}');
             CREATE INDEX IF NOT EXISTS runtime_events_type_id ON runtime_events(event_type, id);
             CREATE TABLE IF NOT EXISTS market_resolutions (
                market_key TEXT PRIMARY KEY, condition_id TEXT, winning_asset_id TEXT NOT NULL, resolved_at TEXT NOT NULL);"
        ).map_err(|e| format!("initialize Rust live schema: {e}"))
    }).await
}

#[derive(Clone, Copy)]
struct PnlStats {
    pnl: f64,
    completed: i64,
    wins: i64,
    open: i64,
    unresolved: i64,
    settlement_pending: i64,
    no_position: i64,
}

async fn read_pnl_stats(path: PathBuf) -> Result<PnlStats, String> {
    with_db(path, |db| {
        db.query_row(
            "SELECT
                COALESCE(SUM(CASE WHEN status IN ('CLOSED','SETTLED','NO_PAIR','NO_POSITION') AND net_pnl IS NOT NULL THEN net_pnl ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN status IN ('CLOSED','SETTLED','NO_PAIR','NO_POSITION') AND net_pnl IS NOT NULL THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN status IN ('CLOSED','SETTLED','NO_PAIR','NO_POSITION') AND net_pnl > 0 THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN status='OPEN' THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN status LIKE 'UNRESOLVED%' THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN status='SETTLEMENT_PENDING' THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN status IN ('NO_PAIR','NO_POSITION') THEN 1 ELSE 0 END),0)
             FROM shadow_trades",
            [],
            |row| Ok(PnlStats {
                pnl:row.get(0)?,completed:row.get(1)?,wins:row.get(2)?,open:row.get(3)?,
                unresolved:row.get(4)?,settlement_pending:row.get(5)?,no_position:row.get(6)?,
            }),
        ).map_err(|error| format!("read Discord PnL summary: {error}"))
    }).await
}

async fn run_discord_pnl_notifier(
    db_path: PathBuf,
    engine: Arc<Engine>,
    webhook: String,
    interval_seconds: f64,
    run_id: String,
) {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(client) => client,
        Err(_) => {
            eprintln!("RUST_DISCORD_CLIENT_INIT_FAILED");
            return;
        }
    };
    let baseline = match read_pnl_stats(db_path.clone()).await {
        Ok(stats) => stats,
        Err(_) => {
            eprintln!("RUST_DISCORD_BASELINE_READ_FAILED");
            return;
        }
    };
    loop {
        let current = match read_pnl_stats(db_path.clone()).await {
            Ok(stats) => stats,
            Err(_) => {
                eprintln!("RUST_DISCORD_LEDGER_READ_FAILED");
                sleep(Duration::from_secs_f64(interval_seconds)).await;
                continue;
            }
        };
        let collateral = match timeout(Duration::from_secs(8), engine.get_balance_allowance()).await
        {
            Ok(Ok(value)) => value
                .get("balance")
                .and_then(parse_number)
                .map(|raw| format!("{:.2}", raw / 1_000_000.0)),
            _ => None,
        };
        let pnl = current.pnl - baseline.pnl;
        let completed = (current.completed - baseline.completed).max(0);
        let wins = (current.wins - baseline.wins).max(0);
        let session_rate = if completed == 0 {
            "n/a".to_owned()
        } else {
            format!("{:.1}%", wins as f64 / completed as f64 * 100.0)
        };
        let total_rate = if current.completed == 0 {
            "n/a".to_owned()
        } else {
            format!(
                "{:.1}%",
                current.wins as f64 / current.completed as f64 * 100.0
            )
        };
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let collateral_line = collateral
            .map(|value| format!("Collateral balance (pUSD): ${value}"))
            .unwrap_or_else(|| "Collateral balance (pUSD): unavailable".to_owned());
        let content = format!(
            "**BTC 5 分鐘 Polymarket 單腿 Live 損益**\n更新時間（UTC）：{now}\n本次啟動後：已實現 ${pnl:+.4}｜完成 {completed} 筆｜勝率 {session_rate}\n資料庫累計：已實現 ${:+.4}｜完成 {} 筆｜勝率 {}\n目前交易：未平倉 {}｜未解決 {}｜待結算 {}｜未建立持倉 {}\n{}\nLive mode；已啟用真實下單。",
            current.pnl,
            current.completed,
            total_rate,
            current.open,
            current.unresolved,
            current.settlement_pending,
            current.no_position,
            collateral_line,
        );
        let result = client
            .post(&webhook)
            .json(&json!({"content":content,"allowed_mentions":{"parse":[]}}))
            .send()
            .await;
        match result {
            Ok(response) if response.status().is_success() => {
                eprintln!("RUST_DISCORD_PNL_SENT run_id={run_id}")
            }
            Ok(response) => eprintln!(
                "RUST_DISCORD_PNL_HTTP_ERROR status={}",
                response.status().as_u16()
            ),
            Err(error) => eprintln!(
                "RUST_DISCORD_PNL_NETWORK_ERROR kind={}",
                error
                    .status()
                    .map(|s| s.as_u16().to_string())
                    .unwrap_or_else(|| "request".into())
            ),
        }
        sleep(Duration::from_secs_f64(interval_seconds)).await;
    }
}

type OrderWrite = Box<dyn FnOnce(&mut Connection) + Send>;

struct OrderJournal(mpsc::Sender<OrderWrite>);

impl OrderJournal {
    async fn open(path: PathBuf) -> Result<Self, String> {
        let (sender, mut receiver) = mpsc::channel::<OrderWrite>(512);
        let (ready, started) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("rust-order-journal".into())
            .spawn(move || {
                let db = Connection::open(path).and_then(|db| {
                    db.busy_timeout(Duration::from_secs(5))?;
                    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
                    Ok(db)
                });
                match db {
                    Ok(mut db) => {
                        let _ = ready.send(Ok(()));
                        while let Some(write) = receiver.blocking_recv() {
                            write(&mut db);
                        }
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error.to_string()));
                    }
                }
            })
            .map_err(|error| format!("start order journal: {error}"))?;
        started
            .await
            .map_err(|_| "order journal startup failed".to_owned())??;
        Ok(Self(sender))
    }

    fn enqueue(&self, write: impl FnOnce(&mut Connection) + Send + 'static) -> Result<(), String> {
        self.0
            .try_send(Box::new(write))
            .map_err(|error| format!("enqueue order journal write: {error}"))
    }

    async fn flush(&self) {
        let (done, wait) = tokio::sync::oneshot::channel();
        if self
            .0
            .send(Box::new(move |_| {
                let _ = done.send(());
            }))
            .await
            .is_ok()
        {
            let _ = wait.await;
        }
    }

    #[cfg(test)]
    async fn write<T: Send + 'static>(
        &self,
        write: impl FnOnce(&mut Connection) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.0
            .send(Box::new(move |db| {
                let _ = reply.send(write(db));
            }))
            .await
            .map_err(|_| "order journal is unavailable".to_owned())?;
        response
            .await
            .map_err(|_| "order journal lost write result".to_owned())?
    }
}

async fn load_next_trade_id(path: PathBuf) -> Result<i64, String> {
    with_db(path, |db| {
        let max_shadow: i64 = db
            .query_row("SELECT COALESCE(MAX(id), 0) FROM shadow_trades", [], |r| {
                r.get(0)
            })
            .map_err(|e| format!("read max shadow_trades id: {e}"))?;
        let max_pos: i64 = db
            .query_row(
                "SELECT COALESCE(MAX(trade_id), 0) FROM rust_live_positions",
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("read max rust_live_positions trade_id: {e}"))?;
        Ok(max_shadow.max(max_pos) + 1)
    })
    .await
}
async fn save_position(path: PathBuf, position: Position) -> Result<(), String> {
    with_db(path, move |db| {
        let tx = db
            .transaction()
            .map_err(|e| format!("begin position save: {e}"))?;
        write_position(&tx, &position)?;
        tx.commit()
            .map_err(|e| format!("commit position save: {e}"))
    })
    .await
}

fn write_position(tx: &rusqlite::Transaction<'_>, position: &Position) -> Result<(), String> {
    let payload = position.legacy_payload();
    let state = serde_json::to_string(&position).map_err(|e| e.to_string())?;
    let legacy = payload.to_string();
    let entry_legs = json!([{"venue":"polymarket","outcome":position.outcome,
            "requested_shares":position.requested_shares,"filled_shares":position.entry_filled,
            "vwap":if position.entry_filled>0.0 {Some(position.entry_cost/position.entry_filled)} else {None},
            "notional":position.entry_cost,"fee":position.entry_fee}]).to_string();
    let exit_legs = json!([{"venue":"polymarket","outcome":position.outcome,
            "requested_shares":position.entry_filled,"filled_shares":position.exit_filled,
            "vwap":if position.exit_filled>0.0 {Some(position.exit_value/position.exit_filled)} else {None},
            "notional":position.exit_value,"fee":position.exit_fee}]).to_string();
    tx.execute("INSERT INTO rust_live_positions(trade_id,market_key,condition_id,status,state_json,updated_at)
            VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(trade_id) DO UPDATE SET
            status=excluded.status,state_json=excluded.state_json,updated_at=excluded.updated_at",
            params![position.trade_id,position.market_key,position.condition_id,position.status,state,epoch_seconds()])
            .map_err(|e| format!("save Rust position: {e}"))?;
    tx.execute(
        "UPDATE shadow_trades SET status=?1,paired_shares=?2,entry_cost=?3,entry_fee=?4,
            exit_value=?5,exit_fee=?6,entry_legs_json=?7,exit_legs_json=?8,net_pnl=?9,closed_at=?10,
            payload_json=?11 WHERE id=?12",
        params![
            position.status,
            position.entry_filled,
            position.entry_cost,
            position.entry_fee,
            position.exit_value,
            position.exit_fee,
            entry_legs,
            exit_legs,
            position.net_pnl,
            position.closed_at,
            legacy,
            position.trade_id
        ],
    )
    .map_err(|e| format!("update report-compatible trade: {e}"))?;
    Ok(())
}

fn write_new_position(
    tx: &rusqlite::Transaction<'_>,
    mut position: Position,
) -> Result<Position, String> {
    let payload = position.legacy_payload().to_string();
    let decision_epoch = position
        .features
        .get("captured_at")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let bucket = position
        .features
        .get("bucket")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let zscore = position
        .features
        .get("zscore")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let history = position
        .features
        .get("ou_history_count")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let decision_at = iso_epoch(decision_epoch);
    if position.trade_id > 0 {
        tx.execute(
            "INSERT INTO shadow_trades(id,run_id,market_key,scenario_key,signal,decision_at,decision_epoch,
                bucket,zscore,history_markets,requested_shares,status,paired_shares,entry_legs_json,exit_legs_json,payload_json)
                VALUES(?1,?2,?3,'rust_owned_live_runtime',?4,?5,?6,?7,?8,?9,?10,?11,0,'[]','[]',?12)",
            params![
                position.trade_id,
                position.run_id,
                position.market_key,
                position.signal,
                decision_at,
                decision_epoch,
                bucket,
                zscore,
                history,
                position.requested_shares,
                position.status,
                payload
            ],
        )
        .map_err(|e| format!("insert live trade: {e}"))?;
    } else {
        tx.execute("INSERT INTO shadow_trades(run_id,market_key,scenario_key,signal,decision_at,decision_epoch,
                bucket,zscore,history_markets,requested_shares,status,paired_shares,entry_legs_json,exit_legs_json,payload_json)
                VALUES(?1,?2,'rust_owned_live_runtime',?3,?4,?5,?6,?7,?8,?9,?10,0,'[]','[]',?11)",
                params![position.run_id,position.market_key,position.signal,decision_at,decision_epoch,bucket,zscore,
                    history,position.requested_shares,position.status,payload]).map_err(|e| format!("insert live trade: {e}"))?;
        position.trade_id = tx.last_insert_rowid();
        let actual_payload = position.legacy_payload().to_string();
        tx.execute(
            "UPDATE shadow_trades SET payload_json=?1 WHERE id=?2",
            params![actual_payload, position.trade_id],
        )
        .map_err(|e| format!("update initial live trade payload: {e}"))?;
    }
    let state = serde_json::to_string(&position).map_err(|e| e.to_string())?;
    tx.execute("INSERT INTO rust_live_positions(trade_id,market_key,condition_id,status,state_json,updated_at)
            VALUES(?1,?2,?3,?4,?5,?6)", params![position.trade_id,position.market_key,
                position.condition_id,position.status,state,epoch_seconds()])
            .map_err(|e| format!("insert Rust position: {e}"))?;
    Ok(position)
}

#[cfg(test)]
async fn create_position(journal: &OrderJournal, position: Position) -> Result<Position, String> {
    journal
        .write(move |db| {
            let tx = db
                .transaction()
                .map_err(|e| format!("begin position creation: {e}"))?;
            let position = write_new_position(&tx, position)?;
            tx.commit()
                .map_err(|e| format!("commit position creation: {e}"))?;
            Ok(position)
        })
        .await
}

async fn record_event(
    path: PathBuf,
    run_id: String,
    market_key: String,
    trade_id: Option<i64>,
    phase: String,
    status: String,
    details: Value,
) -> Result<(), String> {
    with_db(path, move |db| {
        let event_at = iso_epoch(epoch_seconds());
        let tx = db
            .transaction()
            .map_err(|e| format!("begin event journal: {e}"))?;
        tx.execute(
            "INSERT INTO runtime_events(run_id,event_at,event_type,market_key,venue,details_json)
            VALUES(?1,?2,?3,?4,'polymarket',?5)",
            params![run_id, event_at, status, market_key, details.to_string()],
        )
        .map_err(|e| format!("write runtime event: {e}"))?;
        if let Some(trade_id) = trade_id {
            tx.execute(
                "INSERT INTO shadow_events(trade_id,event_at,phase,venue,status,details_json)
                VALUES(?1,?2,?3,'polymarket',?4,?5)",
                params![trade_id, event_at, phase, status, details.to_string()],
            )
            .map_err(|e| format!("write trade event: {e}"))?;
        }
        tx.commit()
            .map_err(|e| format!("commit event journal: {e}"))
    })
    .await
}

#[cfg(test)]
async fn record_intent(
    journal: &OrderJournal,
    position: &Position,
    intent_id: String,
    phase: &str,
    side: &str,
    order_type: &str,
    size: f64,
    price: &str,
) -> Result<(), String> {
    let pos = position.clone();
    let phase = phase.to_owned();
    let side = side.to_owned();
    let order_type = order_type.to_owned();
    let price = price.to_owned();
    journal
        .write(move |db| {
            let tx = db
                .transaction()
                .map_err(|e| format!("begin order intent: {e}"))?;
            write_order_intent(
                &tx,
                &pos,
                &intent_id,
                &phase,
                &side,
                &order_type,
                size,
                &price,
            )?;
            write_position(&tx, &pos)?;
            tx.commit().map_err(|e| format!("commit order intent: {e}"))
        })
        .await
}

fn write_order_intent(
    tx: &rusqlite::Transaction<'_>,
    pos: &Position,
    intent_id: &str,
    phase: &str,
    side: &str,
    order_type: &str,
    size: f64,
    price: &str,
) -> Result<(), String> {
    let now = iso_epoch(epoch_seconds());
    let details = json!({"runtime_owner":"rust","phase":phase,"pre_post_persisted":true,"network_call_started_next":true}).to_string();
    tx.execute(
        "INSERT INTO live_order_intents(intent_id,trade_id,market_key,condition_id,asset_id,side,
            order_type,requested_qty,limit_price,state,created_at,updated_at,details_json)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'POSTING',?10,?10,?11)",
        params![
            intent_id,
            pos.trade_id,
            pos.market_key,
            pos.condition_id,
            pos.token_id,
            side,
            order_type,
            size,
            price,
            now,
            details
        ],
    )
    .map_err(|e| format!("persist order intent before POST: {e}"))?;
    tx.execute(
        "INSERT INTO live_order_intent_events(intent_id,event_at,state,event_type,details_json)
            VALUES(?1,?2,'POSTING','LIVE_ORDER_INTENT',?3)",
        params![intent_id, now, details],
    )
    .map_err(|e| format!("journal initial order intent event: {e}"))?;
    Ok(())
}

async fn transition_intent(
    path: PathBuf,
    intent_id: String,
    state: String,
    event_type: String,
    order_id: Option<String>,
    details: Value,
) -> Result<(), String> {
    with_db(path, move |db| {
        let now = iso_epoch(epoch_seconds());
        let payload = details.to_string();
        let tx = db.transaction().map_err(|e| format!("begin order transition: {e}"))?;
        if let Some(ref id) = order_id {
            let owner: Option<String> = tx.query_row("SELECT intent_id FROM live_order_intents WHERE order_id=?1 AND intent_id<>?2 LIMIT 1",
                params![id,intent_id], |r| r.get(0)).optional().map_err(|e| format!("check order ownership: {e}"))?;
            if owner.is_some() { return Err(format!("CLOB order {id} already belongs to another intent")); }
        }
        tx.execute("UPDATE live_order_intents SET state=?1,order_id=COALESCE(?2,order_id),updated_at=?3,details_json=?4 WHERE intent_id=?5",
            params![state,order_id,now,payload,intent_id]).map_err(|e| format!("update live intent: {e}"))?;
        tx.execute("INSERT INTO live_order_intent_events(intent_id,event_at,state,event_type,order_id,details_json)
            VALUES(?1,?2,?3,?4,?5,?6)", params![intent_id,now,state,event_type,order_id,payload])
            .map_err(|e| format!("append live intent transition: {e}"))?;
        tx.commit().map_err(|e| format!("commit order transition: {e}"))
    }).await
}

async fn store_fills(
    path: PathBuf,
    condition_id: String,
    source: String,
    fills: Vec<Fill>,
) -> Result<(), String> {
    with_db(path, move |db| {
        let tx = db.transaction().map_err(|e| format!("begin fill projection: {e}"))?;
        for fill in fills {
            if fill.size <= 0.0 || fill.price <= 0.0 || !fill.size.is_finite() || !fill.price.is_finite() { continue; }
            let payload = json!({"trade_id":fill.trade_id,"order_id":fill.order_id,"asset_id":fill.asset_id,
                "side":fill.side,"size":fill.size,"price":fill.price,"status":fill.status}).to_string();
            tx.execute("INSERT INTO live_order_trade_fills(trade_id,order_id,condition_id,asset_id,side,size,price,
                status,source,matched_at,updated_at,payload_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
                ON CONFLICT(trade_id,order_id) DO UPDATE SET
                size=CASE WHEN UPPER(live_order_trade_fills.status) IN ('CONFIRMED','FAILED','TRADE_STATUS_CONFIRMED','TRADE_STATUS_FAILED') THEN live_order_trade_fills.size
                          WHEN excluded.updated_at >= live_order_trade_fills.updated_at THEN excluded.size ELSE live_order_trade_fills.size END,
                price=CASE WHEN UPPER(live_order_trade_fills.status) IN ('CONFIRMED','FAILED','TRADE_STATUS_CONFIRMED','TRADE_STATUS_FAILED') THEN live_order_trade_fills.price
                           WHEN excluded.updated_at >= live_order_trade_fills.updated_at THEN excluded.price ELSE live_order_trade_fills.price END,
                status=CASE WHEN UPPER(live_order_trade_fills.status) IN ('CONFIRMED','FAILED','TRADE_STATUS_CONFIRMED','TRADE_STATUS_FAILED') THEN live_order_trade_fills.status
                            WHEN UPPER(excluded.status) IN ('CONFIRMED','FAILED','TRADE_STATUS_CONFIRMED','TRADE_STATUS_FAILED') THEN excluded.status
                            WHEN excluded.updated_at >= live_order_trade_fills.updated_at THEN excluded.status ELSE live_order_trade_fills.status END,
                source=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at THEN excluded.source ELSE live_order_trade_fills.source END,
                matched_at=COALESCE(live_order_trade_fills.matched_at,excluded.matched_at),
                updated_at=MAX(live_order_trade_fills.updated_at,excluded.updated_at),
                payload_json=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at THEN excluded.payload_json ELSE live_order_trade_fills.payload_json END",
                params![fill.trade_id,fill.order_id,condition_id,fill.asset_id,fill.side,fill.size.to_string(),
                    fill.price.to_string(),fill.status,source,fill.matched_at,fill.updated_at,payload])
                .map_err(|e| format!("persist reconciled trade fill: {e}"))?;
        }
        tx.commit().map_err(|e| format!("commit fill projection: {e}"))
    }).await
}

async fn aggregate_fills(
    path: PathBuf,
    order_id: String,
) -> Result<(f64, f64, Option<f64>), String> {
    with_db(path, move |db| {
        let mut stmt = db.prepare("SELECT size,price,matched_at FROM live_order_trade_fills WHERE order_id=?1 AND UPPER(status) NOT IN ('FAILED','TRADE_STATUS_FAILED')")
            .map_err(|e| format!("prepare order fill aggregate: {e}"))?;
        let rows = stmt.query_map([order_id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,Option<f64>>(2)?)))
            .map_err(|e| format!("query order fill aggregate: {e}"))?;
        let mut qty=0.0; let mut notional=0.0; let mut first: Option<f64>=None;
        for row in rows {
            let (size,price,at)=row.map_err(|e| e.to_string())?;
            let size=size.parse::<f64>().map_err(|e| e.to_string())?;
            let price=price.parse::<f64>().map_err(|e| e.to_string())?;
            qty+=size; notional+=size*price;
            if let Some(at)=at { first=Some(first.map_or(at,|old|old.min(at))); }
        }
        Ok((qty,notional,first))
    }).await
}

async fn aggregate_position_fills(
    path: PathBuf,
    trade_id: i64,
    side: String,
) -> Result<(f64, f64, Option<f64>), String> {
    with_db(path, move |db| {
        let mut stmt = db
            .prepare(
                "SELECT f.size,f.price,f.matched_at FROM live_order_trade_fills f
             JOIN live_order_intents i ON i.order_id=f.order_id
             WHERE i.trade_id=?1 AND UPPER(i.side)=?2
               AND UPPER(f.status) NOT IN ('FAILED','TRADE_STATUS_FAILED')",
            )
            .map_err(|e| format!("prepare position fill aggregate: {e}"))?;
        let rows = stmt
            .query_map(params![trade_id, side.to_ascii_uppercase()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<f64>>(2)?,
                ))
            })
            .map_err(|e| format!("query position fill aggregate: {e}"))?;
        let mut qty = 0.0;
        let mut notional = 0.0;
        let mut first: Option<f64> = None;
        for row in rows {
            let (size, price, at) = row.map_err(|e| e.to_string())?;
            let size = size.parse::<f64>().map_err(|e| e.to_string())?;
            let price = price.parse::<f64>().map_err(|e| e.to_string())?;
            qty += size;
            notional += size * price;
            if let Some(at) = at {
                first = Some(first.map_or(at, |old| old.min(at)));
            }
        }
        Ok((qty, notional, first))
    })
    .await
}

async fn live_order_owner(
    path: PathBuf,
    order_id: String,
) -> Result<Option<(i64, String)>, String> {
    with_db(path, move |db| {
        let owner = db
            .query_row(
                "SELECT trade_id,side FROM live_order_intents WHERE order_id=?1 LIMIT 1",
                [order_id],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(|e| format!("lookup live order owner: {e}"))?;
        Ok(owner.map(|(trade_id, side)| {
            (
                trade_id,
                if side.eq_ignore_ascii_case("BUY") {
                    "ENTRY"
                } else {
                    "EXIT"
                }
                .to_owned(),
            )
        }))
    })
    .await
}

fn epoch_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
fn iso_epoch(epoch: f64) -> String {
    let whole = epoch.floor() as i64;
    let millis = ((epoch - whole as f64).max(0.0) * 1000.0).round() as u32;
    format!(
        "{}.{millis:03}Z",
        chrono::DateTime::from_timestamp(whole, 0)
            .unwrap_or(chrono::DateTime::UNIX_EPOCH)
            .format("%Y-%m-%dT%H:%M:%S")
    )
}
fn error_message(error: &Value) -> String {
    error
        .get("error")
        .and_then(|value| value.get("message"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| error.to_string())
}
fn is_definitive_pre_post_or_rejection(error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    if lower.contains("fak_not_filled") {
        return true;
    }
    serde_json::from_str::<Value>(error)
        .ok()
        .and_then(|value| value.get("error").cloned())
        .is_some_and(|details| {
            details.get("kind").and_then(Value::as_str) == Some("Validation")
                || details.get("definitive_rejection").and_then(Value::as_bool) == Some(true)
        })
        || lower.contains("definitive_rejection\":true")
}
fn risk_alert_title(code: &str) -> Option<&'static str> {
    match code {
        "LIVE_BLOCKED_NON_POLYMARKET" => Some("偵測到非 Polymarket 的實盤委託，已阻擋。"),
        "LIVE_ENTRY_SIZE_BLOCKED" => Some("進場數量低於市場最低要求，未送單。"),
        "LIVE_ENTRY_AMOUNT_INVALID" => Some("進場價格超出有效範圍，未送單。"),
        _ => None,
    }
}
fn fee_for(qty: f64, notional: f64, coefficient: f64) -> f64 {
    if qty <= 0.0 {
        return 0.0;
    }
    let price = (notional / qty).clamp(0.0, 1.0);
    qty * coefficient * price * (1.0 - price)
}

async fn load_positions(path: PathBuf) -> Result<Vec<Position>, String> {
    with_db(path, |db| {
        let mut loaded = Vec::new();
        let mut stmt = db.prepare(
            "SELECT state_json FROM rust_live_positions
                WHERE status NOT IN ('SETTLED','CLOSED','NO_POSITION')
             UNION ALL
             SELECT state_json FROM (
                SELECT state_json FROM rust_live_positions
                WHERE status IN ('SETTLED','CLOSED','NO_POSITION')
                ORDER BY updated_at DESC LIMIT 2000
             )"
        )
            .map_err(|e| format!("prepare Rust position recovery: {e}"))?;
        let rows = stmt.query_map([], |row| row.get::<_,String>(0)).map_err(|e| e.to_string())?;
        for row in rows {
            let raw = row.map_err(|e| e.to_string())?;
            if let Ok(position) = serde_json::from_str::<Position>(&raw) { loaded.push(position); }
        }
        let known = loaded.iter().map(|p| p.trade_id).collect::<HashSet<_>>();
        let mut legacy = db.prepare("SELECT id,status,payload_json FROM shadow_trades WHERE status IN
            ('OPEN','UNRESOLVED_LIVE_ORDER','UNRESOLVED_LIVE_POSITION','SETTLEMENT_PENDING','UNRESOLVED_AT_END')
            ORDER BY id DESC LIMIT 500")
            .map_err(|e| format!("prepare legacy live recovery: {e}"))?;
        let rows = legacy.query_map([], |row| Ok((row.get::<_,i64>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?)))
            .map_err(|e| e.to_string())?;
        for row in rows {
            let (id,status,raw)=row.map_err(|e|e.to_string())?;
            if known.contains(&id) { continue; }
            let Ok(value)=serde_json::from_str::<Value>(&raw) else { continue; };
            if let Some(position)=legacy_position(id,&status,&value) { loaded.push(position); }
        }
        Ok(loaded)
    }).await
}

fn legacy_position(trade_id: i64, status: &str, value: &Value) -> Option<Position> {
    if value.get("trading_mode").and_then(Value::as_str) != Some("live") {
        return None;
    }
    let market = value.get("resolution_market")?;
    let leg = value.get("legs")?.as_array()?.first()?;
    let entry = leg.get("entry_order").unwrap_or(&Value::Null);
    let exit = leg.get("exit_order").unwrap_or(&Value::Null);
    let outcome = leg.get("outcome")?.as_str()?.to_owned();
    let token_id = leg.get("token_id")?.as_str()?.to_owned();
    let entry_filled = leg
        .get("entry_filled")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let entry_state = if entry.get("live_gtc_pending").and_then(Value::as_bool) == Some(true) {
        "OPEN".to_owned()
    } else if entry.get("live_order_unknown").and_then(Value::as_bool) == Some(true) {
        "OUTCOME_UNKNOWN".to_owned()
    } else if entry_filled > 0.0 {
        "CANCELED_PARTIAL".to_owned()
    } else if leg.get("entry_attempted").and_then(Value::as_bool) == Some(true) {
        "ZERO_FILL_CONFIRMED".to_owned()
    } else {
        "OUTCOME_UNKNOWN".to_owned()
    };
    Some(Position {
        trade_id,
        run_id: value
            .get("run_id")
            .and_then(Value::as_str)
            .unwrap_or("legacy-recovery")
            .to_owned(),
        market_key: value.get("market_key")?.as_str()?.to_owned(),
        condition_id: market
            .get("condition_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        market_start: market
            .get("start_at")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        market_end: market
            .get("end_at")
            .and_then(Value::as_f64)
            .or_else(|| value.get("market_end").and_then(Value::as_f64))
            .unwrap_or(0.0),
        up_token: market.get("up_token")?.as_str()?.to_owned(),
        down_token: market.get("down_token")?.as_str()?.to_owned(),
        outcome,
        token_id,
        signal: value
            .get("signal")
            .and_then(Value::as_str)
            .unwrap_or("LEGACY")
            .to_owned(),
        features: json!({"captured_at":value.get("decision_epoch").and_then(Value::as_f64),
            "bucket":value.get("bucket"),"zscore":value.get("zscore"),"ou_score":value.get("ou_score"),
            "ou_mean":value.get("ou_mean"),"ou_stdev":value.get("ou_stdev"),"ou_phi":value.get("ou_phi"),
            "ou_model":value.get("ou_model"),"ou_history_count":value.get("ou_history_markets"),
            "rv10":value.get("rv10"),"rv_q90":value.get("rv_q90"),"rv_history_count":value.get("rv_history_markets")}),
        requested_shares: value
            .get("requested_shares")
            .and_then(Value::as_f64)
            .unwrap_or(5.0),
        trade_mode: TradeMode::Standard,
        entry_intent_id: entry
            .get("live_order_intent_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        entry_order_id: entry
            .get("live_gtc_order_id")
            .or_else(|| entry.get("live_order_id"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        entry_order_state: entry_state,
        entry_order_price: entry
            .get("live_limit_price")
            .or_else(|| entry.get("live_price"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        entry_order_created: entry.get("created").and_then(Value::as_f64),
        entry_order_ack_epoch: entry
            .get("live_order_ack_epoch")
            .and_then(Value::as_f64)
            .or_else(|| entry.get("created").and_then(Value::as_f64)),
        entry_filled,
        entry_cost: leg.get("entry_cost").and_then(Value::as_f64).unwrap_or(0.0),
        entry_fee: leg.get("entry_fee").and_then(Value::as_f64).unwrap_or(0.0),
        entry_fill_epoch: leg.get("entry_fill_epoch").and_then(Value::as_f64),
        exit_intent_id: exit
            .get("live_order_intent_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        exit_order_id: exit
            .get("live_order_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        exit_order_state: if exit.get("live_order_unknown").and_then(Value::as_bool) == Some(true)
            || exit
                .get("live_order_state")
                .and_then(Value::as_str)
                .is_some_and(|state| {
                    matches!(
                        state.to_ascii_uppercase().as_str(),
                        "OPEN"
                            | "POSTED"
                            | "POSTING"
                            | "OUTCOME_UNKNOWN"
                            | "RECONCILIATION_PENDING"
                    )
                }) {
            "OUTCOME_UNKNOWN".to_owned()
        } else if exit.get("live_order_id").and_then(Value::as_str).is_some() {
            "RECONCILIATION_PENDING".to_owned()
        } else {
            "NONE".to_owned()
        },
        exit_order_created: exit.get("created").and_then(Value::as_f64),
        exit_order_price: exit
            .get("live_limit_price")
            .and_then(Value::as_str)
            .map(str::to_owned),
        exit_requested_shares: exit.get("requested").and_then(Value::as_f64).unwrap_or(0.0),
        exit_filled: leg
            .get("exit_filled")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        exit_value: leg.get("exit_value").and_then(Value::as_f64).unwrap_or(0.0),
        exit_fee: leg.get("exit_fee").and_then(Value::as_f64).unwrap_or(0.0),
        exit_current_order_filled: 0.0,
        exit_current_order_value: 0.0,
        last_exit_attempt_epoch: 0.0,
        exit_triggered: value
            .get("exit_triggered")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        exit_reason: value
            .get("exit_reason")
            .and_then(Value::as_str)
            .map(str::to_owned),
        max_hold_due_epoch: value.get("max_hold_due_epoch").and_then(Value::as_f64),
        last_cancel_epoch: 0.0,
        status: status.to_owned(),
        closed_at: value
            .get("closed_at")
            .and_then(Value::as_str)
            .map(str::to_owned),
        settlement_winner: value
            .get("settlement_winning_asset_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        settlement_payout: value
            .get("settlement_payout")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        net_pnl: value.get("net_pnl").and_then(Value::as_f64),
    })
}

#[derive(Default)]
struct PostLatency {
    samples: std::collections::VecDeque<Value>,
    seen: usize,
}

impl PostLatency {
    fn record(&mut self, phase: &str, timing: Value) {
        self.seen += 1;
        if self.samples.len() == 512 {
            self.samples.pop_front();
        }
        self.samples.push_back(timing);
        if !self.seen.is_multiple_of(32) {
            return;
        }
        let summarize = |name: &str| {
            let mut values: Vec<_> = self
                .samples
                .iter()
                .filter_map(|timing| timing[name].as_f64())
                .filter(|value| value.is_finite() && *value >= 0.0)
                .collect();
            values.sort_unstable_by(f64::total_cmp);
            let percentile = |p: usize| -> Option<f64> {
                let rank = (values.len() * p).div_ceil(100).saturating_sub(1);
                values.get(rank).copied()
            };
            json!({"n":values.len(), "p50":percentile(50), "p95":percentile(95), "p99":percentile(99)})
        };
        let hits = self
            .samples
            .iter()
            .filter(|sample| sample["presign_hit"].as_bool() == Some(true))
            .count();
        eprintln!(
            "RUST_LIVE_POST_LATENCY_SUMMARY {}",
            json!({
                "phase":phase,"total_attempts":self.seen,"window_attempts":self.samples.len(),
                "presign_hits":hits,"presign_hit_rate":hits as f64 / self.samples.len() as f64,
                "ws_to_decision_ms":summarize("ws_to_decision_ms"),
                "ws_to_sdk_post_ms":summarize("ws_to_sdk_post_ms"),
                "ws_to_body_sent_ms":summarize("ws_to_body_sent_ms"),
                "decision_to_commit_ms":summarize("decision_to_commit_ms"),
                "commit_to_sdk_post_ms":summarize("commit_to_sdk_post_ms"),
                "intent_commit_ms":summarize("intent_commit_ms"),
            })
        );
    }
}

struct Runtime {
    post_latency: HashMap<String, PostLatency>,
    order_journal: OrderJournal,
    next_trade_id: i64,
    settings: RuntimeSettings,
    engine: Arc<Engine>,
    db_path: PathBuf,
    run_id: String,
    features: FeatureEngine,
    books: BookCache,
    pair: Option<MarketPair>,
    metadata: HashMap<String, MarketMetadata>,
    metadata_inflight: HashSet<String>,
    metadata_retry_after: HashMap<String, f64>,
    positions: HashMap<i64, Position>,
    reconciling: HashSet<(i64, String)>,
    canceling: HashSet<i64>,
    last_reconcile_poll: HashMap<(i64, String), f64>,
    discovering: HashSet<(i64, String)>,
    last_discovery_poll: HashMap<(i64, String), f64>,
    presigned: HashMap<String, std::collections::VecDeque<(Value, f64)>>,
    presign_inflight: HashMap<String, usize>,
    presign_last_refresh: HashMap<String, f64>,
    presign_semaphore: Arc<tokio::sync::Semaphore>,
    last_resolution_poll: HashMap<i64, f64>,
    strategy_inflight: bool,
    pending_strategy_feature: Option<(String, Value)>,
    latest_strategy_epoch: f64,
    sent_alert_keys: HashSet<String>,
    alert_key_order: std::collections::VecDeque<String>,
    http_client: reqwest::Client,
    tx: mpsc::Sender<RuntimeMessage>,
}

pub async fn run(engine: Arc<Engine>, mut user_rx: mpsc::Receiver<Value>) -> Result<(), String> {
    let settings = RuntimeSettings::from_env()?;
    if settings.binance_key.is_empty() || settings.binance_secret.is_empty() {
        return Err(
            "Rust live runtime requires BINANCE_API_KEY and BINANCE_API_SECRET for signal data"
                .to_owned(),
        );
    }
    if std::env::var("PAIR_TRADING_MODE")
        .unwrap_or_default()
        .to_ascii_lowercase()
        != "live"
    {
        return Err("Rust runtime entrypoint requires PAIR_TRADING_MODE=live".to_owned());
    }

    initialize_store(settings.live_db_path.clone()).await?;
    let feature_settings = FeatureSettings {
        bucket_seconds: settings.bucket_seconds,
        spread_window: settings.history_window,
        rv_window: settings.rv_history_window,
        min_history: settings.min_history,
        min_ou_history: settings.min_ou_history,
        min_rv_history: settings.min_rv_history,
        ou_entry_threshold: settings.entry_threshold,
        min_market_time_left_seconds: settings.min_market_left,
    };
    let features = FeatureEngine::open(
        &settings.live_db_path,
        Some(&settings.history_db_path),
        feature_settings,
    )?;
    let run_id = format!("rust-{}-{}", std::process::id(), epoch_seconds() as u64);
    let next_trade_id = load_next_trade_id(settings.live_db_path.clone()).await?;
    let (tx, mut rx) = mpsc::channel::<RuntimeMessage>(4096);
    let mut runtime = Runtime {
        order_journal: OrderJournal::open(settings.live_db_path.clone()).await?,
        next_trade_id,
        post_latency: HashMap::new(),
        db_path: settings.live_db_path.clone(),
        settings: settings.clone(),
        engine: Arc::clone(&engine),
        run_id: run_id.clone(),
        features,
        books: BookCache::default(),
        pair: None,
        metadata: HashMap::new(),
        metadata_inflight: HashSet::new(),
        metadata_retry_after: HashMap::new(),
        positions: HashMap::new(),
        reconciling: HashSet::new(),
        canceling: HashSet::new(),
        last_reconcile_poll: HashMap::new(),
        discovering: HashSet::new(),
        last_discovery_poll: HashMap::new(),
        presigned: HashMap::new(),
        presign_inflight: HashMap::new(),
        presign_last_refresh: HashMap::new(),
        presign_semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
        last_resolution_poll: HashMap::new(),
        strategy_inflight: false,
        pending_strategy_feature: None,
        latest_strategy_epoch: 0.0,
        sent_alert_keys: HashSet::new(),
        alert_key_order: std::collections::VecDeque::new(),
        http_client: reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| format!("init runtime HTTP client: {e}"))?,
        tx: tx.clone(),
    };
    for mut position in load_positions(settings.live_db_path.clone()).await? {
        eprintln!(
            "RUST_RUNTIME_RECOVERED trade_id={} market={} status={} entry_order={:?} exit_order={:?}",
            position.trade_id,
            position.market_key,
            position.status,
            position.entry_order_id,
            position.exit_order_id
        );
        if position.status == "OPEN" || position.status.starts_with("UNRESOLVED") {
            if position.entry_filled + 1e-8 >= position.requested_shares
                && position.requested_shares > 0.0
            {
                position.entry_order_state = "FILLED".to_owned();
            } else if position.entry_order_id.is_some()
                && !is_entry_terminal(&position.entry_order_state)
            {
                position.entry_order_state = "RECONCILIATION_PENDING".to_owned();
            }
            if position.exit_order_id.is_some() && !is_exit_terminal(&position.exit_order_state) {
                position.exit_order_state = "RECONCILIATION_PENDING".to_owned();
            }
        }
        // POSTING is durably written immediately before the network call. If
        // a restart finds it without an order ID, reconcile by the persisted
        // intent rather than treating it as a failed/no-fill order.
        if position.entry_order_id.is_none()
            && matches!(
                position.entry_order_state.as_str(),
                "OPEN" | "POSTING" | "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
            )
        {
            position.entry_order_state = "OUTCOME_UNKNOWN".into();
            position.status = "UNRESOLVED_LIVE_ORDER".into();
        }
        if position.exit_order_id.is_none()
            && matches!(
                position.exit_order_state.as_str(),
                "OPEN" | "POSTED" | "POSTING" | "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
            )
        {
            position.exit_order_state = "OUTCOME_UNKNOWN".into();
            position.status = "UNRESOLVED_LIVE_ORDER".into();
        }
        if position.entry_order_id.is_none()
            && position.entry_intent_id.is_none()
            && matches!(
                position.entry_order_state.as_str(),
                "PREPARING" | "PREPARATION_FAILED"
            )
        {
            position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
            position.status = "NO_POSITION".into();
        }
        if position.exit_order_id.is_none()
            && position.exit_intent_id.is_none()
            && position.exit_order_state == "PREPARING"
        {
            position.exit_order_state = "ZERO_FILL_CONFIRMED".into();
            if position.remaining() > 1e-9 {
                position.status = "OPEN".into();
            }
        }
        save_position(settings.live_db_path.clone(), position.clone()).await?;
        runtime.positions.insert(position.trade_id, position);
    }
    record_event(
        settings.live_db_path.clone(),
        run_id.clone(),
        "".into(),
        None,
        "RUNTIME".into(),
        "rust_live_runtime_started".into(),
        json!({
            "owner":"rust","strategy_execution":"in_process_rust",
            "feeds":["polymarket_market_ws","binance_predict_market_ws"],
            "entry_order":"pre-signed GTC limit ask plus configured ticks",
            "exit_order":"pre-signed FAK sell with $0.01 floor",
            "min_history":settings.min_history,"min_ou_history":settings.min_ou_history,
            "min_rv_history":settings.min_rv_history,"bucket_seconds":settings.bucket_seconds,
        }),
    )
    .await?;

    let discord_task = settings.discord_webhook_url.clone().map(|webhook| {
        tokio::spawn(run_discord_pnl_notifier(
            settings.live_db_path.clone(),
            Arc::clone(&engine),
            webhook,
            settings.discord_interval_seconds,
            run_id.clone(),
        ))
    });

    let (feed_tx, mut feed_rx) = mpsc::channel(8192);
    let feed_task = tokio::spawn(run_feed(
        FeedConfig {
            api_key: settings.binance_key.clone(),
            api_secret: settings.binance_secret.clone(),
            match_tolerance_seconds: settings.match_tolerance_seconds,
        },
        feed_tx,
    ));
    let recovery_orders = runtime
        .positions
        .values()
        .flat_map(|position| {
            let mut orders = Vec::new();
            if let Some(id) = position
                .entry_order_id
                .clone()
                .filter(|_| !is_entry_terminal(&position.entry_order_state))
            {
                orders.push((position.trade_id, "ENTRY".to_owned(), id));
            }
            if let Some(id) = position
                .exit_order_id
                .clone()
                .filter(|_| !is_exit_terminal(&position.exit_order_state))
            {
                orders.push((position.trade_id, "EXIT".to_owned(), id));
            }
            orders
        })
        .collect::<Vec<_>>();
    for (trade_id, phase, order_id) in recovery_orders {
        // Replay any durably stored WS trade projection before waiting on REST.
        runtime
            .apply_user_ws_fill(
                trade_id,
                &phase,
                &order_id,
                "STARTUP_PERSISTED_WS_TRADE",
                None,
            )
            .await;
        runtime.start_reconcile(trade_id, &phase, order_id);
    }
    let unknown_orders = runtime
        .positions
        .values()
        .filter_map(|position| {
            let entry = position.entry_order_id.is_none()
                && position.entry_order_state == "OUTCOME_UNKNOWN";
            let exit =
                position.exit_order_id.is_none() && position.exit_order_state == "OUTCOME_UNKNOWN";
            (entry || exit).then_some((
                position.trade_id,
                if entry { "ENTRY" } else { "EXIT" }.to_owned(),
            ))
        })
        .collect::<Vec<_>>();
    for (trade_id, phase) in unknown_orders {
        runtime.start_discovery(trade_id, &phase);
    }
    let mut heartbeat = interval(Duration::from_millis(200));
    let deadline = settings
        .duration_seconds
        .map(|duration| Instant::now() + Duration::from_secs_f64(duration));
    eprintln!(
        "RUST_LIVE_RUNTIME_STARTED run_id={} db={} mode={:?} live_orders_enabled=true; runtime is event-driven",
        run_id,
        settings.live_db_path.display(),
        settings.trade_mode
    );
    loop {
        tokio::select! {
            Some(event) = feed_rx.recv() => runtime.on_feed(event).await,
            Some(event) = user_rx.recv() => runtime.on_user(event).await,
            Some(message) = rx.recv() => runtime.on_message(message).await,
            _ = heartbeat.tick() => runtime.housekeeping().await,
            _ = async { if let Some(due)=deadline { tokio::time::sleep_until(due).await } else { std::future::pending::<()>().await } } => {
                eprintln!("RUST_LIVE_RUNTIME_DURATION_COMPLETE run_id={run_id}"); break;
            }
            else => break,
        }
    }
    feed_task.abort();
    let _ = feed_task.await;
    if let Some(task) = discord_task {
        task.abort();
        let _ = task.await;
    }

    record_event(
        settings.live_db_path,
        run_id,
        "".into(),
        None,
        "RUNTIME".into(),
        "rust_live_runtime_stopped".into(),
        json!({"reason":"duration_or_shutdown"}),
    )
    .await?;
    Ok(())
}

impl Runtime {
    async fn on_feed(&mut self, event: FeedEvent) {
        match event {
            FeedEvent::PairActivated(pair) => {
                let market_key = pair.polymarket.key.clone();
                self.pending_strategy_feature = None;
                self.latest_strategy_epoch = 0.0;
                eprintln!(
                    "RUST_FEED_PAIR_ACTIVE poly={} binance={} skew_ms={:.1}",
                    pair.polymarket.key,
                    pair.binance.key,
                    pair.start_skew_seconds * 1000.0
                );
                self.pair = Some(pair.clone());
                self.metadata.remove(&market_key);
                self.metadata_retry_after.remove(&market_key);
                self.start_market_metadata_query(pair);
            }
            FeedEvent::Book(update) => {
                let is_poly = update.venue == "polymarket";
                let market_key = update.market_key.clone();
                let outcome = update.outcome.to_owned();
                let received_epoch = update.received_epoch;
                if let Some(book) = self.books.apply(update) {
                    if is_poly {
                        self.queue_buy_presign(&market_key, &book);
                        self.evaluate_poly_update(&market_key, received_epoch).await;
                    }
                }
                if is_poly {
                    if let Some(position) = self
                        .positions
                        .values()
                        .find(|p| p.market_key == market_key && p.outcome == outcome)
                        .cloned()
                    {
                        self.maybe_start_exit(position.trade_id).await;
                    }
                }
            }
            FeedEvent::TickSizeChange {
                market_key,
                token_id,
                new_tick_size,
            } => {
                if let Some(meta) = self.metadata.get_mut(&market_key) {
                    if meta.tick_size != new_tick_size {
                        eprintln!(
                            "RUST_TICK_SIZE_CHANGED market={} token={} old={} new={}",
                            market_key, token_id, meta.tick_size, new_tick_size
                        );
                        meta.tick_size = new_tick_size.clone();
                    }
                }
                let mut tokens = vec![token_id.clone()];
                if let Some(pair) = self
                    .pair
                    .as_ref()
                    .filter(|p| p.polymarket.key == market_key)
                {
                    if !tokens.contains(&pair.polymarket.up_token) {
                        tokens.push(pair.polymarket.up_token.clone());
                    }
                    if !tokens.contains(&pair.polymarket.down_token) {
                        tokens.push(pair.polymarket.down_token.clone());
                    }
                }
                self.engine.update_tick_size(&tokens, &new_tick_size).await;
                self.presigned
                    .retain(|key, _| !tokens.iter().any(|tok| key.contains(tok)));
            }
            FeedEvent::StreamState {
                venue,
                connected,
                error,
            } => {
                eprintln!(
                    "RUST_FEED_STATE venue={venue} connected={connected} error={}",
                    error.unwrap_or_default()
                );
                if connected && venue == "polymarket" {
                    self.retry_triggered_exits().await;
                }
            }
        }
    }

    fn start_market_metadata_query(&mut self, pair: MarketPair) {
        let market_key = pair.polymarket.key.clone();
        if !self.metadata_inflight.insert(market_key.clone()) {
            return;
        }
        let Some(condition_id) = pair.polymarket.condition_id.clone() else {
            self.metadata_inflight.remove(&market_key);
            self.metadata_retry_after
                .insert(market_key.clone(), epoch_seconds() + 2.0);
            eprintln!(
                "RUST_MARKET_METADATA_UNAVAILABLE market={} reason=missing_condition_id",
                market_key
            );
            return;
        };
        let engine = Arc::clone(&self.engine);
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let result = async {
                let value = timeout(
                    Duration::from_secs(5),
                    engine.get_market(&json!({"condition_id":condition_id})),
                )
                .await
                .map_err(|_| "market metadata timeout".to_owned())?
                .map_err(|error| error_message(&error))?;
                let tick = value
                    .get("minimum_tick_size")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "market tick size missing".to_owned())?
                    .to_owned();
                let min = value
                    .get("minimum_order_size")
                    .and_then(parse_number)
                    .ok_or_else(|| "market minimum order size missing".to_owned())?;
                let accepts = value
                    .get("accepting_orders")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !accepts {
                    return Err("market is not accepting orders".to_owned());
                }
                let ids = value
                    .get("tokens")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let token_set = ids
                    .iter()
                    .filter_map(|v| v.get("token_id").and_then(Value::as_str))
                    .collect::<HashSet<_>>();
                if !token_set.contains(pair.polymarket.up_token.as_str())
                    || !token_set.contains(pair.polymarket.down_token.as_str())
                {
                    return Err("CLOB condition token IDs differ from discovered market".to_owned());
                }
                Ok(MarketMetadata {
                    tick_size: tick,
                    minimum_order_size: min,
                })
            }
            .await;
            let _ = tx
                .send(RuntimeMessage::Metadata { market_key, result })
                .await;
        });
    }

    async fn evaluate_poly_update(&mut self, market_key: &str, received_epoch: f64) {
        let Some(pair) = self
            .pair
            .clone()
            .filter(|pair| pair.polymarket.key == market_key)
        else {
            return;
        };
        let now = epoch_seconds();
        let Some(poly) = self.books.get("polymarket", "UP") else {
            return;
        };
        let Some(binance) = self.books.get("binance", "UP") else {
            return;
        };
        if poly.market_key != pair.polymarket.key
            || binance.market_key != pair.binance.key
            || poly.age_seconds(now) > self.settings.max_quote_age_seconds
            || binance.age_seconds(now) > self.settings.max_quote_age_seconds
        {
            return;
        }
        let (Some(poly_mid), Some(binance_mid)) = (poly.mid(), binance.mid()) else {
            return;
        };
        let spread = poly_mid - binance_mid;
        let start = pair.polymarket.start_epoch.max(pair.binance.start_epoch);
        let end = pair.polymarket.end_epoch.min(pair.binance.end_epoch);
        let mut feature = match self
            .features
            .observe(&pair.polymarket.key, start, end, now, spread)
        {
            Ok(features) => features,
            Err(error) => {
                eprintln!("RUST_FEATURE_ERROR market={market_key} error={error}");
                return;
            }
        };
        if let Some(fields) = feature.as_object_mut() {
            fields.insert(
                "polymarket_ws_received_epoch".to_owned(),
                json!(received_epoch),
            );
        }
        for position in self
            .positions
            .values()
            .filter(|p| p.market_key == market_key && p.status == "OPEN")
            .map(|p| p.trade_id)
            .collect::<Vec<_>>()
        {
            self.update_exit_signal(position, &feature).await;
            self.maybe_start_exit(position).await;
        }
        self.evaluate_strategy_inline(market_key, feature).await;
    }

    async fn evaluate_strategy_inline(&mut self, market_key: &str, mut feature: Value) {
        let captured = feature
            .get("captured_at")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        if captured < self.latest_strategy_epoch {
            return;
        }
        self.latest_strategy_epoch = captured;
        let decision = crate::strategy::decide(&feature);
        if decision.get("action").and_then(Value::as_str) == Some("BUY") {
            if let Some(fields) = feature.as_object_mut() {
                fields.insert("strategy_decision_epoch".to_owned(), json!(epoch_seconds()));
            }
            self.handle_strategy_decision(market_key, &feature, &decision)
                .await;
        }
    }

    fn queue_strategy_decision(&mut self, market_key: String, mut feature: Value) {
        // Keep this pure comparison inline on the WS event path. It performs no I/O;
        // BUY order preparation remains on the existing async runtime/message path.
        let decision = crate::strategy::decide(&feature);
        if decision.get("action").and_then(Value::as_str) == Some("BUY") {
            if let Some(fields) = feature.as_object_mut() {
                fields.insert("strategy_decision_epoch".to_owned(), json!(epoch_seconds()));
            }
        }
        self.strategy_inflight = true;
        match self.tx.try_send(RuntimeMessage::StrategyDecision {
            market_key: market_key.clone(),
            feature: feature.clone(),
            result: Ok(decision),
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.strategy_inflight = false;
                self.pending_strategy_feature = Some((market_key, feature));
                eprintln!("RUST_STRATEGY_QUEUE_FULL pending_latest_feature=true");
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.strategy_inflight = false;
                eprintln!("RUST_STRATEGY_QUEUE_CLOSED market={market_key}");
            }
        }
    }

    async fn apply_strategy_decision(
        &mut self,
        market_key: String,
        feature: Value,
        result: Result<Value, String>,
    ) {
        self.strategy_inflight = false;
        let superseded = self.pending_strategy_feature.is_some()
            || feature
                .get("captured_at")
                .and_then(Value::as_f64)
                .unwrap_or(0.0)
                + 1e-9
                < self.latest_strategy_epoch;
        if !superseded {
            match result {
                Ok(decision) => {
                    self.handle_strategy_decision(&market_key, &feature, &decision)
                        .await
                }
                Err(error) => eprintln!("RUST_STRATEGY_ERROR market={} error={error}", market_key),
            }
        }
        if let Some((next_market, next_feature)) = self.pending_strategy_feature.take() {
            self.queue_strategy_decision(next_market, next_feature);
        }
    }

    async fn handle_strategy_decision(
        &mut self,
        market_key: &str,
        feature: &Value,
        decision: &Value,
    ) {
        if decision.get("action").and_then(Value::as_str) != Some("BUY") {
            return;
        }
        let Some(direction) = decision.get("direction").and_then(Value::as_str) else {
            return;
        };
        let now = epoch_seconds();
        if feature
            .get("captured_at")
            .and_then(Value::as_f64)
            .is_none_or(|captured| now - captured > self.settings.max_quote_age_seconds)
        {
            return;
        }
        let Some(pair) = self
            .pair
            .clone()
            .filter(|pair| pair.polymarket.key == market_key)
        else {
            return;
        };
        let start = pair.polymarket.start_epoch.max(pair.binance.start_epoch);
        let end = pair.polymarket.end_epoch.min(pair.binance.end_epoch);
        if !self.entry_allowed(market_key) {
            return;
        }
        let Some(meta) = self.metadata.get(market_key).cloned() else {
            return;
        };
        let Some(book) = self.books.get("polymarket", direction).cloned() else {
            return;
        };
        if book.market_key != market_key
            || book.age_seconds(now) > self.settings.max_book_age_seconds
        {
            return;
        }
        let Some(ask) = book.best_ask().cloned() else {
            return;
        };
        if !entry_price_allowed(self.settings.trade_mode, ask.price) {
            eprintln!(
                "RUST_ENTRY_SKIPPED_LOW_PRICE market={market_key} outcome={direction} best_ask={} mode=hold_to_settlement floor=0.20",
                ask.price
            );
            return;
        }
        let Some(price) =
            ask_plus_ticks(ask.price, &meta.tick_size, self.settings.buy_offset_ticks)
        else {
            self.send_live_risk_alert(
                "LIVE_ENTRY_AMOUNT_INVALID",
                market_key,
                format!(
                    "best ask {} plus configured tick offset is outside the valid price range",
                    ask.price
                ),
            )
            .await;
            return;
        };
        let size = self
            .settings
            .shares
            .max(self.settings.min_order_size)
            .max(meta.minimum_order_size);
        if size + 1e-9 < 5.0 {
            self.send_live_risk_alert(
                "LIVE_ENTRY_SIZE_BLOCKED",
                market_key,
                format!("requested shares {size:.6} are below the 5-share market minimum"),
            )
            .await;
            return;
        }
        let Some(condition_id) = pair.polymarket.condition_id.clone() else {
            return;
        };
        let mut position = Position {
            trade_id: 0,
            run_id: self.run_id.clone(),
            market_key: market_key.to_owned(),
            condition_id,
            market_start: start,
            market_end: end,
            up_token: pair.polymarket.up_token.clone(),
            down_token: pair.polymarket.down_token.clone(),
            outcome: direction.to_owned(),
            token_id: if direction == "UP" {
                pair.polymarket.up_token.clone()
            } else {
                pair.polymarket.down_token.clone()
            },
            signal: decision
                .get("signal")
                .and_then(Value::as_str)
                .unwrap_or("OU_RV_ENTRY")
                .to_owned(),
            features: feature.clone(),
            requested_shares: size,
            trade_mode: self.settings.trade_mode,
            entry_intent_id: None,
            entry_order_id: None,
            entry_order_state: "PREPARING".into(),
            entry_order_price: Some(price.clone()),
            entry_order_created: Some(now),
            entry_order_ack_epoch: None,
            entry_filled: 0.0,
            entry_cost: 0.0,
            entry_fee: 0.0,
            entry_fill_epoch: None,
            exit_intent_id: None,
            exit_order_id: None,
            exit_order_state: "NONE".into(),
            exit_order_created: None,
            exit_order_price: None,
            exit_requested_shares: 0.0,
            exit_filled: 0.0,
            exit_value: 0.0,
            exit_fee: 0.0,
            exit_triggered: false,
            exit_reason: None,
            max_hold_due_epoch: None,
            exit_current_order_filled: 0.0,
            exit_current_order_value: 0.0,
            last_exit_attempt_epoch: 0.0,
            last_cancel_epoch: 0.0,
            status: "ENTRY_PREPARING".into(),
            closed_at: None,
            settlement_winner: None,
            settlement_payout: 0.0,
            net_pnl: None,
        };
        if !self.entry_price_floor_passes(&position) {
            eprintln!(
                "RUST_ENTRY_SKIPPED_STALE_OR_LOW_PRICE market={market_key} outcome={direction} mode={:?}",
                position.trade_mode
            );
            return;
        }
        let trade_id = self.next_trade_id;
        self.next_trade_id += 1;
        position.trade_id = trade_id;
        let cached = self.take_presigned("BUY", &position.token_id, &price, size);
        if cached.is_some() {
            // Immediately refill the consumed slot in the background so consecutive
            // signals at the same price still hit the dual-slot presign pool.
            self.queue_presign(
                "BUY",
                market_key,
                &position.token_id,
                price.clone(),
                size,
                meta.tick_size.clone(),
            );
        }
        if let Some(handle) = cached.and_then(|order| {
            order
                .get("handle")
                .and_then(Value::as_str)
                .map(str::to_owned)
        }) {
            let started = Instant::now();
            position.status = "ENTRY_POSTING".into();
            position.entry_order_state = "POSTING".into();
            let intent_id = format!("rust-{trade_id}-entry-prepared");
            position.entry_intent_id = Some(intent_id.clone());
            let persist_pos = position.clone();
            let persist_intent = intent_id.clone();
            let persist_price = price.clone();
            let persist_market = market_key.to_owned();
            if let Err(error) = self.order_journal.enqueue(move |db| {
                let result = db
                    .transaction()
                    .map_err(|e| format!("begin prepared entry: {e}"))
                    .and_then(|tx| {
                        let persisted = write_new_position(&tx, persist_pos)?;
                        write_order_intent(
                            &tx,
                            &persisted,
                            &persist_intent,
                            "ENTRY",
                            "BUY",
                            "GTC",
                            size,
                            &persist_price,
                        )?;
                        write_position(&tx, &persisted)?;
                        tx.commit()
                            .map_err(|e| format!("commit prepared entry: {e}"))
                    });
                if let Err(error) = result {
                    eprintln!(
                        "RUST_PREPARED_ENTRY_PERSIST_FAILED market={persist_market} trade_id={trade_id} error={error}"
                    );
                }
            }) {
                eprintln!(
                    "RUST_PREPARED_ENTRY_ENQUEUE_FAILED market={market_key} trade_id={trade_id} error={error}"
                );
                return;
            }
            self.dispatch_prepared_post(
                position,
                "ENTRY".into(),
                intent_id,
                handle,
                true,
                started.elapsed().as_secs_f64() * 1000.0,
            );
            return;
        }
        let persist_pos = position.clone();
        let persist_market = market_key.to_owned();
        if let Err(error) = self.order_journal.enqueue(move |db| {
            let result = db
                .transaction()
                .map_err(|e| format!("begin position creation: {e}"))
                .and_then(|tx| {
                    let _ = write_new_position(&tx, persist_pos)?;
                    tx.commit()
                        .map_err(|e| format!("commit position creation: {e}"))
                });
            if let Err(error) = result {
                eprintln!(
                    "RUST_POSITION_PERSIST_FAILED market={persist_market} trade_id={trade_id} error={error}"
                );
            }
        }) {
            eprintln!(
                "RUST_POSITION_ENQUEUE_FAILED market={market_key} trade_id={trade_id} error={error}"
            );
            return;
        }
        self.positions.insert(trade_id, position.clone());
        self.start_prepare(position, "ENTRY", price, size, None);
    }

    async fn send_live_risk_alert(&mut self, code: &str, market_key: &str, detail: String) {
        let dedupe_key = format!("{market_key}:{code}");
        if self.sent_alert_keys.contains(&dedupe_key) {
            return;
        }
        if self.alert_key_order.len() >= 512 {
            if let Some(old) = self.alert_key_order.pop_front() {
                self.sent_alert_keys.remove(&old);
            }
        }
        self.alert_key_order.push_back(dedupe_key.clone());
        self.sent_alert_keys.insert(dedupe_key);
        let _ = record_event(
            self.db_path.clone(),
            self.run_id.clone(),
            market_key.to_owned(),
            None,
            "LIVE_RISK_ALERT".into(),
            code.to_owned(),
            json!({"detail":detail}),
        )
        .await;
        let (Some(webhook), Some(title)) = (
            self.settings.discord_webhook_url.clone(),
            risk_alert_title(code),
        ) else {
            return;
        };
        let user_id = self.settings.discord_mention_user_id.clone();
        let alert_code = code.to_owned();
        let mention = if user_id.is_empty() {
            String::new()
        } else {
            format!("<@{user_id}> ")
        };
        let allowed = if user_id.is_empty() {
            json!({"parse":[]})
        } else {
            json!({"parse":[],"users":[user_id]})
        };
        let content = format!(
            "{mention}**Live 交易提醒**\n{title}\n市場：{market_key}\n處理：未送出買單。\n原因：{detail}"
        );
        tokio::spawn(async move {
            let Ok(client) = reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
            else {
                eprintln!("RUST_DISCORD_RISK_CLIENT_INIT_FAILED code={alert_code}");
                return;
            };
            for attempt in 1..=3 {
                match client
                    .post(&webhook)
                    .json(&json!({"content":content,"allowed_mentions":allowed}))
                    .send()
                    .await
                {
                    Ok(response) if response.status().is_success() => {
                        eprintln!("RUST_DISCORD_RISK_ALERT_SENT code={alert_code}");
                        return;
                    }
                    Ok(response) => eprintln!(
                        "RUST_DISCORD_RISK_ALERT_HTTP_ERROR code={alert_code} status={} attempt={attempt}/3",
                        response.status().as_u16()
                    ),
                    Err(_) => eprintln!(
                        "RUST_DISCORD_RISK_ALERT_NETWORK_ERROR code={alert_code} request_failed attempt={attempt}/3"
                    ),
                }
                if attempt < 3 {
                    sleep(Duration::from_secs(attempt * 2)).await;
                }
            }
        });
    }

    fn entry_allowed(&self, market_key: &str) -> bool {
        let Some(latest) = self
            .positions
            .values()
            .filter(|p| p.market_key == market_key)
            .max_by(|a, b| {
                a.features
                    .get("captured_at")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0)
                    .total_cmp(
                        &b.features
                            .get("captured_at")
                            .and_then(Value::as_f64)
                            .unwrap_or(0.0),
                    )
            })
        else {
            return true;
        };
        let no_other_exposure = self
            .positions
            .values()
            .filter(|p| p.market_key == market_key)
            .all(|p| {
                p.remaining() <= 1e-9
                    && is_entry_terminal(&p.entry_order_state)
                    && !matches!(
                        p.status.as_str(),
                        "UNRESOLVED_LIVE_ORDER" | "ENTRY_PENDING" | "ENTRY_RECONCILIATION_PENDING"
                    )
            });
        if latest.status == "NO_POSITION"
            && latest.entry_order_state == "ZERO_FILL_CONFIRMED"
            && latest.entry_filled <= 1e-9
            && no_other_exposure
        {
            return true;
        }
        false
    }

    async fn update_exit_signal(&mut self, trade_id: i64, features: &Value) {
        let Some(mut position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        if position.trade_mode.skips_exits()
            || position.status != "OPEN"
            || position.entry_filled <= 1e-9
            || position.exit_triggered
        {
            return;
        }
        let now = epoch_seconds();
        let score = features.get("ou_score").and_then(Value::as_f64);
        let min_history = features
            .get("history_bucket_counts")
            .and_then(Value::as_array)
            .and_then(|items| {
                items.get(features.get("bucket").and_then(Value::as_u64).unwrap_or(0) as usize)
            })
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize
            >= self.settings.min_history;
        let entry_score = position
            .features
            .get("ou_score")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let crossed = min_history
            && score.is_some_and(|value| {
                if entry_score < 0.0 {
                    value >= -self.settings.exit_threshold
                } else {
                    value <= self.settings.exit_threshold
                }
            });
        let maxhold = position.max_hold_due_epoch.is_some_and(|due| now >= due);
        if crossed || maxhold {
            position.exit_triggered = true;
            position.exit_reason = Some(if crossed { "ou_threshold" } else { "max_hold" }.into());
            position.features["exit_ou_score"] = score.map_or(Value::Null, |v| json!(v));
            position.features["exit_ws_received_epoch"] = features
                .get("polymarket_ws_received_epoch")
                .cloned()
                .unwrap_or_else(|| json!(now));
            position.features["exit_decision_epoch"] = json!(epoch_seconds());
            position.status = "OPEN".into();
            self.positions.insert(trade_id, position.clone());
            let persist_pos = position.clone();
            let _ = self.order_journal.enqueue(move |db| {
                let _ = db.transaction().and_then(|tx| {
                    let _ = write_position(&tx, &persist_pos);
                    tx.commit()
                });
            });
            let db_path = self.db_path.clone();
            let run_id = self.run_id.clone();
            let market_key = position.market_key.clone();
            let status = if crossed {
                "OU_EXIT_TRIGGERED"
            } else {
                "MAX_HOLD_EXIT_TRIGGERED"
            }
            .to_owned();
            let details = json!({
                "reason": position.exit_reason,
                "ou_score": score,
                "max_hold_due_epoch": position.max_hold_due_epoch,
                "trigger_source": if crossed { "polymarket_websocket_update" } else { "independent_clock" }
            });
            tokio::spawn(async move {
                let _ = record_event(
                    db_path,
                    run_id,
                    market_key,
                    Some(trade_id),
                    "EXIT_RULE".into(),
                    status,
                    details,
                )
                .await;
            });
        }
    }

    async fn maybe_start_exit(&mut self, trade_id: i64) {
        let Some(mut position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        let entry_fully_filled = position.requested_shares > 0.0
            && position.entry_filled + 1e-8 >= position.requested_shares;
        if position.trade_mode.skips_exits()
            || !position.exit_triggered
            || position.status != "OPEN"
            || position.remaining() <= 1e-9
            || (!is_entry_terminal(&position.entry_order_state) && !entry_fully_filled)
            || position.exit_order_id.is_some()
            || position.exit_order_state == "PREPARING"
            || position.exit_order_state == "POSTING"
        {
            return;
        }
        let now = epoch_seconds();
        if now - position.last_exit_attempt_epoch < self.settings.poll_seconds {
            return;
        }
        if now >= position.market_end {
            position.status = "SETTLEMENT_PENDING".into();
            let _ = save_position(self.db_path.clone(), position.clone()).await;
            self.positions.insert(trade_id, position);
            return;
        }
        if sellable_shares_lot2(position.remaining()) <= 0.0 {
            position.exit_triggered = false;
            position.exit_order_state = "DUST_RESIDUAL_CONFIRMED".into();
            eprintln!(
                "RUST_EXIT_DUST_RESIDUAL trade_id={trade_id} market={} remaining={:.6} exit_filled={:.6}; skipping further sells",
                position.market_key,
                position.remaining(),
                position.exit_filled
            );
            self.positions.insert(trade_id, position.clone());
            let persist_pos = position.clone();
            let _ = self.order_journal.enqueue(move |db| {
                let _ = db.transaction().and_then(|tx| {
                    let _ = write_position(&tx, &persist_pos);
                    tx.commit()
                });
            });
            self.spawn_record_event(
                position.market_key.clone(),
                Some(trade_id),
                "EXIT",
                "EXIT_DUST_RESIDUAL",
                json!({
                    "remaining_shares": position.remaining(),
                    "exit_filled": position.exit_filled,
                    "reason": "below_lot_size_scale_2_minimum_0.01"
                }),
            );
            return;
        }
        if exit_blocked_by_fresh_empty_book(
            self.books.get("polymarket", &position.outcome),
            &position.market_key,
            now,
            self.settings.max_book_age_seconds,
        ) {
            return;
        }
        let tick = self
            .metadata
            .get(&position.market_key)
            .map(|m| m.tick_size.as_str())
            .unwrap_or("0.01");
        let Some(floor) = sell_floor(tick) else {
            return;
        };
        let size = position.remaining();
        let cached = self.take_presigned("SELL", &position.token_id, &floor, size);
        position.exit_order_created = Some(now);
        position.last_exit_attempt_epoch = now;
        position.exit_order_price = Some(floor.clone());
        position.exit_requested_shares = size;
        position.exit_current_order_filled = 0.0;
        position.exit_current_order_value = 0.0;
        if let Some(handle) = cached
            .as_ref()
            .and_then(|order| order.get("handle").and_then(Value::as_str).map(str::to_owned))
        {
            let started = Instant::now();
            let intent_id = format!(
                "rust-{trade_id}-exit-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            );
            position.exit_intent_id = Some(intent_id.clone());
            position.exit_order_state = "POSTING".into();
            position.status = "EXIT_POSTING".into();
            let persist_pos = position.clone();
            let persist_intent = intent_id.clone();
            let persist_price = floor.clone();
            if let Err(error) = self.order_journal.enqueue(move |db| {
                let result = db
                    .transaction()
                    .map_err(|e| format!("begin prepared exit: {e}"))
                    .and_then(|tx| {
                        write_order_intent(
                            &tx,
                            &persist_pos,
                            &persist_intent,
                            "EXIT",
                            "SELL",
                            "FAK",
                            size,
                            &persist_price,
                        )?;
                        write_position(&tx, &persist_pos)?;
                        tx.commit()
                            .map_err(|e| format!("commit prepared exit: {e}"))
                    });
                if let Err(error) = result {
                    eprintln!(
                        "RUST_PREPARED_EXIT_PERSIST_FAILED trade_id={trade_id} error={error}"
                    );
                }
            }) {
                eprintln!(
                    "RUST_PREPARED_EXIT_ENQUEUE_FAILED trade_id={trade_id} error={error}"
                );
                return;
            }
            self.dispatch_prepared_post(
                position,
                "EXIT".into(),
                intent_id,
                handle,
                true,
                started.elapsed().as_secs_f64() * 1000.0,
            );
            return;
        }
        position.exit_order_state = "PREPARING".into();
        self.positions.insert(trade_id, position.clone());
        let persist_pos = position.clone();
        let _ = self.order_journal.enqueue(move |db| {
            let _ = db.transaction().and_then(|tx| {
                let _ = write_position(&tx, &persist_pos);
                tx.commit()
            });
        });
        self.start_prepare(position, "EXIT", floor, size, None);
    }

    fn dispatch_prepared_post(
        &mut self,
        position: Position,
        phase: String,
        intent_id: String,
        handle: String,
        presign_hit: bool,
        intent_commit_ms: f64,
    ) {
        let intent_committed_epoch = epoch_seconds();
        let ws_received_epoch = if phase == "ENTRY" {
            position.features["polymarket_ws_received_epoch"].as_f64()
        } else {
            position.features["exit_ws_received_epoch"].as_f64()
        };
        let decision_epoch = if phase == "ENTRY" {
            position.features["strategy_decision_epoch"].as_f64()
        } else {
            position.features["exit_decision_epoch"].as_f64()
        };
        let trade_id = position.trade_id;
        self.positions.insert(trade_id, position);
        let engine = Arc::clone(&self.engine);
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let post_invoked_epoch = epoch_seconds();
            let reply = match timeout(
                Duration::from_secs(35),
                engine.post_prepared(&json!({"handle":handle})),
            )
            .await
            {
                Ok(Ok(reply)) => Ok(reply),
                Ok(Err(error)) => Err(error),
                Err(_) => Err(json!({"message":"POST timeout; result remains unknown"})),
            };
            let timings = match &reply {
                Ok(value) => value,
                Err(value) => value.get("error").unwrap_or(value),
            };
            let sdk_started_epoch = timings
                .get("sdk_post_started_epoch_ns")
                .and_then(parse_number)
                .map(|value| value / 1_000_000_000.0);
            let body_sent_epoch = timings
                .get("http_body_sent_epoch_ns")
                .and_then(parse_number)
                .map(|value| value / 1_000_000_000.0);
            let elapsed_ms = |from: Option<f64>, to: Option<f64>| {
                from.zip(to).map(|(from, to)| (to - from) * 1000.0)
            };
            let timing = json!({
                "trade_id":trade_id, "phase":phase, "presign_hit":presign_hit,
                "ws_received_epoch":ws_received_epoch, "decision_epoch":decision_epoch,
                "intent_committed_epoch":intent_committed_epoch,
                "post_invoked_epoch":post_invoked_epoch, "sdk_post_started_epoch":sdk_started_epoch,
                "http_body_sent_epoch":body_sent_epoch,
                "ws_to_decision_ms":elapsed_ms(ws_received_epoch, decision_epoch),
                "ws_to_sdk_post_ms":elapsed_ms(ws_received_epoch, sdk_started_epoch),
                "ws_to_body_sent_ms":elapsed_ms(ws_received_epoch, body_sent_epoch),
                "decision_to_commit_ms":elapsed_ms(decision_epoch, Some(intent_committed_epoch)),
                "commit_to_sdk_post_ms":elapsed_ms(Some(intent_committed_epoch), sdk_started_epoch),
                "intent_commit_ms":intent_commit_ms,
            });
            eprintln!("RUST_LIVE_POST_TIMING {timing}");
            let _ = tx
                .send(RuntimeMessage::Posted {
                    trade_id,
                    phase,
                    intent_id,
                    result: reply.map_err(|error| error.to_string()),
                    timing,
                })
                .await;
        });
    }

    fn start_prepare(
        &self,
        position: Position,
        phase: &str,
        price: String,
        size: f64,
        handle: Option<Value>,
    ) {
        let phase = phase.to_owned();
        let intent_id = format!(
            "rust-{}-{}-{}",
            position.trade_id,
            phase.to_ascii_lowercase(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let engine = Arc::clone(&self.engine);
        let tx = self.tx.clone();
        let token_id = position.token_id.clone();
        let order_type = if phase == "ENTRY" { "GTC" } else { "FAK" }.to_owned();
        let request = json!({"token_id":token_id,"side":if phase=="ENTRY"{"BUY"}else{"SELL"},
            "price":price,"size":format!("{size:.6}"),"order_type":order_type,"post_only":false,
            "tick_size":self.metadata.get(&position.market_key).map(|m|m.tick_size.clone()),
            "handle_ttl_seconds":1.5});
        let trade_id = position.trade_id;
        let size_value = size;
        let price_value = price.clone();
        let presign_hit = handle.is_some();
        tokio::spawn(async move {
            let result = if let Some(prepared) = handle {
                Ok(prepared)
            } else {
                match timeout(Duration::from_secs(8), engine.prepare_limit(&request)).await {
                    Ok(Ok(prepared)) => Ok(prepared),
                    Ok(Err(error)) => Err(error.to_string()),
                    Err(_) => Err("order signing timed out".into()),
                }
            };
            let _ = tx
                .send(RuntimeMessage::Prepared {
                    trade_id,
                    phase,
                    intent_id,
                    price: price_value,
                    size: size_value,
                    result,
                    presign_hit,
                })
                .await;
        });
    }

    fn start_reconcile(&mut self, trade_id: i64, phase: &str, order_id: String) {
        let key = (trade_id, phase.to_owned());
        if epoch_seconds() - self.last_reconcile_poll.get(&key).copied().unwrap_or(0.0)
            < self.settings.poll_seconds
        {
            return;
        }
        if !self.reconciling.insert(key) {
            return;
        }
        self.last_reconcile_poll
            .insert((trade_id, phase.to_owned()), epoch_seconds());
        let Some(position) = self.positions.get(&trade_id).cloned() else {
            self.reconciling.remove(&(trade_id, phase.to_owned()));
            return;
        };
        let engine = Arc::clone(&self.engine);
        let tx = self.tx.clone();
        let condition = position.condition_id.clone();
        let phase = phase.to_owned();
        tokio::spawn(async move {
            let result = reconcile_order(engine, condition, order_id.clone()).await;
            let _ = tx
                .send(RuntimeMessage::Reconciled {
                    trade_id,
                    phase,
                    order_id,
                    result,
                })
                .await;
        });
    }

    fn start_discovery(&mut self, trade_id: i64, phase: &str) {
        let key = (trade_id, phase.to_owned());
        if epoch_seconds() - self.last_discovery_poll.get(&key).copied().unwrap_or(0.0)
            < self.settings.poll_seconds
            || !self.discovering.insert(key.clone())
        {
            return;
        }
        self.last_discovery_poll.insert(key, epoch_seconds());
        let Some(position) = self.positions.get(&trade_id).cloned() else {
            self.discovering.remove(&(trade_id, phase.to_owned()));
            return;
        };
        let engine = Arc::clone(&self.engine);
        let tx = self.tx.clone();
        let phase = phase.to_owned();
        tokio::spawn(async move {
            let result = discover_order_id(engine, position, &phase).await;
            let _ = tx
                .send(RuntimeMessage::Discovered {
                    trade_id,
                    phase,
                    result,
                })
                .await;
        });
    }

    async fn on_user(&mut self, event: Value) {
        if event.get("type").and_then(Value::as_str) == Some("stream_status") {
            let state = event.get("state").and_then(Value::as_str).unwrap_or("");
            eprintln!("RUST_USER_WS_STATE {state}");
            if state == "connected" || state == "subscribed" {
                self.reconcile_all();
            }
            return;
        }
        let kind = event
            .get("event_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        let payload = event.get("payload").unwrap_or(&Value::Null);
        let ws_received_at = event.get("ws_received_at_epoch").and_then(Value::as_f64);
        let ws_status = payload
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN")
            .to_owned();
        if kind == "order" {
            self.attach_pending_order_from_ws(payload, ws_received_at)
                .await;
        }
        let mut ids = Vec::<String>::new();
        if kind == "order" {
            if let Some(id) = payload.get("id").and_then(Value::as_str) {
                ids.push(id.to_owned());
            }
        } else if kind == "trade" {
            if let Some(id) = payload.get("taker_order_id").and_then(Value::as_str) {
                ids.push(id.to_owned());
            }
            if let Some(makers) = payload.get("maker_orders").and_then(Value::as_array) {
                ids.extend(makers.iter().filter_map(|row| {
                    row.get("order_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                }));
            }
        }
        ids.sort();
        ids.dedup();
        let mut has_user_ws_fills = false;
        if kind == "trade" {
            let trade_id = payload
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let condition = payload
                .get("market")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let status = payload
                .get("status")
                .and_then(Value::as_str)
                .map(normalize_trade_status)
                .unwrap_or_else(|| "UNKNOWN".to_owned());
            let matched_at = payload
                .get("matchtime")
                .or_else(|| payload.get("matched_at"))
                .and_then(parse_epoch_seconds)
                .unwrap_or_else(epoch_seconds);
            let updated_at = payload
                .get("last_update")
                .or_else(|| payload.get("updated_at"))
                .or_else(|| payload.get("timestamp"))
                .and_then(parse_epoch_seconds)
                .unwrap_or(matched_at);
            let mut fills = Vec::new();
            if let (Some(order_id), Some(size), Some(price)) = (
                payload.get("taker_order_id").and_then(Value::as_str),
                payload.get("size").and_then(parse_number),
                payload.get("price").and_then(parse_number),
            ) {
                fills.push(Fill {
                    trade_id: trade_id.clone(),
                    order_id: order_id.to_owned(),
                    asset_id: payload
                        .get("asset_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    side: payload
                        .get("side")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_ascii_uppercase(),
                    size,
                    price,
                    status: status.clone(),
                    matched_at,
                    updated_at,
                });
            }
            if let Some(makers) = payload.get("maker_orders").and_then(Value::as_array) {
                for maker in makers {
                    let (Some(order_id), Some(size), Some(price)) = (
                        maker.get("order_id").and_then(Value::as_str),
                        maker.get("matched_amount").and_then(parse_number),
                        maker.get("price").and_then(parse_number),
                    ) else {
                        continue;
                    };
                    let taker_side = payload.get("side").and_then(Value::as_str).unwrap_or("");
                    let maker_side = match taker_side.to_ascii_uppercase().as_str() {
                        "BUY" => "SELL",
                        "SELL" => "BUY",
                        _ => "",
                    };
                    fills.push(Fill {
                        trade_id: trade_id.clone(),
                        order_id: order_id.to_owned(),
                        asset_id: maker
                            .get("asset_id")
                            .or_else(|| payload.get("asset_id"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        side: maker
                            .get("side")
                            .and_then(Value::as_str)
                            .map(str::to_ascii_uppercase)
                            .unwrap_or_else(|| maker_side.to_owned()),
                        size,
                        price,
                        status: status.clone(),
                        matched_at,
                        updated_at,
                    });
                }
            }
            if !fills.is_empty() {
                has_user_ws_fills = true;
                if let Err(error) =
                    store_fills(self.db_path.clone(), condition, "USER_WS".into(), fills).await
                {
                    eprintln!("RUST_USER_WS_FILL_PERSIST_FAILED trade_id={trade_id} error={error}");
                }
            }
        }
        let matching = self
            .positions
            .values()
            .flat_map(|position| {
                let mut rows = Vec::new();
                for (phase, id) in [
                    ("ENTRY", position.entry_order_id.as_ref()),
                    ("EXIT", position.exit_order_id.as_ref()),
                ] {
                    if id.is_some_and(|id| ids.contains(id)) {
                        rows.push((position.trade_id, phase.to_owned(), id.unwrap().clone()));
                    }
                }
                rows
            })
            .collect::<Vec<_>>();
        let mut ws_owners = matching.clone();
        if kind == "trade" && has_user_ws_fills {
            for id in &ids {
                if matching.iter().any(|(_, _, active_id)| active_id == id) {
                    continue;
                }
                match live_order_owner(self.db_path.clone(), id.clone()).await {
                    Ok(Some((trade_id, phase))) => {
                        ws_owners.push((trade_id, phase, id.clone()));
                    }
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!("RUST_USER_WS_OWNER_LOOKUP_FAILED order_id={id} error={error}")
                    }
                }
            }
        }
        let mut projected_positions = HashSet::new();
        let mut reconciled_orders = HashSet::new();
        for (trade_id, phase, id) in ws_owners {
            if kind == "trade" && has_user_ws_fills {
                if projected_positions.insert((trade_id, phase.clone())) {
                    self.apply_user_ws_fill(trade_id, &phase, &id, &ws_status, ws_received_at)
                        .await;
                }
                if reconciled_orders.insert((trade_id, phase.clone(), id.clone())) {
                    self.start_reconcile(trade_id, &phase, id);
                }
            }
        }
        for (trade_id, phase, id) in matching {
            if !reconciled_orders.contains(&(trade_id, phase.clone(), id.clone())) {
                self.start_reconcile(trade_id, &phase, id);
            }
        }
        let unknown = self
            .positions
            .values()
            .filter_map(|position| {
                let entry = position.entry_order_id.is_none()
                    && matches!(
                        position.entry_order_state.as_str(),
                        "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
                    );
                let exit = position.exit_order_id.is_none()
                    && matches!(
                        position.exit_order_state.as_str(),
                        "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
                    );
                (entry || exit).then_some((
                    position.trade_id,
                    if entry { "ENTRY" } else { "EXIT" }.to_owned(),
                ))
            })
            .collect::<Vec<_>>();
        for (trade_id, phase) in unknown {
            self.start_discovery(trade_id, &phase);
        }
    }

    async fn attach_pending_order_from_ws(&mut self, payload: &Value, ws_received_at: Option<f64>) {
        let message_type = payload
            .get("message_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        let status = payload
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        if !matches!(message_type, "placement" | "update")
            || !matches!(
                status.as_str(),
                "" | "open" | "placement" | "live" | "matched"
            )
        {
            return;
        }
        let Some(order_id) = payload.get("id").and_then(Value::as_str) else {
            return;
        };
        match live_order_owner(self.db_path.clone(), order_id.to_owned()).await {
            Ok(Some(_)) => return,
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "RUST_USER_WS_ORDER_OWNER_CHECK_FAILED order_id={order_id} error={error}"
                );
                return;
            }
        }
        let market = payload.get("market").and_then(Value::as_str).unwrap_or("");
        let asset_id = payload
            .get("asset_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let side = payload
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_uppercase();
        let (Some(price), Some(size)) = (
            payload.get("price").and_then(parse_number),
            payload.get("original_size").and_then(parse_number),
        ) else {
            return;
        };
        let received = ws_received_at.unwrap_or_else(epoch_seconds);
        let exchange_at = payload
            .get("timestamp")
            .and_then(parse_epoch_seconds)
            .unwrap_or(received);
        let mut candidates = Vec::new();
        for position in self.positions.values() {
            for phase in ["ENTRY", "EXIT"] {
                let (
                    intent,
                    current_order_id,
                    order_state,
                    expected_side,
                    expected_price,
                    expected_size,
                    created,
                ) = if phase == "ENTRY" {
                    (
                        position.entry_intent_id.as_ref(),
                        position.entry_order_id.as_ref(),
                        position.entry_order_state.as_str(),
                        "BUY",
                        position.entry_order_price.as_deref(),
                        position.requested_shares,
                        position.entry_order_created,
                    )
                } else {
                    (
                        position.exit_intent_id.as_ref(),
                        position.exit_order_id.as_ref(),
                        position.exit_order_state.as_str(),
                        "SELL",
                        position.exit_order_price.as_deref(),
                        position.exit_requested_shares,
                        position.exit_order_created,
                    )
                };
                let pending = matches!(
                    order_state,
                    "POSTING" | "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
                );
                let Some(created) = created else { continue };
                let Some(expected_price) =
                    expected_price.and_then(|value| value.parse::<f64>().ok())
                else {
                    continue;
                };
                if intent.is_none()
                    || current_order_id.is_some()
                    || !pending
                    || !position.condition_id.eq_ignore_ascii_case(market)
                    || position.token_id != asset_id
                    || side != expected_side
                    || (price - expected_price).abs() > 1e-8
                    || (size - expected_size).abs() > 1e-6
                    || received < created
                    || received - created > 20.0
                    || exchange_at + 2.0 < created
                    || exchange_at > received + 2.0
                {
                    continue;
                }
                candidates.push((position.trade_id, phase.to_owned()));
            }
        }
        if candidates.len() != 1 {
            if candidates.len() > 1 {
                eprintln!(
                    "RUST_USER_WS_ORDER_AMBIGUOUS order_id={} candidates={}",
                    order_id,
                    candidates.len()
                );
            }
            return;
        }
        let (trade_id, phase) = candidates.remove(0);
        let Some(mut position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        let intent_id = if phase == "ENTRY" {
            position.entry_intent_id.clone()
        } else {
            position.exit_intent_id.clone()
        };
        let Some(intent_id) = intent_id else { return };
        self.order_journal.flush().await;
        if let Err(error) = transition_intent(
            self.db_path.clone(),
            intent_id,
            "ACKNOWLEDGED".into(),
            "LIVE_ORDER_WS_ACCEPTED".into(),
            Some(order_id.to_owned()),
            json!({
                "order_id":order_id,"message_type":message_type,"status":status,
                "exchange_timestamp":exchange_at,"ws_received_at_epoch":received,
                "ownership_match":"unique_market_asset_side_size_price_time"
            }),
        )
        .await
        {
            eprintln!(
                "RUST_USER_WS_ORDER_ATTACH_FAILED trade_id={trade_id} order_id={order_id} error={error}"
            );
            return;
        }
        if phase == "ENTRY" {
            position.entry_order_id = Some(order_id.to_owned());
            position.entry_order_ack_epoch = Some(exchange_at);
            position.entry_order_state = "OPEN".into();
            position.status = "ENTRY_PENDING".into();
        } else {
            position.exit_order_id = Some(order_id.to_owned());
            position.exit_order_state = "POSTED".into();
            position.status = "EXIT_PENDING".into();
        }
        self.positions.insert(trade_id, position.clone());
        if let Err(error) = save_position(self.db_path.clone(), position.clone()).await {
            eprintln!(
                "RUST_USER_WS_ORDER_POSITION_SAVE_FAILED trade_id={trade_id} order_id={order_id} error={error}"
            );
        }
        self.spawn_record_event(
            position.market_key.clone(),
            Some(trade_id),
            &phase,
            "LIVE_ORDER_WS_ACCEPTED",
            json!({
                "order_id":order_id,"message_type":message_type,"status":status,
                "exchange_timestamp":exchange_at,"ws_received_at_epoch":received
            }),
        );
        eprintln!(
            "RUST_USER_WS_ORDER_ATTACHED trade_id={trade_id} phase={phase} order_id={order_id} status={status} ws_to_attach_ms={:.3}",
            ((epoch_seconds() - received).max(0.0)) * 1000.0
        );
        self.apply_user_ws_fill(
            trade_id,
            &phase,
            order_id,
            "WS_ORDER_ACK_BACKFILL",
            Some(received),
        )
        .await;
    }

    async fn apply_user_ws_fill(
        &mut self,
        trade_id: i64,
        phase: &str,
        order_id: &str,
        ws_status: &str,
        ws_received_at: Option<f64>,
    ) {
        let side = if phase == "ENTRY" { "BUY" } else { "SELL" };
        let (filled, notional, first_fill) =
            match aggregate_position_fills(self.db_path.clone(), trade_id, side.to_owned()).await {
                Ok(value) => value,
                Err(error) => {
                    eprintln!(
                        "RUST_USER_WS_FILL_AGGREGATE_FAILED order_id={order_id} error={error}"
                    );
                    return;
                }
            };
        let Some(mut position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        let previous_status = position.status.clone();
        let (old_qty, old_notional) = if phase == "ENTRY" {
            (position.entry_filled, position.entry_cost)
        } else {
            (position.exit_filled, position.exit_value)
        };
        let changed = (filled - old_qty).abs() > 1e-8 || (notional - old_notional).abs() > 1e-8;
        if !changed {
            return;
        }

        if phase == "ENTRY" {
            position.entry_filled = filled.max(0.0);
            position.entry_cost = notional.max(0.0);
            position.entry_fee = fee_for(
                position.entry_filled,
                position.entry_cost,
                self.settings.fee_coefficient,
            );
            if position.entry_filled > 1e-9 {
                if let Some(at) = first_fill.or(position.entry_fill_epoch) {
                    position.entry_fill_epoch = Some(at);
                    position.max_hold_due_epoch =
                        Some((at + self.settings.max_hold_seconds).min(position.market_end - 1.0));
                }
                if position.entry_filled + 1e-8 >= position.requested_shares {
                    position.entry_order_state = "FILLED".into();
                } else if filled + 1e-8 < old_qty
                    || matches!(
                        position.entry_order_state.as_str(),
                        "ZERO_FILL_CONFIRMED" | "REJECTED" | "PREPARATION_FAILED"
                    )
                {
                    // A late, deduplicated trade event supersedes an earlier zero-fill
                    // conclusion; leave REST to confirm the order's terminal remainder.
                    position.entry_order_state = "RECONCILIATION_PENDING".into();
                } else if !is_entry_terminal(&position.entry_order_state) {
                    position.entry_order_state = "OPEN".into();
                }
                position.status = "OPEN".into();
            } else {
                position.entry_fill_epoch = None;
                position.max_hold_due_epoch = None;
                if old_qty > 1e-9 {
                    position.entry_order_state = "RECONCILIATION_PENDING".into();
                    position.status = "ENTRY_RECONCILIATION_PENDING".into();
                }
            }
        } else {
            position.exit_filled = filled.min(position.entry_filled).max(0.0);
            position.exit_value = if filled > position.entry_filled && filled > 0.0 {
                notional * (position.entry_filled / filled)
            } else {
                notional.max(0.0)
            };
            position.exit_fee = fee_for(
                position.exit_filled,
                position.exit_value,
                self.settings.fee_coefficient,
            );
            if position.exit_order_id.as_deref() == Some(order_id) {
                match aggregate_fills(self.db_path.clone(), order_id.to_owned()).await {
                    Ok((current_qty, current_notional, _)) => {
                        position.exit_current_order_filled = current_qty;
                        position.exit_current_order_value = current_notional;
                    }
                    Err(error) => eprintln!(
                        "RUST_USER_WS_CURRENT_EXIT_AGGREGATE_FAILED order_id={order_id} error={error}"
                    ),
                }
            }
            if position.remaining() <= 1e-8 {
                position.exit_order_state = "FILLED".into();
                position.status = "CLOSED".into();
                position.closed_at = Some(iso_epoch(epoch_seconds()));
                position.net_pnl = Some(
                    position.exit_value
                        - position.exit_fee
                        - position.entry_cost
                        - position.entry_fee,
                );
                position.exit_triggered = false;
            } else {
                if position.exit_order_id.as_deref() == Some(order_id)
                    && matches!(
                        position.exit_order_state.as_str(),
                        "ZERO_FILL_CONFIRMED" | "REJECTED" | "PREPARATION_FAILED"
                    )
                {
                    // A late trade event overrides a prior zero-fill conclusion for this order.
                    position.exit_order_state = "RECONCILIATION_PENDING".into();
                }
                position.status = "OPEN".into();
                position.closed_at = None;
                position.net_pnl = None;
                if previous_status == "CLOSED" {
                    position.exit_triggered = true;
                }
            }
        }

        self.positions.insert(trade_id, position.clone());
        if let Err(error) = save_position(self.db_path.clone(), position.clone()).await {
            eprintln!("RUST_USER_WS_POSITION_SAVE_FAILED trade_id={trade_id} error={error}");
        }
        if !order_id.is_empty() {
            let intent_id = if phase == "ENTRY" {
                position.entry_intent_id.clone()
            } else {
                position.exit_intent_id.clone()
            };
            if let Some(intent_id) = intent_id {
                let fully_filled = if phase == "ENTRY" {
                    position.entry_filled + 1e-8 >= position.requested_shares
                } else {
                    position.remaining() <= 1e-8
                };
                let intent_state = if fully_filled {
                    "FILLED"
                } else {
                    "RECONCILIATION_PENDING"
                };
                if let Err(error) = transition_intent(
                    self.db_path.clone(),
                    intent_id,
                    intent_state.into(),
                    "LIVE_USER_WS_FILL_PROJECTED".into(),
                    Some(order_id.to_owned()),
                    json!({
                        "order_id":order_id,
                        "trade_status":ws_status,
                        "matched_shares":filled,
                        "notional":notional,
                        "matched_at_epoch":first_fill,
                        "ws_received_at_epoch":ws_received_at,
                        "position_status":position.status
                    }),
                )
                .await
                {
                    eprintln!(
                        "RUST_USER_WS_INTENT_PROJECTION_FAILED trade_id={trade_id} order_id={order_id} error={error}"
                    );
                }
            }
        }
        let applied_ms =
            ws_received_at.map(|received| ((epoch_seconds() - received).max(0.0)) * 1000.0);
        eprintln!(
            "RUST_USER_WS_FILL_APPLIED trade_id={trade_id} phase={phase} order_id={order_id} ws_status={ws_status} matched_shares={filled:.6} notional={notional:.6} ws_to_projection_ms={}",
            applied_ms
                .map(|value| format!("{value:.3}"))
                .unwrap_or_else(|| "unknown".into())
        );
        let db_path = self.db_path.clone();
        let run_id = self.run_id.clone();
        let market_key = position.market_key.clone();
        let phase = phase.to_owned();
        let details = json!({
            "order_id":order_id,"ws_status":ws_status,"matched_shares":filled,
            "notional":notional,"ws_to_projection_ms":applied_ms,
            "source":"deduplicated_USER_WS_trade_table"
        });
        tokio::spawn(async move {
            let _ = record_event(
                db_path,
                run_id,
                market_key,
                Some(trade_id),
                phase,
                "LIVE_USER_WS_FILL_APPLIED".into(),
                details,
            )
            .await;
        });
        if position.status == "OPEN" && position.exit_triggered {
            self.maybe_start_exit(trade_id).await;
        }
    }

    fn reconcile_all(&mut self) {
        let pending = self
            .positions
            .values()
            .flat_map(|position| {
                let mut rows = Vec::new();
                if let Some(id) = position
                    .entry_order_id
                    .clone()
                    .filter(|_| !is_entry_terminal(&position.entry_order_state))
                {
                    rows.push((position.trade_id, "ENTRY".to_owned(), id));
                }
                if let Some(id) = position
                    .exit_order_id
                    .clone()
                    .filter(|_| !is_exit_terminal(&position.exit_order_state))
                {
                    rows.push((position.trade_id, "EXIT".to_owned(), id));
                }
                rows
            })
            .collect::<Vec<_>>();
        for (trade_id, phase, id) in pending {
            self.start_reconcile(trade_id, &phase, id);
        }
    }

    async fn on_message(&mut self, message: RuntimeMessage) {
        match message {
            RuntimeMessage::Metadata { market_key, result } => match result {
                Ok(metadata) => {
                    self.metadata_inflight.remove(&market_key);
                    self.metadata_retry_after.remove(&market_key);
                    eprintln!(
                        "RUST_MARKET_VERIFIED market={} tick={} min_size={}",
                        market_key, metadata.tick_size, metadata.minimum_order_size
                    );
                    self.metadata.insert(market_key.clone(), metadata);
                    for outcome in ["UP", "DOWN"] {
                        if let Some(book) = self.books.get("polymarket", outcome).cloned() {
                            self.queue_buy_presign(&market_key, &book);
                        }
                    }
                }
                Err(error) => {
                    self.metadata_inflight.remove(&market_key);
                    self.metadata_retry_after
                        .insert(market_key.clone(), epoch_seconds() + 2.0);
                    eprintln!(
                        "RUST_MARKET_METADATA_RETRY market={} error={}",
                        market_key, error
                    );
                }
            },
            RuntimeMessage::StrategyDecision {
                market_key,
                feature,
                result,
            } => {
                self.apply_strategy_decision(market_key, feature, result)
                    .await;
            }
            RuntimeMessage::Prepared {
                trade_id,
                phase,
                intent_id,
                price,
                size,
                result,
                presign_hit,
            } => {
                let Some(mut position) = self.positions.get(&trade_id).cloned() else {
                    return;
                };
                if phase == "ENTRY" && !self.entry_price_floor_passes(&position) {
                    position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                    position.status = "NO_POSITION".into();
                    position.closed_at = Some(iso_epoch(epoch_seconds()));
                    position.net_pnl = Some(0.0);
                    let _ = record_event(
                        self.db_path.clone(),
                        self.run_id.clone(),
                        position.market_key.clone(),
                        Some(trade_id),
                        "ENTRY".into(),
                        "LIVE_ENTRY_NOT_SENT_PRICE_FLOOR".into(),
                        json!({"order_sent":false,"floor":0.20,"reason":"latest selected-token ask is low or stale"}),
                    )
                    .await;
                    self.positions.insert(trade_id, position.clone());
                    let _ = save_position(self.db_path.clone(), position).await;
                    return;
                }
                let Ok(prepared) = result else {
                    if phase == "ENTRY" {
                        position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                        position.status = "NO_POSITION".into();
                    } else {
                        position.exit_order_state = "ZERO_FILL_CONFIRMED".into();
                        position.status = "OPEN".into();
                    }
                    let _ = record_event(
                        self.db_path.clone(),
                        self.run_id.clone(),
                        position.market_key.clone(),
                        Some(trade_id),
                        phase.clone(),
                        "LIVE_ORDER_PREPARATION_FAILED".into(),
                        json!({"error":result.err()}),
                    )
                    .await;
                    self.positions.insert(trade_id, position.clone());
                    let _ = save_position(self.db_path.clone(), position).await;
                    return;
                };
                let Some(handle) = prepared
                    .get("handle")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                else {
                    eprintln!(
                        "RUST_PREPARED_ORDER_HANDLE_MISSING trade_id={trade_id} phase={phase}"
                    );
                    if phase == "ENTRY" {
                        position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                        position.status = "NO_POSITION".into();
                    } else {
                        position.exit_order_state = "ZERO_FILL_CONFIRMED".into();
                        position.status = "OPEN".into();
                    }
                    let _ = record_event(
                        self.db_path.clone(),
                        self.run_id.clone(),
                        position.market_key.clone(),
                        Some(trade_id),
                        phase,
                        "LIVE_PREPARED_HANDLE_MISSING".into(),
                        json!({"order_sent":false}),
                    )
                    .await;
                    self.positions.insert(trade_id, position.clone());
                    let _ = save_position(self.db_path.clone(), position).await;
                    return;
                };
                if phase == "ENTRY" {
                    position.entry_intent_id = Some(intent_id.clone());
                    position.entry_order_state = "POSTING".into();
                } else {
                    position.exit_intent_id = Some(intent_id.clone());
                    position.exit_order_state = "POSTING".into();
                }
                position.status = if phase == "ENTRY" {
                    "ENTRY_POSTING"
                } else {
                    "EXIT_POSTING"
                }
                .into();
                let journal_started = Instant::now();
                let persist_pos = position.clone();
                let persist_intent = intent_id.clone();
                let persist_phase = phase.clone();
                let persist_side = if phase == "ENTRY" { "BUY" } else { "SELL" };
                let persist_order_type = if phase == "ENTRY" { "GTC" } else { "FAK" };
                let persist_price = price.clone();
                if let Err(error) = self.order_journal.enqueue(move |db| {
                    let result = db
                        .transaction()
                        .map_err(|e| format!("begin order intent: {e}"))
                        .and_then(|tx| {
                            write_order_intent(
                                &tx,
                                &persist_pos,
                                &persist_intent,
                                &persist_phase,
                                persist_side,
                                persist_order_type,
                                size,
                                &persist_price,
                            )?;
                            write_position(&tx, &persist_pos)?;
                            tx.commit().map_err(|e| format!("commit order intent: {e}"))
                        });
                    if let Err(error) = result {
                        eprintln!(
                            "RUST_ORDER_INTENT_PERSIST_FAILED trade_id={trade_id} error={error}"
                        );
                    }
                }) {
                    eprintln!("RUST_ORDER_INTENT_ENQUEUE_FAILED trade_id={trade_id} error={error}");
                    if phase == "ENTRY" {
                        position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                        position.status = "NO_POSITION".into();
                    } else {
                        position.exit_order_state = "ZERO_FILL_CONFIRMED".into();
                        position.status = "OPEN".into();
                    }
                    self.positions.insert(trade_id, position.clone());
                    let _ = save_position(self.db_path.clone(), position).await;
                    return;
                }
                self.dispatch_prepared_post(
                    position,
                    phase,
                    intent_id,
                    handle,
                    presign_hit,
                    journal_started.elapsed().as_secs_f64() * 1000.0,
                );
            }
            RuntimeMessage::Posted {
                trade_id,
                phase,
                intent_id,
                result,
                timing,
            } => {
                // Ensure the async pre-POST journal insert has committed before
                // updating shadow_trades / live_order_intents on the cold path.
                self.order_journal.flush().await;
                self.post_latency
                    .entry(phase.clone())
                    .or_default()
                    .record(&phase, timing);
                let Some(mut position) = self.positions.get(&trade_id).cloned() else {
                    return;
                };
                match result {
                    Ok(reply) if reply.get("success").and_then(Value::as_bool) == Some(true) => {
                        let order_id = reply
                            .get("order_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        if let Some(order_id) = order_id {
                            let response_status = reply
                                .get("status")
                                .and_then(Value::as_str)
                                .unwrap_or("unknown")
                                .to_ascii_lowercase();
                            let acknowledged_at = reply
                                .get("sdk_post_completed_epoch_ns")
                                .and_then(parse_number)
                                .map(|value| value / 1_000_000_000.0)
                                .unwrap_or_else(epoch_seconds);
                            let intent_was_terminal = if phase == "ENTRY" {
                                is_entry_terminal(&position.entry_order_state)
                            } else {
                                is_exit_terminal(&position.exit_order_state)
                            };
                            let intent_has_projected_fill = if phase == "ENTRY" {
                                position.entry_filled > 1e-9
                            } else {
                                position.exit_order_id.as_deref() == Some(order_id.as_str())
                                    && position.exit_current_order_filled > 1e-9
                            };
                            let preserve_projected_state =
                                intent_was_terminal || intent_has_projected_fill;
                            let current_intent_state = if phase == "ENTRY" {
                                position.entry_order_state.as_str()
                            } else {
                                position.exit_order_state.as_str()
                            };
                            let acknowledged_intent_state = match current_intent_state {
                                "RECONCILIATION_PENDING" => "RECONCILIATION_PENDING",
                                "OUTCOME_UNKNOWN" => "OUTCOME_UNKNOWN",
                                _ => "ACKNOWLEDGED",
                            };
                            if phase == "ENTRY" {
                                position.entry_order_id = Some(order_id.clone());
                                position
                                    .entry_order_ack_epoch
                                    .get_or_insert(acknowledged_at);
                                if position.entry_filled > 1e-9 {
                                    if position.entry_filled + 1e-8 >= position.requested_shares {
                                        position.entry_order_state = "FILLED".into();
                                    } else if response_status == "matched"
                                        || matches!(
                                            position.entry_order_state.as_str(),
                                            "ZERO_FILL_CONFIRMED"
                                                | "REJECTED"
                                                | "PREPARATION_FAILED"
                                        )
                                    {
                                        position.entry_order_state =
                                            "RECONCILIATION_PENDING".into();
                                    } else if !is_entry_terminal(&position.entry_order_state) {
                                        position.entry_order_state = "OPEN".into();
                                    }
                                    if position.status != "CLOSED" {
                                        position.status = "OPEN".into();
                                    }
                                } else if !is_entry_terminal(&position.entry_order_state) {
                                    if response_status == "matched" {
                                        // POST status is an acknowledgement only. Without a trade
                                        // row, keep shares at zero and reconcile asynchronously.
                                        position.entry_order_state =
                                            "RECONCILIATION_PENDING".into();
                                        position.status = "ENTRY_RECONCILIATION_PENDING".into();
                                    } else {
                                        position.entry_order_state = "OPEN".into();
                                        position.status = "ENTRY_PENDING".into();
                                    }
                                }
                            } else {
                                position.exit_order_id = Some(order_id.clone());
                                if position.remaining() <= 1e-8 {
                                    position.exit_order_state = "FILLED".into();
                                    position.status = "CLOSED".into();
                                    position
                                        .closed_at
                                        .get_or_insert_with(|| iso_epoch(epoch_seconds()));
                                    position.net_pnl = Some(
                                        position.exit_value
                                            - position.exit_fee
                                            - position.entry_cost
                                            - position.entry_fee,
                                    );
                                } else if position.exit_filled > 1e-9 {
                                    if !is_exit_terminal(&position.exit_order_state) {
                                        position.exit_order_state = "RECONCILIATION_PENDING".into();
                                    }
                                    if position.status != "CLOSED" {
                                        position.status = "OPEN".into();
                                    }
                                } else if !is_exit_terminal(&position.exit_order_state) {
                                    if response_status == "matched" {
                                        position.exit_order_state = "RECONCILIATION_PENDING".into();
                                        position.status = "EXIT_RECONCILIATION_PENDING".into();
                                    } else {
                                        position.exit_order_state = "POSTED".into();
                                        position.status = "EXIT_PENDING".into();
                                    }
                                }
                            }
                            let transition_result = if preserve_projected_state {
                                // Never let a late POST reply move a filled or terminal intent
                                // back to ACKNOWLEDGED.
                                Ok(())
                            } else {
                                transition_intent(
                                    self.db_path.clone(),
                                    intent_id.clone(),
                                    acknowledged_intent_state.into(),
                                    "LIVE_ORDER_ACCEPTED".into(),
                                    Some(order_id.clone()),
                                    reply.clone(),
                                )
                                .await
                            };
                            if let Err(error) = transition_result {
                                eprintln!(
                                    "RUST_ORDER_OWNERSHIP_PERSIST_FAILED order_id={} error={}",
                                    order_id, error
                                );
                                if phase == "ENTRY" {
                                    position.entry_order_state = "OUTCOME_UNKNOWN".into();
                                } else {
                                    position.exit_order_state = "OUTCOME_UNKNOWN".into();
                                }
                            }
                            self.positions.insert(trade_id, position.clone());
                            let _ = save_position(self.db_path.clone(), position.clone()).await;
                            self.spawn_record_event(
                                position.market_key.clone(),
                                Some(trade_id),
                                &phase,
                                "LIVE_ORDER_ACCEPTED",
                                json!({
                                    "source":"POST_RESPONSE",
                                    "accepted":true,
                                    "exchange_status":response_status,
                                    "fill_accounting":"USER_WS_TRADE_THEN_REST_RECONCILIATION",
                                    "reply":reply
                                }),
                            );
                            self.apply_user_ws_fill(
                                trade_id,
                                &phase,
                                &order_id,
                                "POST_ACK_WS_BACKFILL",
                                None,
                            )
                            .await;
                            self.start_reconcile(trade_id, &phase, order_id.clone());
                            if phase == "ENTRY" {
                                let tx = self.tx.clone();
                                let delay = self.settings.buy_ttl_seconds;
                                tokio::spawn(async move {
                                    sleep(Duration::from_secs_f64(delay)).await;
                                    let _ = tx
                                        .send(RuntimeMessage::CancelDue { trade_id, phase })
                                        .await;
                                });
                            }
                        } else if let Some(order_id) = if phase == "ENTRY" {
                            position.entry_order_id.clone()
                        } else {
                            position.exit_order_id.clone()
                        } {
                            eprintln!(
                                "RUST_POST_ACK_MISSING_ID_OVERRIDDEN_BY_USER_WS trade_id={trade_id} phase={phase} order_id={order_id}"
                            );
                            self.start_reconcile(trade_id, &phase, order_id);
                            return;
                        } else {
                            if phase == "ENTRY" {
                                position.entry_order_state = "OUTCOME_UNKNOWN".into();
                                position.status = "UNRESOLVED_LIVE_ORDER".into();
                            } else {
                                position.exit_order_state = "OUTCOME_UNKNOWN".into();
                                position.status = "UNRESOLVED_LIVE_ORDER".into();
                            }
                            let _ = transition_intent(
                                self.db_path.clone(),
                                intent_id,
                                "OUTCOME_UNKNOWN".into(),
                                "LIVE_ORDER_UNKNOWN".into(),
                                None,
                                reply.clone(),
                            )
                            .await;
                            self.positions.insert(trade_id, position.clone());
                            let _ = save_position(self.db_path.clone(), position).await;
                            eprintln!(
                                "RUST_ORDER_POST_ACCEPTED_WITHOUT_ID trade_id={trade_id} phase={phase}"
                            );
                            self.start_discovery(trade_id, &phase);
                        }
                    }
                    Err(error) => {
                        if let Some(order_id) = if phase == "ENTRY" {
                            position.entry_order_id.clone()
                        } else {
                            position.exit_order_id.clone()
                        } {
                            eprintln!(
                                "RUST_POST_ACK_ERROR_OVERRIDDEN_BY_USER_WS trade_id={trade_id} phase={phase} order_id={order_id}"
                            );
                            let _ = record_event(
                                self.db_path.clone(),
                                self.run_id.clone(),
                                position.market_key.clone(),
                                Some(trade_id),
                                phase.clone(),
                                "LIVE_POST_ERROR_AFTER_WS_ACK".into(),
                                json!({"order_id":order_id,"error":error}),
                            )
                            .await;
                            self.start_reconcile(trade_id, &phase, order_id);
                            return;
                        }
                        let definitive = is_definitive_pre_post_or_rejection(&error);
                        let state = if definitive {
                            "ZERO_FILL_CONFIRMED"
                        } else {
                            "OUTCOME_UNKNOWN"
                        };
                        let event = if definitive {
                            "LIVE_FAK_NO_FILL"
                        } else {
                            "LIVE_ORDER_UNKNOWN"
                        };
                        let _ = transition_intent(
                            self.db_path.clone(),
                            intent_id,
                            state.into(),
                            event.into(),
                            None,
                            json!({"error":error}),
                        )
                        .await;
                        if phase == "ENTRY" {
                            position.entry_order_state = state.into();
                            position.status = if definitive {
                                "NO_POSITION"
                            } else {
                                "UNRESOLVED_LIVE_ORDER"
                            }
                            .into();
                        } else {
                            position.exit_order_state = state.into();
                            position.status = if definitive {
                                "OPEN"
                            } else {
                                "UNRESOLVED_LIVE_ORDER"
                            }
                            .into();
                        }
                        let _ = record_event(
                            self.db_path.clone(),
                            self.run_id.clone(),
                            position.market_key.clone(),
                            Some(trade_id),
                            phase.clone(),
                            event.into(),
                            json!({"error":error,"definitive":definitive}),
                        )
                        .await;
                        self.positions.insert(trade_id, position.clone());
                        let _ = save_position(self.db_path.clone(), position).await;
                        if !definitive {
                            self.start_discovery(trade_id, &phase);
                        }
                    }
                    Ok(reply) => {
                        let message = reply
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("order rejected");
                        let definitive = true;
                        let _ = transition_intent(
                            self.db_path.clone(),
                            intent_id,
                            "REJECTED".into(),
                            "LIVE_ORDER_REJECTED".into(),
                            None,
                            json!({"reply":reply}),
                        )
                        .await;
                        if phase == "ENTRY" {
                            position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                            position.status = "NO_POSITION".into();
                        } else {
                            position.exit_order_state = "ZERO_FILL_CONFIRMED".into();
                            position.status = "OPEN".into();
                        }
                        let _ = record_event(
                            self.db_path.clone(),
                            self.run_id.clone(),
                            position.market_key.clone(),
                            Some(trade_id),
                            phase,
                            "LIVE_ORDER_REJECTED".into(),
                            json!({"message":message,"definitive":definitive}),
                        )
                        .await;
                        self.positions.insert(trade_id, position.clone());
                        let _ = save_position(self.db_path.clone(), position).await;
                    }
                }
            }
            RuntimeMessage::CancelDue { trade_id, phase } => self.cancel_entry(trade_id, &phase),
            RuntimeMessage::Canceled {
                trade_id,
                phase,
                order_id,
                result,
            } => {
                self.canceling.remove(&trade_id);
                match result {
                    Err(error) => eprintln!(
                        "RUST_ORDER_CANCEL_UNCERTAIN trade_id={trade_id} order_id={order_id} error={error}"
                    ),
                    Ok(value) => eprintln!(
                        "RUST_ORDER_CANCEL_RESULT trade_id={trade_id} order_id={order_id} result={value}"
                    ),
                }
                if let Some(position) = self.positions.get_mut(&trade_id) {
                    position.last_cancel_epoch = epoch_seconds();
                }
                self.start_reconcile(trade_id, &phase, order_id);
            }
            RuntimeMessage::Discovered {
                trade_id,
                phase,
                result,
            } => {
                self.discovering.remove(&(trade_id, phase.clone()));
                match result {
                    Ok(Some(order_id)) => {
                        if let Some(mut position) = self.positions.get(&trade_id).cloned() {
                            let intent = if phase == "ENTRY" {
                                position.entry_intent_id.clone()
                            } else {
                                position.exit_intent_id.clone()
                            };
                            if phase == "ENTRY" {
                                position.entry_order_id = Some(order_id.clone());
                                position
                                    .entry_order_ack_epoch
                                    .get_or_insert_with(epoch_seconds);
                                position.entry_order_state = "RECONCILIATION_PENDING".into();
                                position.status = "ENTRY_RECONCILIATION_PENDING".into();
                            } else {
                                position.exit_order_id = Some(order_id.clone());
                                position.exit_order_state = "RECONCILIATION_PENDING".into();
                                position.status = "EXIT_RECONCILIATION_PENDING".into();
                            }
                            if let Some(intent) = intent {
                                let _=transition_intent(self.db_path.clone(),intent,"RECONCILIATION_PENDING".into(),
                                "LIVE_ORDER_DISCOVERED".into(),Some(order_id.clone()),json!({"ownership_match":"unique_market_asset_side_size_price_time"})).await;
                            }
                            let _ = record_event(
                                self.db_path.clone(),
                                self.run_id.clone(),
                                position.market_key.clone(),
                                Some(trade_id),
                                phase.clone(),
                                "LIVE_ORDER_DISCOVERED".into(),
                                json!({"order_id":order_id}),
                            )
                            .await;
                            self.positions.insert(trade_id, position.clone());
                            let _ = save_position(self.db_path.clone(), position).await;
                            self.apply_user_ws_fill(
                                trade_id,
                                &phase,
                                &order_id,
                                "DISCOVERY_WS_BACKFILL",
                                None,
                            )
                            .await;
                            self.start_reconcile(trade_id, &phase, order_id);
                        }
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "RUST_ORDER_DISCOVERY_RETRY trade_id={trade_id} phase={phase} error={error}"
                    ),
                }
            }
            RuntimeMessage::Reconciled {
                trade_id,
                phase,
                order_id,
                result,
            } => {
                self.apply_reconciliation(trade_id, &phase, &order_id, result)
                    .await
            }
            RuntimeMessage::Resolved { trade_id, result } => {
                self.apply_resolution(trade_id, result).await
            }
            RuntimeMessage::PoolReady {
                key,
                token_id,
                price,
                size,
                side,
                result,
            } => {
                if let Some(count) = self.presign_inflight.get_mut(&key) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        self.presign_inflight.remove(&key);
                    }
                }
                match result {
                    Ok(prepared) => {
                        let now = epoch_seconds();
                        let expires = now + 14.0;
                        let slots = self.presigned.entry(key.clone()).or_default();
                        slots.retain(|(_, exp)| *exp > now);
                        slots.push_back((prepared, expires));
                        while slots.len() > 2 {
                            slots.pop_front();
                        }
                        eprintln!(
                            "RUST_PRESIGN_READY side={} token={} price={} size={:.6} slots={} ttl_ms=14000",
                            side,
                            token_id,
                            price,
                            size,
                            slots.len()
                        );
                    }
                    Err(error) => eprintln!(
                        "RUST_PRESIGN_FAILED side={} token={} price={} error={}",
                        side, token_id, price, error
                    ),
                }
            }
        }
    }

    fn cancel_entry(&mut self, trade_id: i64, phase: &str) {
        let Some(position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        if phase != "ENTRY"
            || !matches!(
                position.entry_order_state.as_str(),
                "OPEN" | "RECONCILIATION_PENDING"
            )
        {
            return;
        }
        let acknowledged = position
            .entry_order_ack_epoch
            .or(position.entry_order_created)
            .unwrap_or_else(epoch_seconds);
        if epoch_seconds() < acknowledged + self.settings.buy_ttl_seconds {
            return;
        }
        let Some(order_id) = position.entry_order_id.clone() else {
            return;
        };
        if !self.canceling.insert(trade_id) {
            return;
        }
        let engine = Arc::clone(&self.engine);
        let tx = self.tx.clone();
        let phase = phase.to_owned();
        tokio::spawn(async move {
            let result = match timeout(
                Duration::from_secs(4),
                engine.cancel_order(&json!({"order_id":order_id})),
            )
            .await
            {
                Ok(Ok(value)) => Ok(value),
                Ok(Err(error)) => Err(error_message(&error)),
                Err(_) => Err("cancel timed out".into()),
            };
            let _ = tx
                .send(RuntimeMessage::Canceled {
                    trade_id,
                    phase,
                    order_id,
                    result,
                })
                .await;
        });
    }

    async fn apply_reconciliation(
        &mut self,
        trade_id: i64,
        phase: &str,
        order_id: &str,
        result: Result<ReconcileData, String>,
    ) {
        self.reconciling.remove(&(trade_id, phase.to_owned()));
        let Some(mut position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        let data = match result {
            Ok(data) => data,
            Err(error) => {
                eprintln!(
                    "RUST_RECONCILIATION_RETRY trade_id={trade_id} phase={phase} order_id={order_id} error={error}"
                );
                if phase == "ENTRY" {
                    let already_filled = position.requested_shares > 0.0
                        && position.entry_filled + 1e-8 >= position.requested_shares;
                    if already_filled {
                        position.entry_order_state = "FILLED".into();
                    } else if !is_entry_terminal(&position.entry_order_state) {
                        position.entry_order_state = "RECONCILIATION_PENDING".into();
                    }
                } else if position.remaining() <= 1e-8 {
                    position.exit_order_state = "FILLED".into();
                } else if !is_exit_terminal(&position.exit_order_state) {
                    position.exit_order_state = "RECONCILIATION_PENDING".into();
                }
                self.positions.insert(trade_id, position.clone());
                let _ = save_position(self.db_path.clone(), position.clone()).await;
                if position.status == "OPEN" && position.exit_triggered {
                    self.maybe_start_exit(trade_id).await;
                }
                return;
            }
        };
        let _ = store_fills(
            self.db_path.clone(),
            position.condition_id.clone(),
            "REST".into(),
            data.fills,
        )
        .await;
        let (filled, notional, first_fill) =
            match aggregate_fills(self.db_path.clone(), order_id.to_owned()).await {
                Ok(value) => value,
                Err(error) => {
                    eprintln!("RUST_FILL_AGGREGATE_ERROR order_id={order_id} error={error}");
                    return;
                }
            };
        let order = data.order.unwrap_or(Value::Null);
        let status = order
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let reported = order
            .get("size_matched")
            .and_then(parse_number)
            .unwrap_or(0.0);
        let filled_qty = filled.max(0.0);
        let now = epoch_seconds();
        let missing_is_terminal = if data.order_not_found {
            if phase == "ENTRY" {
                position.last_cancel_epoch > 0.0
                    || now >= position.market_end
                    || position
                        .entry_order_ack_epoch
                        .or(position.entry_order_created)
                        .is_some_and(|at| now >= at + self.settings.buy_ttl_seconds + 5.0)
            } else {
                now >= position.market_end
                    || position
                        .exit_order_created
                        .is_some_and(|at| now >= at + 5.0)
            }
        } else {
            false
        };
        let effective_complete = data.complete || missing_is_terminal;
        if phase == "ENTRY" {
            let terminal = missing_is_terminal
                || order_terminal(&status, reported, filled_qty, position.requested_shares);
            position.entry_filled = filled_qty;
            position.entry_cost = notional;
            position.entry_fee = fee_for(filled_qty, notional, self.settings.fee_coefficient);
            if position.entry_fill_epoch.is_none() {
                position.entry_fill_epoch = first_fill;
            }
            if filled_qty <= 1e-9
                && (is_zero_fill_terminal(&status) || missing_is_terminal)
                && reported <= 1e-9
                && effective_complete
            {
                position.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                position.status = "NO_POSITION".into();
                position.closed_at = Some(iso_epoch(now));
                position.net_pnl = Some(0.0);
                let _ = transition_intent(
                    self.db_path.clone(),
                    position.entry_intent_id.clone().unwrap_or_default(),
                    "ZERO_FILL_CONFIRMED".into(),
                    "LIVE_GTC_NO_FILL".into(),
                    Some(order_id.to_owned()),
                    json!({"order_status":status,"order_not_found":data.order_not_found,"size_matched":reported}),
                )
                .await;
            } else if filled_qty > 1e-9 {
                position.entry_order_state = if filled_qty + 1e-8 >= position.requested_shares {
                    "FILLED"
                } else if terminal {
                    "CANCELED_PARTIAL"
                } else {
                    "OPEN"
                }
                .into();
                position.status = "OPEN".into();
                let fill_at = position.entry_fill_epoch.unwrap_or_else(epoch_seconds);
                position.max_hold_due_epoch =
                    Some((fill_at + self.settings.max_hold_seconds).min(position.market_end - 1.0));
                if terminal || position.entry_order_state == "FILLED" {
                    let _ = transition_intent(
                        self.db_path.clone(),
                        position.entry_intent_id.clone().unwrap_or_default(),
                        position.entry_order_state.clone(),
                        if position.entry_order_state == "FILLED" {
                            "LIVE_GTC_FILLED"
                        } else {
                            "LIVE_GTC_PARTIAL_CANCELED"
                        }
                        .into(),
                        Some(order_id.to_owned()),
                        json!({"order_status":status,"order_not_found":data.order_not_found,"filled_shares":filled_qty,"notional":notional}),
                    )
                    .await;
                }
            } else {
                position.entry_order_state = "RECONCILIATION_PENDING".into();
                position.status = "ENTRY_RECONCILIATION_PENDING".into();
            }
        } else {
            let terminal = missing_is_terminal
                || order_terminal(
                    &status,
                    reported,
                    filled_qty,
                    position.exit_requested_shares.max(position.remaining()),
                );
            let old_order_qty = position.exit_current_order_filled;
            let old_order_notional = position.exit_current_order_value;
            let delta_qty = filled_qty - old_order_qty;
            let delta_notional = notional - old_order_notional;
            let fee_delta = fee_for(filled_qty, notional, self.settings.fee_coefficient)
                - fee_for(
                    old_order_qty,
                    old_order_notional,
                    self.settings.fee_coefficient,
                );
            position.exit_filled =
                (position.exit_filled + delta_qty).clamp(0.0, position.entry_filled);
            position.exit_value = (position.exit_value + delta_notional).max(0.0);
            position.exit_fee = (position.exit_fee + fee_delta).max(0.0);
            position.exit_current_order_filled = filled_qty;
            position.exit_current_order_value = notional;
            if terminal && (effective_complete || position.remaining() <= 1e-8) {
                let prior_intent = position.exit_intent_id.clone();
                position.exit_order_state = if filled_qty <= 1e-9 {
                    "ZERO_FILL_CONFIRMED"
                } else {
                    "PARTIALLY_FILLED_CANCELLED"
                }
                .into();
                position.exit_order_id = None;
                position.exit_intent_id = None;
                if position.remaining() <= 1e-8 {
                    position.status = "CLOSED".into();
                    position.closed_at = Some(iso_epoch(epoch_seconds()));
                    position.net_pnl = Some(
                        position.exit_value
                            - position.exit_fee
                            - position.entry_cost
                            - position.entry_fee,
                    );
                    position.exit_triggered = false;
                } else {
                    position.status = "OPEN".into();
                    position.exit_triggered = true;
                }
                if let Some(intent_id) = prior_intent {
                    let _=transition_intent(self.db_path.clone(),intent_id,
                    position.exit_order_state.clone(),"LIVE_EXIT_RECONCILED".into(),Some(order_id.to_owned()),
                    json!({"order_status":status,"order_not_found":data.order_not_found,"filled_shares":filled_qty,"remaining_shares":position.remaining()})).await;
                }
            } else {
                position.exit_order_state = "RECONCILIATION_PENDING".into();
                if position.remaining() <= 1e-8 {
                    position.status = "CLOSED".into();
                    position.closed_at = Some(iso_epoch(epoch_seconds()));
                    position.net_pnl = Some(
                        position.exit_value
                            - position.exit_fee
                            - position.entry_cost
                            - position.entry_fee,
                    );
                    position.exit_triggered = false;
                } else {
                    position.status = "EXIT_RECONCILIATION_PENDING".into();
                }
            }
        }
        if !effective_complete {
            let outcome_is_proven = if phase == "ENTRY" {
                position.entry_filled + 1e-8 >= position.requested_shares
            } else {
                position.remaining() <= 1e-8
            };
            if !outcome_is_proven {
                if phase == "ENTRY" && position.entry_filled > 1e-9 {
                    // Exposure is known from trade rows even if the order-state query
                    // timed out; keep the position visible while its live remainder
                    // is reconciled. Exit submission still waits for a terminal entry.
                    position.status = "OPEN".into();
                    position.entry_order_state = "RECONCILIATION_PENDING".into();
                } else if phase == "ENTRY" || position.exit_order_id.is_some() {
                    position.status = format!("{}_RECONCILIATION_PENDING", phase);
                }
            }
        }
        self.spawn_record_event(
            position.market_key.clone(),
            Some(trade_id),
            phase,
            "LIVE_ORDER_RECONCILED",
            json!({"order_id":order_id,"order_status":status,
                "size_matched":reported,"trade_fill_shares":filled_qty,"trade_fill_notional":notional,
                "query_complete":data.complete,"position_remaining":position.remaining()}),
        );
        self.positions.insert(trade_id, position.clone());
        let _ = save_position(self.db_path.clone(), position.clone()).await;
        if position.status == "OPEN" && position.exit_triggered {
            self.maybe_start_exit(trade_id).await;
        }
    }

    async fn housekeeping(&mut self) {
        if !self.strategy_inflight {
            if let Some((market_key, feature)) = self.pending_strategy_feature.take() {
                self.queue_strategy_decision(market_key, feature);
            }
        }
        let now = epoch_seconds();
        if let Some(pair) = self.pair.clone() {
            let key = &pair.polymarket.key;
            if !self.metadata.contains_key(key)
                && !self.metadata_inflight.contains(key)
                && now >= self.metadata_retry_after.get(key).copied().unwrap_or(0.0)
            {
                self.start_market_metadata_query(pair);
            }
        }
        let ids = self.positions.keys().copied().collect::<Vec<_>>();
        self.presigned.retain(|_, slots| {
            slots.retain(|(_, expires)| *expires > now);
            !slots.is_empty()
        });
        self.presign_last_refresh
            .retain(|_, refreshed_at| now - *refreshed_at < 3.0);
        for trade_id in ids {
            let Some(position) = self.positions.get(&trade_id).cloned() else {
                continue;
            };
            let entry_ack = position
                .entry_order_ack_epoch
                .or(position.entry_order_created);
            if matches!(
                position.entry_order_state.as_str(),
                "OPEN" | "RECONCILIATION_PENDING"
            ) && entry_ack.is_some_and(|at| now >= at + self.settings.buy_ttl_seconds)
                && now - position.last_cancel_epoch >= self.settings.poll_seconds
            {
                self.cancel_entry(trade_id, "ENTRY");
            }
            if let Some(order_id) = position
                .entry_order_id
                .clone()
                .filter(|_| !is_entry_terminal(&position.entry_order_state))
            {
                if now >= position.market_end + 60.0 {
                    if let Some(mut expired) = self.positions.get(&trade_id).cloned() {
                        if expired.entry_filled <= 1e-9 {
                            expired.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                            expired.status = "NO_POSITION".into();
                            expired.closed_at = Some(iso_epoch(now));
                            expired.net_pnl = Some(0.0);
                        } else {
                            expired.entry_order_state = if expired.entry_filled + 1e-8
                                >= expired.requested_shares
                            {
                                "FILLED"
                            } else {
                                "CANCELED_PARTIAL"
                            }
                            .into();
                            if expired.remaining() > 1e-9 && expired.exit_order_id.is_none() {
                                expired.status = "SETTLEMENT_PENDING".into();
                            }
                        }
                        eprintln!(
                            "RUST_ORDER_RECONCILE_EXPIRED trade_id={trade_id} phase=ENTRY order_id={order_id} market={} status={}",
                            expired.market_key, expired.status
                        );
                        self.positions.insert(trade_id, expired.clone());
                        let _ = save_position(self.db_path.clone(), expired).await;
                    }
                } else {
                    self.start_reconcile(trade_id, "ENTRY", order_id);
                }
            }
            if let Some(order_id) = position
                .exit_order_id
                .clone()
                .filter(|_| !is_exit_terminal(&position.exit_order_state))
            {
                if now >= position.market_end + 60.0 {
                    if let Some(mut expired) = self.positions.get(&trade_id).cloned() {
                        expired.exit_order_state = if expired.exit_current_order_filled > 1e-9 {
                            "PARTIALLY_FILLED_CANCELLED"
                        } else {
                            "ZERO_FILL_CONFIRMED"
                        }
                        .into();
                        expired.exit_order_id = None;
                        expired.exit_intent_id = None;
                        expired.status = if expired.remaining() > 1e-9 {
                            "SETTLEMENT_PENDING"
                        } else {
                            "CLOSED"
                        }
                        .into();
                        if expired.status == "CLOSED" && expired.closed_at.is_none() {
                            expired.closed_at = Some(iso_epoch(now));
                            expired.net_pnl = Some(
                                expired.exit_value
                                    - expired.exit_fee
                                    - expired.entry_cost
                                    - expired.entry_fee,
                            );
                        }
                        eprintln!(
                            "RUST_ORDER_RECONCILE_EXPIRED trade_id={trade_id} phase=EXIT order_id={order_id} market={} status={}",
                            expired.market_key, expired.status
                        );
                        self.positions.insert(trade_id, expired.clone());
                        let _ = save_position(self.db_path.clone(), expired).await;
                    }
                } else {
                    self.start_reconcile(trade_id, "EXIT", order_id);
                }
            }
            if position.entry_order_id.is_none()
                && matches!(
                    position.entry_order_state.as_str(),
                    "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
                )
            {
                if now >= position.market_end + 60.0 && position.entry_filled <= 1e-9 {
                    if let Some(mut expired) = self.positions.get(&trade_id).cloned() {
                        expired.entry_order_state = "ZERO_FILL_CONFIRMED".into();
                        expired.status = "NO_POSITION".into();
                        expired.closed_at = Some(iso_epoch(now));
                        expired.net_pnl = Some(0.0);
                        eprintln!(
                            "RUST_ORDER_DISCOVERY_EXPIRED trade_id={trade_id} phase=ENTRY market={}; marking NO_POSITION",
                            expired.market_key
                        );
                        self.positions.insert(trade_id, expired.clone());
                        let _ = save_position(self.db_path.clone(), expired).await;
                    }
                } else {
                    self.start_discovery(trade_id, "ENTRY");
                }
            }
            if position.exit_order_id.is_none()
                && matches!(
                    position.exit_order_state.as_str(),
                    "OUTCOME_UNKNOWN" | "RECONCILIATION_PENDING"
                )
            {
                if now >= position.market_end + 60.0 {
                    if let Some(mut expired) = self.positions.get(&trade_id).cloned() {
                        expired.exit_order_state = "ZERO_FILL_CONFIRMED".into();
                        expired.status = if expired.remaining() > 1e-9 {
                            "SETTLEMENT_PENDING"
                        } else {
                            "CLOSED"
                        }
                        .into();
                        eprintln!(
                            "RUST_ORDER_DISCOVERY_EXPIRED trade_id={trade_id} phase=EXIT market={}; status={}",
                            expired.market_key, expired.status
                        );
                        self.positions.insert(trade_id, expired.clone());
                        let _ = save_position(self.db_path.clone(), expired).await;
                    }
                } else {
                    self.start_discovery(trade_id, "EXIT");
                }
            }
            if position.status == "OPEN" {
                if !position.trade_mode.skips_exits() {
                    self.queue_sell_presign(trade_id);
                }
                if !position.trade_mode.skips_exits()
                    && position.max_hold_due_epoch.is_some_and(|due| now >= due)
                    && !position.exit_triggered
                {
                    if let Some(mut current) = self.positions.get(&trade_id).cloned() {
                        current.exit_triggered = true;
                        current.exit_reason = Some("max_hold".into());
                        current.features["exit_ws_received_epoch"] = json!(now);
                        current.features["exit_decision_epoch"] = json!(epoch_seconds());
                        self.positions.insert(trade_id, current.clone());
                        let persist_pos = current.clone();
                        let _ = self.order_journal.enqueue(move |db| {
                            let _ = db.transaction().and_then(|tx| {
                                let _ = write_position(&tx, &persist_pos);
                                tx.commit()
                            });
                        });
                        let db_path = self.db_path.clone();
                        let run_id = self.run_id.clone();
                        let market_key = position.market_key.clone();
                        let due_epoch = position.max_hold_due_epoch;
                        tokio::spawn(async move {
                            let _ = record_event(
                                db_path,
                                run_id,
                                market_key,
                                Some(trade_id),
                                "EXIT_RULE".into(),
                                "MAX_HOLD_EXIT_TRIGGERED".into(),
                                json!({"trigger_source":"independent_clock","due_epoch":due_epoch}),
                            )
                            .await;
                        });
                    }
                }
                let entry_terminal = is_entry_terminal(&position.entry_order_state);
                let exit_terminal = position.exit_order_id.is_none()
                    || is_exit_terminal(&position.exit_order_state);
                if now >= position.market_end
                    && position.remaining() > 1e-9
                    && entry_terminal
                    && exit_terminal
                {
                    if let Some(mut current) = self.positions.get(&trade_id).cloned() {
                        current.status = "SETTLEMENT_PENDING".into();
                        let _ = save_position(self.db_path.clone(), current.clone()).await;
                        self.positions.insert(trade_id, current);
                    }
                }
            }
            if position.status == "SETTLEMENT_PENDING"
                || (position.trade_mode.skips_exits() && position.status == "UNRESOLVED_AT_END")
            {
                let grace_deadline = position.market_end + self.settings.resolution_grace_seconds;
                if position.status == "SETTLEMENT_PENDING" && now >= grace_deadline {
                    if let Some(mut timed_out) = self.positions.get(&trade_id).cloned() {
                        timed_out.status = "UNRESOLVED_AT_END".into();
                        eprintln!(
                            "RUST_SETTLEMENT_GRACE_EXCEEDED trade_id={trade_id} market={} grace_s={:.0}",
                            timed_out.market_key, self.settings.resolution_grace_seconds
                        );
                        self.positions.insert(trade_id, timed_out.clone());
                        let _ = save_position(self.db_path.clone(), timed_out).await;
                    }
                } else if now
                    - self
                        .last_resolution_poll
                        .get(&trade_id)
                        .copied()
                        .unwrap_or(0.0)
                    >= if position.status == "UNRESOLVED_AT_END" {
                        60.0
                    } else {
                        5.0
                    }
                {
                    self.last_resolution_poll.insert(trade_id, now);
                    self.start_resolution_poll(position.clone());
                }
            }
            if position.status == "OPEN" && position.exit_triggered {
                self.maybe_start_exit(trade_id).await;
            }
        }
        let _ = self.features.close_completed(now);
    }

    fn start_resolution_poll(&self, position: Position) {
        let tx = self.tx.clone();
        let client = self.http_client.clone();
        tokio::spawn(async move {
            let result = resolve_market(
                &client,
                &position.market_key,
                &position.condition_id,
                &position.up_token,
                &position.down_token,
            )
            .await;
            let _ = tx
                .send(RuntimeMessage::Resolved {
                    trade_id: position.trade_id,
                    result,
                })
                .await;
        });
    }

    async fn apply_resolution(&mut self, trade_id: i64, result: Result<Option<String>, String>) {
        let Some(mut position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        match result {
            Ok(Some(winner)) if winner == position.up_token || winner == position.down_token => {
                position.settlement_winner = Some(winner.clone());
                position.settlement_payout = if winner == position.token_id {
                    position.remaining()
                } else {
                    0.0
                };
                position.status = "SETTLED".into();
                position.closed_at = Some(iso_epoch(epoch_seconds()));
                position.net_pnl = Some(
                    position.exit_value - position.exit_fee + position.settlement_payout
                        - position.entry_cost
                        - position.entry_fee,
                );
                let _ = record_resolution(
                    self.db_path.clone(),
                    position.market_key.clone(),
                    position.condition_id.clone(),
                    winner.clone(),
                )
                .await;
                self.spawn_record_event(
                    position.market_key.clone(),
                    Some(trade_id),
                    "SETTLEMENT",
                    "SETTLED",
                    json!({"winning_asset_id":winner,"payout":position.settlement_payout,"net_pnl":position.net_pnl}),
                );
                self.positions.insert(trade_id, position.clone());
                let _ = save_position(self.db_path.clone(), position).await;
            }
            Ok(None) => {}
            Err(error) => eprintln!(
                "RUST_SETTLEMENT_POLL_RETRY market={} error={}",
                position.market_key, error
            ),
            _ => {}
        }
    }

    async fn retry_triggered_exits(&mut self) {
        let ids = self
            .positions
            .values()
            .filter(|p| !p.trade_mode.skips_exits() && p.exit_triggered && p.status == "OPEN")
            .map(|p| p.trade_id)
            .collect::<Vec<_>>();
        for id in ids {
            self.maybe_start_exit(id).await;
        }
    }

    fn queue_buy_presign(&mut self, market_key: &str, book: &BookState) {
        if book.venue != "polymarket" || book.market_key != market_key {
            return;
        }
        let Some(meta) = self.metadata.get(market_key).cloned() else {
            return;
        };
        let Some(ask) = book.best_ask() else {
            return;
        };
        if !entry_price_allowed(self.settings.trade_mode, ask.price) {
            return;
        }
        if book.age_seconds(epoch_seconds()) > self.settings.max_book_age_seconds {
            return;
        }
        let size = self
            .settings
            .shares
            .max(self.settings.min_order_size)
            .max(meta.minimum_order_size);
        // Keep the current signal price first, then adjacent exact tick prices.
        for delta in [0, -1, 1, -2, 2, -3, 3, -4, 4] {
            let Some(offset) = self.settings.buy_offset_ticks.checked_add_signed(delta) else {
                continue;
            };
            if let Some(price) = ask_plus_ticks(ask.price, &meta.tick_size, offset) {
                self.queue_presign(
                    "BUY",
                    market_key,
                    &book.token_id,
                    price,
                    size,
                    meta.tick_size.clone(),
                );
            }
        }
    }

    fn queue_sell_presign(&mut self, trade_id: i64) {
        let Some(position) = self.positions.get(&trade_id).cloned() else {
            return;
        };
        if position.trade_mode.skips_exits()
            || position.status != "OPEN"
            || sellable_shares_lot2(position.remaining()) <= 0.0
            || position.exit_order_id.is_some()
            || position.exit_order_state == "PREPARING"
        {
            return;
        }
        let Some(meta) = self.metadata.get(&position.market_key).cloned() else {
            return;
        };
        let Some(price) = sell_floor(&meta.tick_size) else {
            return;
        };
        self.queue_presign(
            "SELL",
            &position.market_key,
            &position.token_id,
            price,
            position.remaining(),
            meta.tick_size,
        );
    }

    fn queue_presign(
        &mut self,
        side: &str,
        market_key: &str,
        token_id: &str,
        price: String,
        size: f64,
        tick_size: String,
    ) {
        const TARGET_SLOTS: usize = 2;
        let key = presign_key(side, token_id, &price, size);
        let now = epoch_seconds();
        let fresh_count = self
            .presigned
            .get(&key)
            .map(|slots| slots.iter().filter(|(_, exp)| *exp > now + 3.0).count())
            .unwrap_or(0);
        let inflight_for_key = self.presign_inflight.get(&key).copied().unwrap_or(0);
        let total_inflight: usize = self.presign_inflight.values().sum();
        if fresh_count + inflight_for_key >= TARGET_SLOTS
            || (side == "BUY" && total_inflight >= 32)
            || (fresh_count > 0
                && now - self.presign_last_refresh.get(&key).copied().unwrap_or(0.0) < 0.25)
        {
            return;
        }
        let needed = (TARGET_SLOTS - (fresh_count + inflight_for_key)).min(
            if side == "BUY" {
                32usize.saturating_sub(total_inflight)
            } else {
                TARGET_SLOTS
            },
        );
        if needed == 0 {
            return;
        }
        *self.presign_inflight.entry(key.clone()).or_insert(0) += needed;
        self.presign_last_refresh.insert(key.clone(), now);
        for _ in 0..needed {
            let engine = Arc::clone(&self.engine);
            let semaphore = Arc::clone(&self.presign_semaphore);
            let tx = self.tx.clone();
            let market_key = market_key.to_owned();
            let token_id = token_id.to_owned();
            let side = side.to_owned();
            let key_for_task = key.clone();
            let price_for_task = price.clone();
            let tick_size = tick_size.clone();
            tokio::spawn(async move {
                // Serialize ECDSA presigns and yield 1ms between signs so bursts
                // on market open or price jumps cannot starve the 2-vCPU WS hot path.
                let _permit = match semaphore.acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => return,
                };
                let request = json!({"token_id":token_id,"side":side,"price":price_for_task,
                    "size":format!("{size:.6}"),"order_type":if side=="BUY"{"GTC"}else{"FAK"},
                    "post_only":false,"tick_size":tick_size,"handle_ttl_seconds":15.0});
                let result =
                    match timeout(Duration::from_secs(8), engine.prepare_limit(&request)).await {
                        Ok(Ok(value)) => Ok(value),
                        Ok(Err(error)) => Err(error_message(&error)),
                        Err(_) => Err("pre-sign operation timed out".into()),
                    };
                sleep(Duration::from_millis(1)).await;
                drop(_permit);
                let _ = tx
                    .send(RuntimeMessage::PoolReady {
                        key: key_for_task,
                        token_id,
                        price: price_for_task,
                        size,
                        side: side.clone(),
                        result,
                    })
                    .await;
                let _ = market_key;
            });
        }
    }

    fn take_presigned(
        &mut self,
        side: &str,
        token_id: &str,
        price: &str,
        size: f64,
    ) -> Option<Value> {
        let key = presign_key(side, token_id, price, size);
        let now = epoch_seconds();
        let slots = self.presigned.get_mut(&key)?;
        while let Some((value, expires)) = slots.pop_front() {
            if expires > now {
                if slots.is_empty() {
                    self.presigned.remove(&key);
                }
                return Some(value);
            }
        }
        self.presigned.remove(&key);
        None
    }

    fn spawn_record_event(
        &self,
        market_key: String,
        trade_id: Option<i64>,
        phase: &str,
        status: &str,
        details: Value,
    ) {
        let db_path = self.db_path.clone();
        let run_id = self.run_id.clone();
        let phase = phase.to_owned();
        let status = status.to_owned();
        tokio::spawn(async move {
            let _ = record_event(db_path, run_id, market_key, trade_id, phase, status, details)
                .await;
        });
    }

    fn entry_price_floor_passes(&self, position: &Position) -> bool {
        if position.trade_mode == TradeMode::Standard {
            return true;
        }
        self.books
            .get("polymarket", &position.outcome)
            .filter(|book| {
                book.market_key == position.market_key
                    && book.age_seconds(epoch_seconds()) <= self.settings.max_book_age_seconds
            })
            .and_then(BookState::best_ask)
            .is_some_and(|ask| entry_price_allowed(position.trade_mode, ask.price))
    }
}

fn exit_blocked_by_fresh_empty_book(
    book: Option<&BookState>,
    market_key: &str,
    now: f64,
    max_book_age_seconds: f64,
) -> bool {
    book.is_some_and(|b| {
        b.market_key == market_key
            && b.age_seconds(now) <= max_book_age_seconds
            && b.best_bid().is_none()
    })
}

fn presign_key(side: &str, token_id: &str, price: &str, size: f64) -> String {
    format!(
        "{}|{}|{}|{size:.6}",
        side.to_ascii_uppercase(),
        token_id,
        price
    )
}

#[cfg(test)]
mod journal_tests {
    use super::*;

    #[test]
    fn hold_to_settlement_applies_strict_twenty_cent_entry_floor() {
        assert!(entry_price_allowed(TradeMode::Standard, 0.01));
        assert!(!entry_price_allowed(TradeMode::HoldToSettlement, 0.19));
        assert!(entry_price_allowed(TradeMode::HoldToSettlement, 0.20));
        assert!(!entry_price_allowed(TradeMode::HoldToSettlement, f64::NAN));
    }

    #[test]
    fn old_position_json_defaults_to_standard_mode() {
        let mut old_position = json!({
            "trade_id":1,"run_id":"old","market_key":"m","condition_id":"c",
            "market_start":0.0,"market_end":60.0,"up_token":"u","down_token":"d",
            "outcome":"UP","token_id":"u","signal":"old","features":{},
            "requested_shares":5.0,"entry_intent_id":null,"entry_order_id":null,
            "entry_order_state":"FILLED","entry_order_price":null,"entry_order_created":null,
            "entry_order_ack_epoch":null,"entry_filled":5.0,"entry_cost":1.0,"entry_fee":0.0,
            "entry_fill_epoch":null,"exit_intent_id":null,"exit_order_id":null,
            "exit_order_state":"NONE","exit_order_created":null,"exit_order_price":null,
            "exit_requested_shares":0.0,"exit_filled":0.0,"exit_value":0.0,"exit_fee":0.0,
            "exit_current_order_filled":0.0,"exit_current_order_value":0.0,"last_exit_attempt_epoch":0.0,
            "exit_triggered":false,"exit_reason":null,"max_hold_due_epoch":null,
            "last_cancel_epoch":0.0,"status":"OPEN","closed_at":null,
            "settlement_winner":null,"settlement_payout":0.0,"net_pnl":null
        });
        old_position.as_object_mut().unwrap().remove("trade_mode");
        let parsed: Position = serde_json::from_value(old_position).unwrap();
        assert_eq!(parsed.trade_mode, TradeMode::Standard);
    }

    #[tokio::test]
    async fn pending_post_and_position_are_committed_together() {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "pair-order-journal-{}-{stamp}.sqlite",
            std::process::id()
        ));
        initialize_store(path.clone()).await.unwrap();
        let journal = OrderJournal::open(path.clone()).await.unwrap();
        let position = legacy_position(
            0,
            "ENTRY_PREPARING",
            &json!({
                "trading_mode":"live","market_key":"sample-market","decision_epoch":100.0,
                "resolution_market":{"condition_id":"cond","up_token":"1","down_token":"2"},
                "legs":[{"outcome":"UP","token_id":"1"}]
            }),
        )
        .unwrap();
        let mut position = create_position(&journal, position).await.unwrap();
        let id = position.trade_id;
        position.status = "ENTRY_POSTING".into();
        position.entry_order_state = "POSTING".into();
        position.entry_intent_id = Some("intent-1".into());
        record_intent(
            &journal,
            &position,
            "intent-1".into(),
            "ENTRY",
            "BUY",
            "GTC",
            5.0,
            "0.41",
        )
        .await
        .unwrap();

        // Reusing an intent ID must roll back the companion position update.
        position.status = "SHOULD_NOT_PERSIST".into();
        assert!(
            record_intent(
                &journal,
                &position,
                "intent-1".into(),
                "ENTRY",
                "BUY",
                "GTC",
                5.0,
                "0.41"
            )
            .await
            .is_err()
        );
        journal.write(move |db| {
            let persisted: (String, String) = db.query_row(
                "SELECT p.status,i.state FROM rust_live_positions p JOIN live_order_intents i ON i.trade_id=p.trade_id WHERE p.trade_id=?1",
                [id], |row| Ok((row.get(0)?,row.get(1)?))
            ).map_err(|error|error.to_string())?;
            assert_eq!(persisted, ("ENTRY_POSTING".into(), "POSTING".into()));
            Ok(())
        }).await.unwrap();
        drop(journal);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn terminal_status_recognizes_market_resolved_and_expired_orders() {
        assert!(is_zero_fill_terminal("canceled"));
        assert!(is_zero_fill_terminal("cancelled"));
        assert!(is_zero_fill_terminal("canceled_market_resolved"));
        assert!(is_zero_fill_terminal("expired"));
        assert!(is_zero_fill_terminal("rejected"));
        assert!(!is_zero_fill_terminal("live"));
        assert!(!is_zero_fill_terminal("matched"));

        assert!(order_terminal("canceled_market_resolved", 0.0, 0.0, 5.0));
        assert!(order_terminal("expired", 0.0, 0.0, 5.0));
        assert!(!order_terminal("live", 0.0, 0.0, 5.0));
        assert!(order_terminal("matched", 5.0, 5.0, 5.0));
    }

    #[test]
    fn detects_order_not_found_errors() {
        assert!(is_order_not_found_error(&json!({
            "error": {"status": 404, "message": "Unable to find requested resource"}
        })));
        assert!(is_order_not_found_error(&json!({
            "error": {"status": 400, "message": "order can't be found - already canceled or matched"}
        })));
        assert!(!is_order_not_found_error(&json!({
            "error": {"status": 500, "message": "internal server error"}
        })));
    }

    #[test]
    fn exit_book_gate_only_blocks_on_fresh_same_market_empty_bid() {
        use crate::market_data::{BookPayload, BookUpdate, Level};

        let make_book = |market_key: &str, received_epoch: f64, bids: Vec<Level>| {
            let mut cache = BookCache::default();
            cache.apply(BookUpdate {
                venue: "polymarket",
                market_key: market_key.to_owned(),
                outcome: "DOWN",
                token_id: "tok".to_owned(),
                received_epoch,
                source_epoch: None,
                payload: BookPayload::Snapshot {
                    bids,
                    asks: vec![Level {
                        price: 0.35,
                        size: 10.0,
                    }],
                },
            });
            cache.get("polymarket", "DOWN").cloned().unwrap()
        };

        // Missing book must NOT block exit
        assert!(!exit_blocked_by_fresh_empty_book(None, "m1", 100.0, 2.0));

        // Stale empty book (> 2.0s) must NOT block exit
        let stale_empty = make_book("m1", 97.0, vec![]);
        assert!(!exit_blocked_by_fresh_empty_book(
            Some(&stale_empty),
            "m1",
            100.0,
            2.0
        ));

        // Different market empty book must NOT block exit
        let other_market_empty = make_book("m2", 99.5, vec![]);
        assert!(!exit_blocked_by_fresh_empty_book(
            Some(&other_market_empty),
            "m1",
            100.0,
            2.0
        ));

        // Fresh same-market book with a bid must NOT block exit
        let fresh_with_bid = make_book(
            "m1",
            99.5,
            vec![Level {
                price: 0.30,
                size: 10.0,
            }],
        );
        assert!(!exit_blocked_by_fresh_empty_book(
            Some(&fresh_with_bid),
            "m1",
            100.0,
            2.0
        ));

        // Fresh same-market book with NO bids DOES defer exit
        let fresh_empty = make_book("m1", 99.5, vec![]);
        assert!(exit_blocked_by_fresh_empty_book(
            Some(&fresh_empty),
            "m1",
            100.0,
            2.0
        ));
    }

    #[test]
    fn sellable_shares_lot2_filters_sub_cent_dust_residuals() {
        assert_eq!(sellable_shares_lot2(4.998462), 4.99);
        assert_eq!(sellable_shares_lot2(5.0), 5.0);
        assert_eq!(sellable_shares_lot2(0.01), 0.01);
        assert_eq!(sellable_shares_lot2(0.009999), 0.0);
        assert_eq!(sellable_shares_lot2(0.008462), 0.0);
        assert_eq!(sellable_shares_lot2(0.0), 0.0);
        assert_eq!(sellable_shares_lot2(-1.0), 0.0);
        assert_eq!(sellable_shares_lot2(f64::NAN), 0.0);
    }
}
