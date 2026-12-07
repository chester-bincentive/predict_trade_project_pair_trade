#![recursion_limit = "256"]
mod book_state;
mod feature_engine;
mod live_ledger;
mod market_data;
mod runtime;
mod strategy;

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use alloy::signers::Signer as _;
use alloy::signers::local::PrivateKeySigner;
use base64::Engine as _;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use futures_util::StreamExt as _;
use hmac::{Hmac, Mac};
use live_ledger::LiveLedger;
use polymarket_client_sdk_v2::POLYGON;
use polymarket_client_sdk_v2::auth::Normal;
use polymarket_client_sdk_v2::auth::state::Authenticated;
use polymarket_client_sdk_v2::clob::types::request::{BalanceAllowanceRequest, OrdersRequest};
use polymarket_client_sdk_v2::clob::types::{
    Amount, AssetType, OrderStatusType, OrderType, Side, SignatureType, SignedOrder, TickSize,
};
use polymarket_client_sdk_v2::clob::ws::Client as WsClient;
use polymarket_client_sdk_v2::clob::ws::WsMessage;
use polymarket_client_sdk_v2::clob::ws::types::response::{OrderMessageType, TradeMessageStatus};
use polymarket_client_sdk_v2::clob::{Client, Config};
use polymarket_client_sdk_v2::error::Status;
use polymarket_client_sdk_v2::types::{Address, B256, Decimal, U256};
use secrecy::ExposeSecret as _;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Duration, sleep, timeout};

type AuthenticatedClient = Client<Authenticated<Normal>>;
const MARKET_METADATA_TTL_SECONDS: f64 = 900.0;

struct PreparedOrder {
    signed: SignedOrder,
    expires_epoch: Option<f64>,
    side: String,
    price: Option<String>,
    size: String,
    order_type: String,
}

pub(crate) struct Engine {
    client: AuthenticatedClient,
    ws_client: polymarket_client_sdk_v2::clob::ws::Client<Authenticated<Normal>>,
    http_client: reqwest::Client,
    endpoint: String,
    signer: PrivateKeySigner,
    prepared: Mutex<HashMap<String, PreparedOrder>>,
    next_handle: AtomicU64,
    wallet: String,
    wallet_type: String,
    ledger: Option<LiveLedger>,
    tick_size_cache: Mutex<HashMap<String, (Decimal, f64)>>,
}

fn is_definitive_http_rejection(status: Option<u16>, message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    if lower.contains("duplicate") || lower.contains("already exists") {
        return false;
    }
    status.is_some_and(|code| (400..500).contains(&code) && !matches!(code, 408 | 409 | 425 | 429))
}

fn order_status_string(status: &OrderStatusType) -> String {
    match status {
        OrderStatusType::Live => "live".to_owned(),
        OrderStatusType::Matched => "matched".to_owned(),
        OrderStatusType::Canceled => "canceled".to_owned(),
        OrderStatusType::Delayed => "delayed".to_owned(),
        OrderStatusType::Unmatched => "unmatched".to_owned(),
        OrderStatusType::Unknown(raw) => raw.trim().to_ascii_lowercase(),
        other => other.to_string().trim().to_ascii_lowercase(),
    }
}

fn build_l2_signature(
    secret: &str,
    timestamp: i64,
    method: &str,
    path: &str,
    body: &str,
) -> Result<String, String> {
    let decoded_secret = URL_SAFE
        .decode(secret)
        .or_else(|_| URL_SAFE_NO_PAD.decode(secret))
        .map_err(|error| format!("invalid L2 API secret encoding: {error}"))?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&decoded_secret)
        .map_err(|error| format!("invalid L2 HMAC key: {error}"))?;
    let message = format!("{timestamp}{method}{path}{body}");
    mac.update(message.as_bytes());
    Ok(URL_SAFE.encode(mac.finalize().into_bytes()))
}

fn value_as_string(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(num)) => num.to_string(),
        _ => String::new(),
    }
}

fn normalize_raw_trade_status(raw: &str) -> String {
    let upper = raw.trim().to_ascii_uppercase();
    upper
        .strip_prefix("TRADE_STATUS_")
        .unwrap_or(&upper)
        .to_owned()
}

fn normalize_raw_timestamp(value: Option<&Value>) -> Value {
    let Some(value) = value else {
        return Value::Null;
    };
    if let Some(num) = value.as_i64() {
        return json!(num);
    }
    if let Some(num) = value.as_f64() {
        return json!(num);
    }
    if let Some(text) = value.as_str() {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Value::Null;
        }
        if let Ok(parsed) = trimmed.parse::<i64>() {
            return json!(parsed);
        }
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
            return json!(dt.timestamp());
        }
        return json!(trimmed);
    }
    Value::Null
}

fn normalize_raw_trade_row(trade: &Value) -> Value {
    let makers: Vec<Value> = trade
        .get("maker_orders")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|maker| {
                    json!({
                        "order_id": value_as_string(maker.get("order_id")),
                        "asset_id": value_as_string(maker.get("asset_id")),
                        "matched_amount": value_as_string(maker.get("matched_amount")),
                        "price": value_as_string(maker.get("price")),
                        "side": value_as_string(maker.get("side")).to_ascii_uppercase(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let status = trade
        .get("status")
        .and_then(Value::as_str)
        .map(normalize_raw_trade_status)
        .unwrap_or_else(|| "UNKNOWN".to_owned());
    json!({
        "id": value_as_string(trade.get("id")),
        "taker_order_id": value_as_string(trade.get("taker_order_id")),
        "market": value_as_string(trade.get("market")),
        "asset_id": value_as_string(trade.get("asset_id")),
        "side": value_as_string(trade.get("side")).to_ascii_uppercase(),
        "size": value_as_string(trade.get("size")),
        "price": value_as_string(trade.get("price")),
        "status": status,
        "match_time": normalize_raw_timestamp(
            trade.get("match_time").or_else(|| trade.get("matchtime"))
        ),
        "last_update": normalize_raw_timestamp(trade.get("last_update")),
        "maker_orders": makers,
    })
}

fn parse_raw_trades_page(body: &Value) -> (Vec<Value>, Option<String>) {
    let raw_rows = if let Some(items) = body.get("data").and_then(Value::as_array) {
        items.as_slice()
    } else if let Some(items) = body.as_array() {
        items.as_slice()
    } else {
        &[]
    };
    let rows = raw_rows.iter().map(normalize_raw_trade_row).collect();
    let next_cursor = body
        .get("next_cursor")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|cursor| !cursor.is_empty() && *cursor != "LTE=")
        .map(str::to_owned);
    (rows, next_cursor)
}

fn ws_trade_status_string(status: &TradeMessageStatus) -> String {
    match status {
        TradeMessageStatus::Matched => "MATCHED".to_owned(),
        TradeMessageStatus::Mined => "MINED".to_owned(),
        TradeMessageStatus::Confirmed => "CONFIRMED".to_owned(),
        TradeMessageStatus::Retrying => "RETRYING".to_owned(),
        TradeMessageStatus::Failed => "FAILED".to_owned(),
        TradeMessageStatus::Unknown(raw) => raw.trim().to_ascii_uppercase(),
        other => format!("{other:?}").to_ascii_uppercase(),
    }
}

fn ws_order_msg_type_string(msg_type: &OrderMessageType) -> String {
    match msg_type {
        OrderMessageType::Placement => "placement".to_owned(),
        OrderMessageType::Update => "update".to_owned(),
        OrderMessageType::Cancellation => "cancellation".to_owned(),
        OrderMessageType::Unknown(raw) => raw.trim().to_ascii_lowercase(),
        other => format!("{other:?}").to_ascii_lowercase(),
    }
}

fn fail(message: impl Into<String>, status: Option<u16>, kind: &str) -> Value {
    let message = message.into();
    let definitive = is_definitive_http_rejection(status, &message);
    json!({
        "ok": false,
        "error": {
            "message": message,
            "status": status,
            "kind": kind,
            "definitive_rejection": definitive,
        }
    })
}

fn sdk_error(error: &polymarket_client_sdk_v2::error::Error) -> Value {
    let status_details = error.downcast_ref::<Status>();
    let status = status_details.map(|details| details.status_code.as_u16());
    let message = status_details
        .map(|details| details.message.clone())
        .unwrap_or_else(|| error.to_string());
    let fak_no_fill = message
        .to_ascii_lowercase()
        .contains("no orders found to match with fak order");
    let mut failure = fail(message, status, &format!("{:?}", error.kind()));
    if fak_no_fill {
        failure["error"]["code"] = json!("fak_not_filled");
    }
    failure
}

/// Matches official Python SDK `polymarket._internal.protocol.is_v2_position_id`:
/// protocol V2 position IDs have reserved bits [40..104) all zero and must use
/// `OrderBuilder::position_id` (Exchange V3 / EIP-712 version "3") rather than
/// `OrderBuilder::token_id` (Exchange V2 / version "2").
fn is_v2_position_id(asset_id: U256) -> bool {
    let reserved_mask: U256 = U256::from(u64::MAX) << 40usize;
    (asset_id & reserved_mask).is_zero()
}

fn decimal_string(value: &Value, key: &str) -> Result<String, String> {
    let raw = value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing string field: {key}"))?;
    let parsed = Decimal::from_str(raw).map_err(|_| format!("invalid decimal field: {key}"))?;
    if parsed.is_sign_negative() {
        return Err(format!("negative decimal field: {key}"));
    }
    Ok(parsed.normalize().to_string())
}

fn signed_diagnostics(order: &SignedOrder, side: &str, order_type: &str) -> Value {
    let (maker, taker) = match &order.payload {
        polymarket_client_sdk_v2::clob::types::OrderPayload::V1(payload) => (
            payload.order.makerAmount.to_string(),
            payload.order.takerAmount.to_string(),
        ),
        polymarket_client_sdk_v2::clob::types::OrderPayload::V2(payload)
        | polymarket_client_sdk_v2::clob::types::OrderPayload::V3(payload) => (
            payload.order.makerAmount.to_string(),
            payload.order.takerAmount.to_string(),
        ),
        _ => (String::new(), String::new()),
    };
    let share_amount = if side == "SELL" { &maker } else { &taker };
    let maker_decimal = Decimal::from_str(&maker).unwrap_or(Decimal::ZERO);
    let taker_decimal = Decimal::from_str(&taker).unwrap_or(Decimal::ZERO);
    let share_decimal =
        Decimal::from_str(share_amount).unwrap_or(Decimal::ZERO) / Decimal::from(1_000_000u64);
    let order_price = if maker_decimal.is_zero() || taker_decimal.is_zero() {
        None
    } else if side == "SELL" {
        Some((taker_decimal / maker_decimal).normalize().to_string())
    } else {
        Some((maker_decimal / taker_decimal).normalize().to_string())
    };
    json!({
        "sdk_signed_maker_amount": maker,
        "sdk_signed_taker_amount": taker,
        "sdk_signed_share_qty": share_decimal.normalize().to_string(),
        "sdk_order_price": order_price,
        "sdk_signed_order_type": order_type,
        "sdk_order_price_source": "signed_order_amount_ratio",
        "sdk_post_only": order.post_only.unwrap_or(false),
    })
}

impl Engine {
    async fn remember_prepared(
        &self,
        signed: SignedOrder,
        side: &str,
        price: Option<String>,
        size: String,
        order_type: &str,
        expires_epoch: Option<f64>,
    ) -> (String, Value) {
        let handle = format!(
            "{}-{}",
            std::process::id(),
            self.next_handle.fetch_add(1, Ordering::Relaxed)
        );
        let diagnostics = signed_diagnostics(&signed, side, order_type);
        let now = epoch_seconds();
        let mut prepared = self.prepared.lock().await;
        prepared.retain(|_, pending| pending.expires_epoch.is_none_or(|deadline| deadline > now));
        prepared.insert(
            handle.clone(),
            PreparedOrder {
                signed,
                expires_epoch,
                side: side.to_owned(),
                price,
                size,
                order_type: order_type.to_owned(),
            },
        );
        (handle, diagnostics)
    }

    pub(crate) async fn prepare_limit(&self, request: &Value) -> Result<Value, Value> {
        let token_raw = request
            .get("token_id")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: token_id", None, "Validation"))?;
        let token_id =
            U256::from_str(token_raw).map_err(|_| fail("invalid token_id", None, "Validation"))?;
        let side_raw = request
            .get("side")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: side", None, "Validation"))?;
        let side = match side_raw.to_ascii_uppercase().as_str() {
            "BUY" => Side::Buy,
            "SELL" => Side::Sell,
            _ => return Err(fail("side must be BUY or SELL", None, "Validation")),
        };
        let price_text =
            decimal_string(request, "price").map_err(|error| fail(error, None, "Validation"))?;
        let size_text =
            decimal_string(request, "size").map_err(|error| fail(error, None, "Validation"))?;
        let price = Decimal::from_str(&price_text)
            .map_err(|_| fail("invalid price", None, "Validation"))?;
        let size =
            Decimal::from_str(&size_text).map_err(|_| fail("invalid size", None, "Validation"))?;
        let order_type_raw = request
            .get("order_type")
            .and_then(Value::as_str)
            .unwrap_or("GTC")
            .to_ascii_uppercase();
        let order_type = match order_type_raw.as_str() {
            "GTC" => OrderType::GTC,
            "GTD" => OrderType::GTD,
            "FAK" => OrderType::FAK,
            "FOK" => OrderType::FOK,
            _ => return Err(fail("unsupported order_type", None, "Validation")),
        };

        let tick_size = self.cached_tick_size(token_id).await?;
        if let Some(expected_tick) = request.get("tick_size").and_then(Value::as_str) {
            let expected = Decimal::from_str(expected_tick)
                .map_err(|_| fail("invalid tick_size", None, "Validation"))?;
            if expected != tick_size {
                return Err(fail(
                    format!(
                        "tick_size changed or metadata is stale: expected {expected}, CLOB reports {tick_size}"
                    ),
                    None,
                    "Validation",
                ));
            }
        }
        if price % tick_size != Decimal::ZERO {
            return Err(fail(
                format!("price {price} is not aligned to cached CLOB tick {tick_size}"),
                None,
                "Validation",
            ));
        }

        let post_only = request
            .get("post_only")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let limit_builder = self.client.limit_order();
        let limit_builder = if is_v2_position_id(token_id) {
            limit_builder.position_id(token_id)
        } else {
            limit_builder.token_id(token_id)
        };
        let signable = limit_builder
            .side(side)
            .price(price)
            .size(size)
            .order_type(order_type.clone())
            .post_only(post_only)
            .build()
            .await
            .map_err(|error| sdk_error(&error))?;
        let signed = self
            .client
            .sign(&self.signer, signable)
            .await
            .map_err(|error| sdk_error(&error))?;

        let side_name = side.to_string().to_ascii_uppercase();
        let order_type_name = order_type.to_string().to_ascii_uppercase();
        let expires_epoch = prepared_handle_expiry(request, 2.0);
        let (handle, diagnostics) = self
            .remember_prepared(
                signed,
                &side_name,
                Some(price_text.clone()),
                size_text.clone(),
                &order_type_name,
                expires_epoch,
            )
            .await;
        Ok(json!({
            "handle": handle,
            "side": side_name,
            "price": price_text,
            "size": size_text,
            "order_type": order_type_name,
            "post_only": post_only,
            "signed_details": diagnostics,
        }))
    }

    async fn prepare_market_buy(&self, request: &Value) -> Result<Value, Value> {
        let token_raw = request
            .get("token_id")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: token_id", None, "Validation"))?;
        let token_id =
            U256::from_str(token_raw).map_err(|_| fail("invalid token_id", None, "Validation"))?;
        let amount_text = decimal_string(request, "amount_usdc")
            .map_err(|error| fail(error, None, "Validation"))?;
        let amount_decimal = Decimal::from_str(&amount_text)
            .map_err(|_| fail("invalid amount_usdc", None, "Validation"))?;
        let price_text = decimal_string(request, "max_price")
            .map_err(|error| fail(error, None, "Validation"))?;
        let max_price = Decimal::from_str(&price_text)
            .map_err(|_| fail("invalid max_price", None, "Validation"))?;

        if max_price <= Decimal::ZERO || max_price >= Decimal::ONE {
            return Err(fail(
                "max_price must be between zero and one",
                None,
                "Validation",
            ));
        }
        let actual_tick = self.cached_tick_size(token_id).await?;
        if let Some(expected_tick) = request.get("tick_size").and_then(Value::as_str) {
            let expected = Decimal::from_str(expected_tick)
                .map_err(|_| fail("invalid tick_size", None, "Validation"))?;
            if expected != actual_tick || max_price % actual_tick != Decimal::ZERO {
                return Err(fail(
                    format!(
                        "tick_size mismatch or max_price is not aligned to CLOB tick {actual_tick}"
                    ),
                    None,
                    "Validation",
                ));
            }
        } else if max_price % actual_tick != Decimal::ZERO {
            return Err(fail(
                format!("max_price is not aligned to cached CLOB tick {actual_tick}"),
                None,
                "Validation",
            ));
        }

        let amount = Amount::usdc(amount_decimal).map_err(|error| sdk_error(&error))?;
        let market_builder = self.client.market_order();
        let market_builder = if is_v2_position_id(token_id) {
            market_builder.position_id(token_id)
        } else {
            market_builder.token_id(token_id)
        };
        let signable = market_builder
            .side(Side::Buy)
            .amount(amount)
            .price(max_price)
            .order_type(OrderType::FAK)
            .build()
            .await
            .map_err(|error| sdk_error(&error))?;
        let signed = self
            .client
            .sign(&self.signer, signable)
            .await
            .map_err(|error| sdk_error(&error))?;
        let expires_epoch = prepared_handle_expiry(request, 2.0);
        let (handle, diagnostics) = self
            .remember_prepared(
                signed,
                "BUY",
                Some(price_text.clone()),
                amount_text.clone(),
                "FAK",
                expires_epoch,
            )
            .await;
        Ok(json!({
            "handle": handle,
            "side": "BUY",
            "price": price_text,
            "amount_usdc": amount_text,
            "order_type": "FAK",
            "post_only": false,
            "signed_details": diagnostics,
        }))
    }

    pub(crate) async fn post_prepared(&self, request: &Value) -> Result<Value, Value> {
        let handle = request
            .get("handle")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: handle", None, "Validation"))?;
        let prepared = self.prepared.lock().await.remove(handle).ok_or_else(|| {
            fail(
                "prepared order handle not found or already consumed",
                None,
                "Validation",
            )
        })?;
        if prepared
            .expires_epoch
            .is_some_and(|deadline| deadline <= epoch_seconds())
        {
            return Err(fail(
                "prepared order expired before POST",
                None,
                "Validation",
            ));
        }
        let post_started_epoch_ns = epoch_nanoseconds();
        let post_started = Instant::now();
        let response = match self.client.post_order(prepared.signed).await {
            Ok(response) => response,
            Err(error) => {
                let mut failure = sdk_error(&error);
                if let Some(details) = failure.get_mut("error").and_then(Value::as_object_mut) {
                    details.insert(
                        "sdk_post_order_ms".to_owned(),
                        json!(post_started.elapsed().as_secs_f64() * 1000.0),
                    );
                    details.insert(
                        "sdk_post_started_epoch_ns".to_owned(),
                        json!(post_started_epoch_ns),
                    );
                    details.insert(
                        "sdk_post_completed_epoch_ns".to_owned(),
                        json!(epoch_nanoseconds()),
                    );
                }
                return Err(failure);
            }
        };
        let sdk_post_order_ms = post_started.elapsed().as_secs_f64() * 1000.0;
        let post_completed_epoch_ns = epoch_nanoseconds();
        Ok(json!({
            "success": response.success,
            "order_id": response.order_id,
            "status": order_status_string(&response.status),
            "making_amount": response.making_amount.to_string(),
            "taking_amount": response.taking_amount.to_string(),
            "trade_ids": response.trade_ids,
            "transactions_hashes": response.transaction_hashes.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "message": response.error_msg,
            "sdk_post_order_ms": sdk_post_order_ms,
            "sdk_post_started_epoch_ns": post_started_epoch_ns,
            "sdk_post_completed_epoch_ns": post_completed_epoch_ns,
            "prepared_side": prepared.side,
            "prepared_price": prepared.price,
            "prepared_size": prepared.size,
            "prepared_order_type": prepared.order_type,
        }))
    }

    pub(crate) async fn cancel_order(&self, request: &Value) -> Result<Value, Value> {
        let order_id = request
            .get("order_id")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: order_id", None, "Validation"))?;
        let response = self
            .client
            .cancel_order(order_id)
            .await
            .map_err(|error| sdk_error(&error))?;
        Ok(json!({
            "canceled": response.canceled,
            "not_canceled": response.not_canceled,
        }))
    }

    pub(crate) async fn get_order(&self, request: &Value) -> Result<Value, Value> {
        let order_id = request
            .get("order_id")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: order_id", None, "Validation"))?;
        let order = self
            .client
            .order(order_id)
            .await
            .map_err(|error| sdk_error(&error))?;
        Ok(json!({
            "id": order.id, "status": order_status_string(&order.status),
            "market": order.market.to_string(), "asset_id": order.asset_id.to_string(),
            "side": order.side.to_string(), "original_size": order.original_size.to_string(),
            "size_matched": order.size_matched.to_string(), "price": order.price.to_string(),
            "created_at": order.created_at.timestamp(), "expiration": order.expiration.timestamp(),
            "order_type": order.order_type.to_string(),
        }))
    }

    pub(crate) async fn list_open_orders(&self, request: &Value) -> Result<Value, Value> {
        let query = if let Some(id) = request.get("order_id").and_then(Value::as_str) {
            OrdersRequest::builder().order_id(id.to_owned()).build()
        } else {
            let market = request
                .get("condition_id")
                .and_then(Value::as_str)
                .map(B256::from_str)
                .transpose()
                .map_err(|_| fail("invalid condition_id", None, "Validation"))?;
            let asset_id = request
                .get("asset_id")
                .and_then(Value::as_str)
                .map(U256::from_str)
                .transpose()
                .map_err(|_| fail("invalid asset_id", None, "Validation"))?;
            match (market, asset_id) {
                (Some(market), Some(asset_id)) => OrdersRequest::builder()
                    .market(market)
                    .asset_id(asset_id)
                    .build(),
                (Some(market), None) => OrdersRequest::builder().market(market).build(),
                (None, Some(asset_id)) => OrdersRequest::builder().asset_id(asset_id).build(),
                (None, None) => OrdersRequest::default(),
            }
        };
        let mut cursor: Option<String> = None;
        let mut rows = Vec::new();
        for _ in 0..50 {
            let page = self
                .client
                .orders(&query, cursor)
                .await
                .map_err(|error| sdk_error(&error))?;
            for order in page.data {
                rows.push(json!({
                    "id": order.id, "status": order_status_string(&order.status),
                    "market": order.market.to_string(), "asset_id": order.asset_id.to_string(),
                    "side": order.side.to_string(), "original_size": order.original_size.to_string(),
                    "size_matched": order.size_matched.to_string(), "price": order.price.to_string(),
                    "created_at": order.created_at.timestamp(), "expiration": order.expiration.timestamp(),
                    "order_type": order.order_type.to_string(),
                }));
            }
            if page.next_cursor == "LTE=" || page.next_cursor.is_empty() {
                break;
            }
            cursor = Some(page.next_cursor);
        }
        Ok(json!({"orders": rows}))
    }

    pub(crate) async fn list_account_trades(&self, request: &Value) -> Result<Value, Value> {
        let market_filter = if let Some(condition) = request.get("condition_id").and_then(Value::as_str)
        {
            let market = B256::from_str(condition)
                .map_err(|_| fail("invalid condition_id", None, "Validation"))?;
            Some(market.to_string())
        } else {
            None
        };
        // Query /data/trades directly with L2 auth headers and parse as untyped JSON.
        // polymarket_client_sdk_v2 0.9.1 fails deserialization whenever CLOB V2 returns
        // `"fee_rate_bps": ""` (empty string) on TradeResponse / MakerOrder.
        let creds = self.client.credentials();
        let address = self.client.address().to_checksum(None);
        let api_key = creds.key().to_string();
        let passphrase = creds.passphrase().expose_secret().to_owned();
        let secret = creds.secret().expose_secret().to_owned();
        let path = "/data/trades";
        let url = format!("{}{path}", self.endpoint);

        let mut cursor: Option<String> = None;
        let mut rows = Vec::new();
        for _ in 0..50 {
            let mut query_params: Vec<(&str, String)> = Vec::new();
            if let Some(ref market) = market_filter {
                query_params.push(("market", market.clone()));
            }
            if let Some(ref next_cursor) = cursor {
                query_params.push(("next_cursor", next_cursor.clone()));
            }
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_secs() as i64)
                .unwrap_or(0);
            let signature = build_l2_signature(&secret, timestamp, "GET", path, "")
                .map_err(|error| fail(error, None, "Auth"))?;
            let response = self
                .http_client
                .get(&url)
                .query(&query_params)
                .header("POLY_ADDRESS", &address)
                .header("POLY_API_KEY", &api_key)
                .header("POLY_PASSPHRASE", &passphrase)
                .header("POLY_SIGNATURE", &signature)
                .header("POLY_TIMESTAMP", timestamp.to_string())
                .send()
                .await
                .map_err(|error| fail(format!("trades HTTP error: {error}"), None, "Transport"))?;
            let status = response.status();
            let text = response
                .text()
                .await
                .map_err(|error| fail(format!("trades body read error: {error}"), None, "Transport"))?;
            if !status.is_success() {
                return Err(fail(
                    format!("HTTP {}: {}", status.as_u16(), text.trim()),
                    Some(status.as_u16()),
                    "Status",
                ));
            }
            let body: Value = serde_json::from_str(&text)
                .map_err(|error| fail(format!("trades JSON parse error: {error}"), None, "Parse"))?;
            let (mut page_rows, next_cursor) = parse_raw_trades_page(&body);
            rows.append(&mut page_rows);
            match next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        Ok(json!({"trades": rows}))
    }

    pub(crate) async fn get_balance_allowance(&self) -> Result<Value, Value> {
        let request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Collateral)
            .build();
        let response = self
            .client
            .balance_allowance(request)
            .await
            .map_err(|error| sdk_error(&error))?;
        Ok(json!({"balance": response.balance.to_string(), "allowances": response.allowances}))
    }

    pub(crate) async fn get_market(&self, request: &Value) -> Result<Value, Value> {
        let condition = request
            .get("condition_id")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("missing string field: condition_id", None, "Validation"))?;
        // Fetch app-facing market data and the SDK's combined CLOB metadata
        // concurrently. clob_market_info primes the SDK tick-size, neg-risk,
        // and fee caches so order build/sign does not make hidden first-use
        // HTTP requests after the market is discovered.
        let (market_result, clob_info_result) = tokio::join!(
            self.client.market(condition),
            self.client.clob_market_info(condition),
        );
        let market = market_result.map_err(|error| sdk_error(&error))?;
        let clob_info = clob_info_result.map_err(|error| sdk_error(&error))?;
        let tick = clob_info.min_tick_size.as_decimal();
        let expires = epoch_seconds() + MARKET_METADATA_TTL_SECONDS;
        let mut tick_cache = self.tick_size_cache.lock().await;
        for token in clob_info.tokens.iter().flatten() {
            tick_cache.insert(token.token_id.to_string(), (tick, expires));
        }
        drop(tick_cache);
        let tokens: Vec<Value> = market
            .tokens
            .iter()
            .map(|token| {
                json!({
                    "token_id": token.token_id.to_string(), "outcome": token.outcome,
                })
            })
            .collect();
        Ok(json!({
            "condition_id": market.condition_id.map(|id| id.to_string()),
            "minimum_tick_size": tick.to_string(),
            "minimum_order_size": clob_info.min_order_size.to_string(),
            "neg_risk": clob_info.neg_risk, "accepting_orders": market.accepting_orders,
            "tokens": tokens,
        }))
    }

    pub(crate) async fn update_tick_size(&self, token_ids: &[String], new_tick: &str) {
        let Ok(tick_decimal) = Decimal::from_str(new_tick) else {
            return;
        };
        let expires = epoch_seconds() + MARKET_METADATA_TTL_SECONDS;
        let mut tick_cache = self.tick_size_cache.lock().await;
        for token_raw in token_ids {
            tick_cache.insert(token_raw.clone(), (tick_decimal, expires));
            if let (Ok(token_id), Ok(tick_enum)) =
                (U256::from_str(token_raw), TickSize::try_from(tick_decimal))
            {
                self.client.set_tick_size(token_id, tick_enum);
            }
        }
    }

    async fn cached_tick_size(&self, token_id: U256) -> Result<Decimal, Value> {
        let cache_key = token_id.to_string();
        self.tick_size_cache
            .lock()
            .await
            .get(&cache_key)
            .copied()
            .filter(|(_, expires)| *expires > epoch_seconds())
            .map(|(tick, _)| tick)
            .ok_or_else(|| {
                fail(
                    "CLOB market metadata is not prewarmed for token; fetch market metadata before preparing orders",
                    None,
                    "MetadataNotWarmed",
                )
            })
    }
}

fn prepared_handle_expiry(request: &Value, default_ttl_seconds: f64) -> Option<f64> {
    if let Some(expiry) = request.get("handle_expires_epoch").and_then(Value::as_f64) {
        return Some(expiry);
    }
    if let Some(ttl) = request.get("handle_ttl_seconds").and_then(Value::as_f64) {
        return Some(epoch_seconds() + ttl.clamp(0.05, 30.0));
    }
    request
        .get("expires_epoch")
        .and_then(Value::as_f64)
        .or(Some(epoch_seconds() + default_ttl_seconds))
}

fn epoch_seconds() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or_default()
}

fn epoch_nanoseconds() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default()
}

fn signature_for_wallet(wallet_type: &str) -> Result<SignatureType, String> {
    match wallet_type.to_ascii_uppercase().as_str() {
        "EOA" => Ok(SignatureType::Eoa),
        "POLY_PROXY" => Ok(SignatureType::Proxy),
        "GNOSIS_SAFE" => Ok(SignatureType::GnosisSafe),
        "DEPOSIT_WALLET" => Ok(SignatureType::Poly1271),
        _ => Err(format!("unsupported wallet type: {wallet_type}")),
    }
}

async fn build_engine(runtime_owner: bool) -> Result<Engine, Box<dyn std::error::Error>> {
    let private_key = std::env::var("POLYMARKET_PRIVATE_KEY")?;
    let wallet_type = std::env::var("PAIR_POLYMARKET_WALLET_TYPE")?;
    let signature_type = signature_for_wallet(&wallet_type)?;
    let signer = PrivateKeySigner::from_str(&private_key)?.with_chain_id(Some(POLYGON));
    let endpoint = std::env::var("PAIR_CLOB_API_URL")
        .unwrap_or_else(|_| "https://clob-v2.polymarket.com".to_owned());
    let unauthenticated = Client::new(&endpoint, Config::default())?;
    let (client, wallet) = if signature_type == SignatureType::Eoa {
        let client = unauthenticated
            .authentication_builder(&signer)
            .signature_type(signature_type)
            .authenticate()
            .await?;
        (client, signer.address().to_string())
    } else {
        let wallet = std::env::var("POLYMARKET_WALLET_ADDRESS")?;
        let funder = Address::from_str(&wallet)?;
        let client = unauthenticated
            .authentication_builder(&signer)
            .funder(funder)
            .signature_type(signature_type)
            .authenticate()
            .await?;
        (client, funder.to_string())
    };
    let _ = client.server_time().await?;
    // Resolve and cache the protocol version before live order preparation,
    // preventing the first order build from making this request.
    let _ = client.version().await?;
    let ws_client =
        WsClient::default().authenticate(client.credentials().clone(), client.address())?;
    let ledger = if runtime_owner || std::env::var("PAIR_RUST_RUNTIME_OWNER").as_deref() == Ok("1")
    {
        let live_db_path = std::env::var("PAIR_LIVE_DB_PATH")
            .unwrap_or_else(|_| "data/live_pair_trading.sqlite3".to_owned());
        Some(
            LiveLedger::open(live_db_path)
                .await
                .map_err(std::io::Error::other)?,
        )
    } else {
        None
    };
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let normalized_endpoint = endpoint.trim_end_matches('/').to_owned();
    eprintln!(
        "RUST_CLOB_GATEWAY_READY wallet_type={} wallet={}",
        wallet_type, wallet
    );
    Ok(Engine {
        client,
        ws_client,
        http_client,
        endpoint: normalized_endpoint,
        signer,
        prepared: Mutex::new(HashMap::new()),
        next_handle: AtomicU64::new(1),
        wallet,
        wallet_type,
        ledger,
        tick_size_cache: Mutex::new(HashMap::new()),
    })
}

async fn handle_request(engine: Arc<Engine>, request: Value) -> Value {
    let request_id = request.get("id").cloned().unwrap_or(Value::Null);
    let operation = request.get("op").and_then(Value::as_str).unwrap_or("");
    let timeout_seconds = match operation {
        "post_prepared" => 35,
        "cancel_order" => 4,
        "prepare_limit" | "prepare_market_buy" => 8,
        "get_order"
        | "list_open_orders"
        | "list_account_trades"
        | "get_balance_allowance"
        | "get_market" => 7,
        "keepalive" => 3,
        _ => 2,
    };
    let outcome = timeout(Duration::from_secs(timeout_seconds), async {
        match operation {
            "hello" => Ok(json!({
                "wallet": engine.wallet,
                "wallet_type": engine.wallet_type,
                "sdk": "polymarket_client_sdk_v2",
                "live_ledger": engine.ledger.as_ref()
                    .map(|ledger| ledger.path().display().to_string()),
            })),
            "strategy_decide" => {
                let features = request
                    .get("features")
                    .cloned()
                    .ok_or_else(|| fail("missing features object", None, "Validation"))?;
                if !features.is_object() {
                    Err(fail("features must be an object", None, "Validation"))
                } else {
                    Ok(strategy::decide(&features))
                }
            }
            "keepalive" => engine
                .client
                .server_time()
                .await
                .map(|server_time| json!({"server_time": format!("{server_time:?}")}))
                .map_err(|error| sdk_error(&error)),
            "prepare_limit" => engine.prepare_limit(&request).await,
            "prepare_market_buy" => engine.prepare_market_buy(&request).await,
            "post_prepared" => engine.post_prepared(&request).await,
            "cancel_order" => engine.cancel_order(&request).await,
            "get_order" => engine.get_order(&request).await,
            "list_open_orders" => engine.list_open_orders(&request).await,
            "list_account_trades" => engine.list_account_trades(&request).await,
            "get_balance_allowance" => engine.get_balance_allowance().await,
            "get_market" => engine.get_market(&request).await,
            _ => Err(fail("unknown operation", None, "Validation")),
        }
    })
    .await
    .unwrap_or_else(|_| {
        Err(fail(
            format!("CLOB operation {operation} exceeded {timeout_seconds}s timeout"),
            None,
            "Timeout",
        ))
    });
    match outcome {
        Ok(result) => json!({"id": request_id, "ok": true, "result": result}),
        Err(error) => json!({
            "id": request_id,
            "ok": false,
            "error": error.get("error").cloned().unwrap_or(error),
        }),
    }
}

fn user_event_json(message: WsMessage) -> Option<Value> {
    let mut event = match message {
        WsMessage::Order(order) => json!({
            "type": "event", "event_type": "order", "source": "USER_WS",
            "payload": {
                "id": order.id, "market": order.market.to_string(),
                "asset_id": order.asset_id.to_string(), "side": order.side.to_string(),
                "price": order.price.to_string(),
                "message_type": order.msg_type.as_ref().map(ws_order_msg_type_string),
                "original_size": order.original_size.map(|value| value.to_string()),
                "size_matched": order.size_matched.map(|value| value.to_string()),
                "timestamp": order.timestamp,
                "status": order.status.as_ref().map(order_status_string),
                "associate_trades": order.associate_trades,
            }
        }),
        WsMessage::Trade(trade) => {
            let makers: Vec<Value> = trade
                .maker_orders
                .iter()
                .map(|maker| {
                    json!({
                        "order_id": maker.order_id, "asset_id": maker.asset_id.to_string(),
                        "matched_amount": maker.matched_amount.to_string(),
                        "price": maker.price.to_string(),
                    })
                })
                .collect();
            json!({
                "type": "event", "event_type": "trade", "source": "USER_WS",
                "payload": {
                    "id": trade.id, "market": trade.market.to_string(),
                    "asset_id": trade.asset_id.to_string(), "side": trade.side.to_string(),
                    "size": trade.size.to_string(), "price": trade.price.to_string(),
                    "status": ws_trade_status_string(&trade.status),
                    "last_update": trade.last_update, "matchtime": trade.matchtime,
                    "timestamp": trade.timestamp, "taker_order_id": trade.taker_order_id,
                    "maker_orders": makers,
                }
            })
        }
        _ => return None,
    };
    event["ws_received_at_epoch"] = json!(epoch_seconds());
    Some(event)
}

async fn run_user_stream(engine: Arc<Engine>, tx: mpsc::Sender<String>) {
    let mut retry_seconds = 1.0_f64;
    loop {
        match engine.ws_client.subscribe_user_events(Vec::new()) {
            Ok(stream) => {
                let _ = tx
                    .send(
                        json!({"type":"stream_status","stream":"user","state":"subscribed"})
                            .to_string(),
                    )
                    .await;
                retry_seconds = 1.0;
                let mut stream = Box::pin(stream);
                let mut connected = false;
                loop {
                    match stream.next().await {
                        Some(Ok(message)) => {
                            if !connected {
                                connected = true;
                                let _ = tx.send(
                                    json!({"type":"stream_status","stream":"user","state":"connected"}).to_string(),
                                ).await;
                            }
                            if let Some(event) = user_event_json(message) {
                                if let Some(ledger) = &engine.ledger {
                                    if let Err(error) =
                                        ledger.persist_user_event(event.clone()).await
                                    {
                                        eprintln!("RUST_USER_WS_LEDGER_WRITE_FAILED error={error}");
                                    }
                                }
                                if tx.send(event.to_string()).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Some(Err(error)) => {
                            eprintln!("RUST_USER_WS_EVENT_ERROR kind={:?}", error.kind());
                            break;
                        }
                        None => break,
                    }
                }
            }
            Err(error) => eprintln!("RUST_USER_WS_SUBSCRIBE_ERROR kind={:?}", error.kind()),
        }
        let _ = tx
            .send(
                json!({"type":"stream_status","stream":"user","state":"disconnected"}).to_string(),
            )
            .await;
        sleep(Duration::from_secs_f64(retry_seconds)).await;
        retry_seconds = (retry_seconds * 2.0).min(30.0);
    }
}

async fn run_runtime_user_stream(engine: Arc<Engine>, tx: mpsc::Sender<Value>) {
    let mut retry_seconds = 1.0_f64;
    loop {
        match engine.ws_client.subscribe_user_events(Vec::new()) {
            Ok(stream) => {
                let _ = tx
                    .send(json!({"type":"stream_status","stream":"user","state":"subscribed"}))
                    .await;
                retry_seconds = 1.0;
                let mut stream = Box::pin(stream);
                let mut connected = false;
                loop {
                    match stream.next().await {
                        Some(Ok(message)) => {
                            if !connected {
                                connected = true;
                                let _=tx.send(json!({"type":"stream_status","stream":"user","state":"connected"})).await;
                            }
                            if let Some(event) = user_event_json(message) {
                                if let Some(ledger) = &engine.ledger {
                                    if let Err(error) =
                                        ledger.persist_user_event(event.clone()).await
                                    {
                                        eprintln!("RUST_USER_WS_LEDGER_WRITE_FAILED error={error}");
                                    }
                                }
                                if tx.send(event).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Some(Err(error)) => {
                            eprintln!("RUST_USER_WS_EVENT_ERROR kind={:?}", error.kind());
                            break;
                        }
                        None => break,
                    }
                }
            }
            Err(error) => eprintln!("RUST_USER_WS_SUBSCRIBE_ERROR kind={:?}", error.kind()),
        }
        let _ = tx
            .send(json!({"type":"stream_status","stream":"user","state":"disconnected"}))
            .await;
        sleep(Duration::from_secs_f64(retry_seconds)).await;
        retry_seconds = (retry_seconds * 2.0).min(30.0);
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime_owner = std::env::args().nth(1).as_deref() == Some("runtime");
    let engine = Arc::new(timeout(Duration::from_secs(20), build_engine(runtime_owner)).await??);
    if runtime_owner {
        let (user_tx, user_rx) = mpsc::channel::<Value>(2048);
        let user_task = tokio::spawn(run_runtime_user_stream(Arc::clone(&engine), user_tx));
        let result = runtime::run(Arc::clone(&engine), user_rx).await;
        user_task.abort();
        let _ = user_task.await;
        result.map_err(std::io::Error::other)?;
        return Ok(());
    }
    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    // Bound event buffering so a slow parent cannot turn a User WS burst into
    // unbounded gateway memory growth. Backpressure preserves messages or
    // eventually surfaces a stream disconnect for REST reconciliation.
    let (responses_tx, mut responses_rx) = mpsc::channel::<String>(1024);
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(line) = responses_rx.recv().await {
            if stdout.write_all(line.as_bytes()).await.is_err()
                || stdout.write_all(b"\n").await.is_err()
                || stdout.flush().await.is_err()
            {
                break;
            }
        }
    });

    let user_stream_task = tokio::spawn(run_user_stream(Arc::clone(&engine), responses_tx.clone()));

    while let Some(line) = lines.next_line().await? {
        let parsed = serde_json::from_str::<Value>(&line);
        match parsed {
            Ok(request) => {
                let engine = Arc::clone(&engine);
                let responses_tx = responses_tx.clone();
                tokio::spawn(async move {
                    let response = handle_request(engine, request).await;
                    let _ = responses_tx.send(response.to_string()).await;
                });
            }
            Err(error) => {
                let response = json!({
                    "id": Value::Null,
                    "ok": false,
                    "error": {"message": error.to_string(), "status": null, "kind": "Protocol"}
                });
                let _ = responses_tx.send(response.to_string()).await;
            }
        }
    }
    user_stream_task.abort();
    let _ = user_stream_task.await;
    drop(responses_tx);
    let _ = writer.await;
    Ok(())
}

#[cfg(test)]
mod sdk_mapping_tests {
    use super::*;

    #[test]
    fn status_helpers_unwrap_unknown_variants() {
        assert_eq!(order_status_string(&OrderStatusType::Live), "live");
        assert_eq!(order_status_string(&OrderStatusType::Matched), "matched");
        assert_eq!(order_status_string(&OrderStatusType::Canceled), "canceled");
        assert_eq!(
            order_status_string(&OrderStatusType::Unknown("EXPIRED".to_owned())),
            "expired"
        );
        assert_eq!(
            order_status_string(&OrderStatusType::Unknown(
                "CANCELED_MARKET_RESOLVED".to_owned()
            )),
            "canceled_market_resolved"
        );
        assert_eq!(normalize_raw_trade_status("failed"), "FAILED");
        assert_eq!(normalize_raw_trade_status("TRADE_STATUS_MATCHED"), "MATCHED");
        assert_eq!(
            ws_trade_status_string(&TradeMessageStatus::Unknown("confirmed".to_owned())),
            "CONFIRMED"
        );
        assert_eq!(
            ws_order_msg_type_string(&OrderMessageType::Unknown("PLACEMENT".to_owned())),
            "placement"
        );
    }

    #[test]
    fn raw_trades_page_tolerates_empty_fee_rate_bps() {
        let body = json!({
            "data": [{
                "id": "trade-1",
                "taker_order_id": "0xorder1",
                "market": "0xcond",
                "asset_id": "12345",
                "side": "BUY",
                "size": "5",
                "fee_rate_bps": "",
                "price": "0.42",
                "status": "TRADE_STATUS_CONFIRMED",
                "match_time": "1796661334",
                "last_update": "1796661335",
                "maker_orders": [{
                    "order_id": "0xmaker1",
                    "asset_id": "12345",
                    "matched_amount": "5",
                    "price": "0.42",
                    "fee_rate_bps": "",
                    "side": "sell"
                }]
            }],
            "next_cursor": "LTE="
        });
        let (rows, next_cursor) = parse_raw_trades_page(&body);
        assert!(next_cursor.is_none());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], "trade-1");
        assert_eq!(rows[0]["status"], "CONFIRMED");
        assert_eq!(rows[0]["match_time"], 1796661334);
        assert_eq!(rows[0]["maker_orders"][0]["order_id"], "0xmaker1");
        assert_eq!(rows[0]["maker_orders"][0]["side"], "SELL");
    }

    #[test]
    fn l2_signature_matches_url_safe_base64_hmac() {
        let secret = URL_SAFE.encode(b"test-secret-key-bytes");
        let sig = build_l2_signature(&secret, 1_700_000_000, "GET", "/data/trades", "").unwrap();
        assert!(!sig.is_empty());
        assert!(!sig.contains('+'));
        assert!(!sig.contains('/'));
        // Deterministic for identical inputs
        let sig2 = build_l2_signature(&secret, 1_700_000_000, "GET", "/data/trades", "").unwrap();
        assert_eq!(sig, sig2);
    }

    #[test]
    fn definitive_rejection_excludes_ambiguous_statuses_and_duplicates() {
        assert!(is_definitive_http_rejection(
            Some(400),
            "not enough balance / allowance"
        ));
        assert!(!is_definitive_http_rejection(Some(408), "timeout"));
        assert!(!is_definitive_http_rejection(Some(409), "conflict"));
        assert!(!is_definitive_http_rejection(
            Some(425),
            "matching engine restarting"
        ));
        assert!(!is_definitive_http_rejection(Some(429), "rate limited"));
        assert!(!is_definitive_http_rejection(
            Some(400),
            "DUPLICATE order id"
        ));
        assert!(!is_definitive_http_rejection(
            Some(400),
            "order already exists"
        ));
        assert!(!is_definitive_http_rejection(Some(500), "internal error"));
    }

    #[test]
    fn v2_position_id_detection_matches_python_sdk() {
        let v2_pos_up = U256::from_str(
            "580100336474795429441288655813178360471546989889966138122937423598389821440",
        )
        .unwrap();
        let v2_pos_down = U256::from_str(
            "871096192764456230190646862983092992340449583850317301110097217078194864129",
        )
        .unwrap();
        let legacy_token = U256::from_str(
            "106585164761922456203746651621390029417453862034640469075081961934906147433548",
        )
        .unwrap();
        assert!(is_v2_position_id(v2_pos_up));
        assert!(is_v2_position_id(v2_pos_down));
        assert!(!is_v2_position_id(legacy_token));
    }
}
