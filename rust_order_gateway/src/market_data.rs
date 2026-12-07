use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use futures_util::{SinkExt as _, StreamExt as _};
use hmac::{Hmac, Mac};
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest as _, http::HeaderValue},
};

type HmacSha256 = Hmac<Sha256>;

const GAMMA_URL: &str = "https://gamma-api.polymarket.com";
const BINANCE_URL: &str = "https://api.binance.com";
const BINANCE_WS_URL: &str = "wss://api.binance.com/sapi/wss";
const POLYMARKET_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

#[derive(Clone, Debug, PartialEq)]
pub struct Market {
    pub key: String,
    pub start_epoch: f64,
    pub end_epoch: f64,
    pub up_token: String,
    pub down_token: String,
    pub up_market_id: Option<String>,
    pub down_market_id: Option<String>,
    pub condition_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MarketPair {
    pub polymarket: Market,
    pub binance: Market,
    pub start_skew_seconds: f64,
}

#[derive(Clone, Debug)]
pub struct Level {
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug)]
pub struct PriceChange {
    pub side: String,
    pub price: f64,
    pub size: f64,
    pub source_epoch: Option<f64>,
}

#[derive(Clone, Debug)]
pub enum BookPayload {
    Snapshot { bids: Vec<Level>, asks: Vec<Level> },
    Delta(Vec<PriceChange>),
}

#[derive(Clone, Debug)]
pub struct BookUpdate {
    pub venue: &'static str,
    pub market_key: String,
    pub outcome: &'static str,
    pub token_id: String,
    pub received_epoch: f64,
    pub source_epoch: Option<f64>,
    pub payload: BookPayload,
}

#[derive(Clone, Debug)]
pub enum FeedEvent {
    PairActivated(MarketPair),
    Book(BookUpdate),
    TickSizeChange {
        market_key: String,
        token_id: String,
        new_tick_size: String,
    },
    StreamState {
        venue: &'static str,
        connected: bool,
        error: Option<String>,
    },
}

#[derive(Clone)]
pub struct FeedConfig {
    pub api_key: String,
    pub api_secret: String,
    pub match_tolerance_seconds: f64,
}

#[derive(Clone)]
struct BinanceApi {
    http: reqwest::Client,
    key: String,
    secret: String,
    time_offset_ms: i64,
}

impl BinanceApi {
    async fn new(http: reqwest::Client, key: String, secret: String) -> Result<Self, String> {
        if key.trim().is_empty() || secret.trim().is_empty() {
            return Err(
                "BINANCE_API_KEY and BINANCE_API_SECRET are required for Binance Predict data"
                    .into(),
            );
        }
        let mut api = Self {
            http,
            key,
            secret,
            time_offset_ms: 0,
        };
        api.sync_clock().await?;
        Ok(api)
    }

    fn signed_query(&self, values: &[(&str, String)]) -> Result<String, String> {
        let mut sorted = values.to_vec();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in sorted {
            serializer.append_pair(key, &value);
        }
        let query = serializer.finish();
        let mut mac = HmacSha256::new_from_slice(self.secret.as_bytes())
            .map_err(|error| format!("initialize Binance HMAC: {error}"))?;
        mac.update(query.as_bytes());
        let signature = mac.finalize().into_bytes();
        let signature_hex = signature
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Ok(format!("{query}&signature={signature_hex}"))
    }

    async fn get_signed(&self, path: &str, params: &[(&str, String)]) -> Result<Value, String> {
        let mut values = params.to_vec();
        values.push((
            "timestamp",
            (epoch_millis() as i64 + self.time_offset_ms).to_string(),
        ));
        values.push(("recvWindow", "5000".to_owned()));
        let query = self.signed_query(&values)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "X-MBX-APIKEY",
            self.key
                .parse()
                .map_err(|_| "BINANCE_API_KEY is not a valid HTTP header".to_owned())?,
        );
        let response = self
            .http
            .get(format!("{BINANCE_URL}{path}?{query}"))
            .headers(headers)
            .send()
            .await
            .map_err(|_| {
                format!("Binance {path} transport request failed (signed URL redacted)")
            })?;
        let status = response.status();
        let payload: Value = response
            .json()
            .await
            .map_err(|_| format!("Binance {path} returned invalid JSON (signed URL redacted)"))?;
        if !status.is_success() {
            let code = payload
                .get("code")
                .map(Value::to_string)
                .unwrap_or_else(|| "unknown".to_owned());
            let message = payload
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("request failed");
            return Err(format!(
                "Binance HTTP {status} {path} code={code}: {}",
                redact(message, &self.key, &self.secret)
            ));
        }
        if let Some(code) = payload.get("code").and_then(Value::as_i64) {
            if code != 0 {
                return Err(format!(
                    "Binance API error {code} {path}: {}",
                    redact(
                        payload
                            .get("msg")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown"),
                        &self.key,
                        &self.secret
                    )
                ));
            }
        }
        Ok(payload)
    }

    async fn sync_clock(&mut self) -> Result<(), String> {
        let start = epoch_millis() as i64;
        let response = self
            .http
            .get(format!("{BINANCE_URL}/api/v3/time"))
            .send()
            .await
            .map_err(|error| format!("Binance clock request: {error}"))?;
        let payload: Value = response
            .json()
            .await
            .map_err(|error| format!("Binance clock JSON: {error}"))?;
        let server = payload
            .get("serverTime")
            .and_then(Value::as_i64)
            .ok_or_else(|| "Binance clock response omitted serverTime".to_owned())?;
        let end = epoch_millis() as i64;
        self.time_offset_ms = server - ((start + end) / 2);
        Ok(())
    }

    async fn markets(&self, now: f64) -> Result<Vec<Market>, String> {
        let payload = self
            .get_signed(
                "/sapi/v1/w3w/wallet/prediction/market/list",
                &[
                    ("l1Category", "crypto".to_owned()),
                    ("l2Category", "up-down".to_owned()),
                    ("sortBy", "END_DATE".to_owned()),
                    ("orderBy", "ASC".to_owned()),
                    ("offset", "0".to_owned()),
                    ("limit", "100".to_owned()),
                ],
            )
            .await?;
        let rows = payload
            .get("marketTopics")
            .and_then(Value::as_array)
            .ok_or_else(|| "Binance market list omitted marketTopics".to_owned())?;
        let mut result = Vec::new();
        for row in rows {
            let title = value_string_any(row, &["title", "slug"])
                .unwrap_or_default()
                .to_uppercase();
            if value_string_any(row, &["symbol"])
                .unwrap_or_else(|| "BTCUSDT".to_owned())
                .to_uppercase()
                != "BTCUSDT"
                && !title.contains("BTC")
            {
                continue;
            }
            let parsed = match parse_binance_market(row) {
                Some(market) => Some(market),
                None => {
                    let topic = value_string_any(row, &["marketTopicId", "market_topic_id"]);
                    if let Some(topic) = topic {
                        match self
                            .get_signed(
                                "/sapi/v1/w3w/wallet/prediction/market/detail",
                                &[("marketTopicId", topic)],
                            )
                            .await
                        {
                            Ok(detail) => {
                                let nested = detail
                                    .get("data")
                                    .filter(|v| v.is_object())
                                    .unwrap_or(&detail);
                                parse_binance_market(&merge_objects(row, nested))
                            }
                            Err(error) => {
                                eprintln!("BINANCE_MARKET_DETAIL_FAILED {error}");
                                None
                            }
                        }
                    } else {
                        None
                    }
                }
            };
            if let Some(market) = parsed {
                let status = value_string_any(row, &["status"])
                    .unwrap_or_default()
                    .to_uppercase();
                if market.end_epoch > now - 1.0
                    && market.start_epoch <= now + 900.0
                    && !["RESOLVED", "CLOSED", "SETTLED", "REMOVED"].contains(&status.as_str())
                {
                    result.push(market);
                }
            }
        }
        result.sort_by(|a, b| a.start_epoch.total_cmp(&b.start_epoch));
        Ok(result)
    }

    fn websocket_url(&self, market_ids: &[String]) -> Result<String, String> {
        let topics = market_ids
            .iter()
            .map(|id| format!("web3_prediction_orderbook_{id}"))
            .collect::<Vec<_>>()
            .join("|");
        let random = format!("{:x}{:x}", epoch_millis(), std::process::id());
        let values = vec![
            ("random", random),
            ("topic", topics),
            ("recvWindow", "30000".to_owned()),
            (
                "timestamp",
                (epoch_millis() as i64 + self.time_offset_ms).to_string(),
            ),
        ];
        Ok(format!("{BINANCE_WS_URL}?{}", self.signed_query(&values)?))
    }
}

pub async fn run_feed(config: FeedConfig, tx: mpsc::Sender<FeedEvent>) {
    let http = match reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .pool_idle_timeout(Duration::from_secs(90))
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            eprintln!("RUST_FEED_HTTP_INIT_FAILED {error}");
            return;
        }
    };
    let mut binance = loop {
        match BinanceApi::new(
            http.clone(),
            config.api_key.clone(),
            config.api_secret.clone(),
        )
        .await
        {
            Ok(api) => break api,
            Err(error) => {
                eprintln!("RUST_FEED_INIT_RETRY {error}");
                sleep(Duration::from_secs(3)).await;
            }
        }
    };
    let mut active_key = String::new();
    loop {
        let now = epoch_seconds();
        let (poly_markets, binance_markets) =
            tokio::join!(discover_poly_markets(&http, now), binance.markets(now));
        match (poly_markets, binance_markets) {
            (Ok(poly), Ok(bnb)) => {
                if let Some(pair) = select_pair(poly, bnb, now, config.match_tolerance_seconds) {
                    let key = pair_key(&pair);
                    if key != active_key {
                        active_key = key;
                        let _ = tx.send(FeedEvent::PairActivated(pair.clone())).await;
                        let (cancel_tx, cancel_rx) = watch::channel(false);
                        let poly_tx = tx.clone();
                        let poly_pair = pair.clone();
                        let poly_cancel_rx = cancel_rx.clone();
                        let poly_task = tokio::spawn(async move {
                            run_polymarket_stream(poly_pair, poly_tx, poly_cancel_rx).await;
                        });
                        let bnb_tx = tx.clone();
                        let bnb_pair = pair.clone();
                        let bnb_api = binance.clone();
                        let bnb_task = tokio::spawn(async move {
                            run_binance_stream(bnb_pair, bnb_api, bnb_tx, cancel_rx).await;
                        });
                        loop {
                            tokio::select! {
                                _ = sleep(Duration::from_secs(10)) => {
                                    let now = epoch_seconds();
                                    let fresh = tokio::join!(discover_poly_markets(&http, now), binance.markets(now));
                                    let next_key = match fresh {
                                        (Ok(poly), Ok(bnb)) => select_pair(poly, bnb, now, config.match_tolerance_seconds).map(|next| pair_key(&next)),
                                        (Err(error), _) => { eprintln!("POLY_MARKET_DISCOVERY_FAILED {error}"); Some(active_key.clone()) },
                                        (_, Err(error)) => { eprintln!("BINANCE_MARKET_DISCOVERY_FAILED {error}"); Some(active_key.clone()) },
                                    };
                                    if next_key.as_deref() != Some(active_key.as_str()) { break; }
                                }
                                _ = tx.closed() => { let _ = cancel_tx.send(true); poly_task.abort(); bnb_task.abort(); return; }
                            }
                        }
                        let _ = cancel_tx.send(true);
                        poly_task.abort();
                        bnb_task.abort();
                        let _ = poly_task.await;
                        let _ = bnb_task.await;
                        active_key.clear();
                    } else {
                        sleep(Duration::from_secs(10)).await;
                    }
                } else {
                    active_key.clear();
                    eprintln!("RUST_FEED_NO_MATCHING_ACTIVE_BTC_5M_PAIR");
                    sleep(Duration::from_secs(3)).await;
                }
            }
            (Err(error), _) => {
                eprintln!("POLY_MARKET_DISCOVERY_FAILED {error}");
                sleep(Duration::from_secs(2)).await;
            }
            (_, Err(error)) => {
                eprintln!("BINANCE_MARKET_DISCOVERY_FAILED {error}");
                sleep(Duration::from_secs(2)).await;
            }
        }
        if epoch_millis() % 3_600_000 < 10_000 {
            if let Err(error) = binance.sync_clock().await {
                eprintln!("BINANCE_CLOCK_SYNC_FAILED {error}");
            }
        }
    }
}

async fn discover_poly_markets(http: &reqwest::Client, now: f64) -> Result<Vec<Market>, String> {
    let base = now.floor() as i64 / 300 * 300;
    let starts = [base - 300, base, base + 300, base + 600];
    let futures = starts.into_iter().map(|start| {
        http.get(format!("{GAMMA_URL}/markets"))
            .query(&[("slug", format!("btc-updown-5m-{start}"))])
            .send()
    });
    let responses = futures_util::future::join_all(futures).await;
    let mut markets = Vec::new();
    for response in responses {
        let response = response.map_err(|error| format!("Gamma market discovery: {error}"))?;
        let rows: Value = response
            .error_for_status()
            .map_err(|error| error.to_string())?
            .json()
            .await
            .map_err(|error| format!("Gamma JSON: {error}"))?;
        let Some(rows) = rows.as_array() else {
            continue;
        };
        for row in rows {
            if row.get("active").and_then(Value::as_bool) == Some(false)
                || row.get("acceptingOrders").and_then(Value::as_bool) == Some(false)
                || row.get("closed").and_then(Value::as_bool) == Some(true)
            {
                continue;
            }
            if let Some(market) = parse_poly_market(row) {
                markets.push(market);
            }
        }
    }
    Ok(markets)
}

fn parse_poly_market(row: &Value) -> Option<Market> {
    let key = value_string_any(row, &["slug"])?;
    let start = key.strip_prefix("btc-updown-5m-")?.parse::<f64>().ok()?;
    let mut end = value_epoch_any(row, &["endDate", "endDateIso"])?;
    if (end - start - 300.0).abs() > 2.0 {
        end = start + 300.0;
    }
    let outcomes = parse_json_array(row.get("outcomes")?)?;
    let tokens = parse_json_array(row.get("clobTokenIds")?)?;
    if outcomes.len() != tokens.len() {
        return None;
    }
    let mut up = None;
    let mut down = None;
    for (name, token) in outcomes.iter().zip(tokens.iter()) {
        match name.as_str()?.trim().to_uppercase().as_str() {
            "UP" | "YES" if up.is_none() => up = token.as_str().map(str::to_owned),
            "DOWN" | "NO" if down.is_none() => down = token.as_str().map(str::to_owned),
            _ => {}
        }
    }
    Some(Market {
        key,
        start_epoch: start,
        end_epoch: end,
        up_token: up?,
        down_token: down?,
        up_market_id: None,
        down_market_id: None,
        condition_id: value_string_any(row, &["conditionId", "condition_id"]),
    })
}

fn parse_binance_market(row: &Value) -> Option<Market> {
    let key = value_string_any(row, &["marketTopicId", "market_topic_id"])?;
    let start = value_epoch_any(row, &["startDate", "start_time", "startTime"])?;
    let end = value_epoch_any(row, &["endDate", "end_time", "endTime"])?;
    if (end - start - 300.0).abs() > 2.0 {
        return None;
    }
    let symbol = value_string_any(row, &["symbol"]).unwrap_or_else(|| "BTCUSDT".into());
    if !symbol.is_empty() && !symbol.eq_ignore_ascii_case("BTCUSDT") {
        return None;
    }
    let entries = row.get("markets")?.as_array()?;
    let mut tokens = HashMap::<String, String>::new();
    let mut market_ids = HashMap::<String, String>::new();
    for entry in entries {
        let title = value_string_any(entry, &["title", "marketTitle", "name"])
            .unwrap_or_default()
            .to_uppercase();
        let mut named = HashMap::<String, String>::new();
        if let Some(outcomes) = entry.get("outcomes").and_then(Value::as_array) {
            for outcome in outcomes {
                if let (Some(name), Some(token)) = (
                    value_string_any(outcome, &["name"]),
                    value_string_any(outcome, &["tokenId", "token_id"]),
                ) {
                    named.insert(name.trim().to_uppercase(), token);
                }
            }
        }
        let direction = if title.contains("UP") && !title.contains("DOWN") {
            Some("UP")
        } else if title.contains("DOWN") && !title.contains("UP") {
            Some("DOWN")
        } else {
            None
        };
        if let Some(direction) = direction {
            if let Some(token) = named.get(direction).or_else(|| named.get("YES")) {
                tokens.insert(direction.to_owned(), token.clone());
                if let Some(id) = value_string_any(entry, &["marketId", "market_id"]) {
                    market_ids.insert(direction.to_owned(), id);
                }
            }
        } else if let (Some(up), Some(down)) = (
            named.get("UP").or_else(|| named.get("YES")),
            named.get("DOWN").or_else(|| named.get("NO")),
        ) {
            tokens.insert("UP".into(), up.clone());
            tokens.insert("DOWN".into(), down.clone());
            if let Some(id) = value_string_any(entry, &["marketId", "market_id"]) {
                market_ids.insert("UP".into(), id.clone());
                market_ids.insert("DOWN".into(), id);
            }
        }
    }
    Some(Market {
        key,
        start_epoch: start,
        end_epoch: end,
        up_token: tokens.remove("UP")?,
        down_token: tokens.remove("DOWN")?,
        up_market_id: market_ids.remove("UP"),
        down_market_id: market_ids.remove("DOWN"),
        condition_id: None,
    })
}

fn select_pair(
    poly: Vec<Market>,
    binance: Vec<Market>,
    now: f64,
    tolerance: f64,
) -> Option<MarketPair> {
    poly.into_iter()
        .filter(|m| m.start_epoch <= now && now < m.end_epoch)
        .flat_map(|p| {
            binance
                .iter()
                .filter(|b| b.start_epoch <= now && now < b.end_epoch)
                .map(move |b| (p.clone(), b.clone()))
        })
        .filter_map(|(p, b)| {
            let skew = (p.start_epoch - b.start_epoch).abs();
            (skew <= tolerance && p.end_epoch.min(b.end_epoch) > p.start_epoch.max(b.start_epoch))
                .then_some(MarketPair {
                    polymarket: p,
                    binance: b,
                    start_skew_seconds: skew,
                })
        })
        .min_by(|a, b| a.start_skew_seconds.total_cmp(&b.start_skew_seconds))
}

fn pair_key(pair: &MarketPair) -> String {
    format!(
        "{}|{}|{}|{}",
        pair.polymarket.key,
        pair.polymarket.up_token,
        pair.binance.key,
        pair.binance.up_market_id.as_deref().unwrap_or("")
    )
}

async fn run_polymarket_stream(
    pair: MarketPair,
    tx: mpsc::Sender<FeedEvent>,
    mut cancel: watch::Receiver<bool>,
) {
    let token_outcomes = HashMap::from([
        (pair.polymarket.up_token.clone(), "UP"),
        (pair.polymarket.down_token.clone(), "DOWN"),
    ]);
    let mut delay = 1u64;
    loop {
        if *cancel.borrow() {
            return;
        }
        let connected_at = std::time::Instant::now();
        match timeout(Duration::from_secs(10), connect_async(POLYMARKET_WS_URL)).await {
            Ok(Ok((mut socket, _))) => {
                let subscribed = timeout(
                    Duration::from_secs(5),
                    socket.send(Message::Text(
                        json!({"type":"market","assets_ids":[pair.polymarket.up_token,pair.polymarket.down_token],"custom_feature_enabled":true})
                            .to_string()
                            .into(),
                    )),
                )
                .await
                .is_ok_and(|res| res.is_ok());
                if !subscribed {
                    let _ = socket.close(None).await;
                } else {
                    let _ = tx
                        .send(FeedEvent::StreamState {
                            venue: "polymarket",
                            connected: true,
                            error: None,
                        })
                        .await;
                    delay = 1;
                    let mut ping_ticker = interval(Duration::from_secs(10));
                    ping_ticker.tick().await;
                    let mut last_rx = std::time::Instant::now();
                    loop {
                        tokio::select! {
                            _ = cancel.changed() => { let _ = socket.close(None).await; return; }
                            _ = ping_ticker.tick() => {
                                if last_rx.elapsed() >= Duration::from_secs(25) {
                                    eprintln!("POLY_WS_HEARTBEAT_TIMEOUT elapsed_s={:.1}; reconnecting", last_rx.elapsed().as_secs_f64());
                                    break;
                                }
                                if timeout(Duration::from_secs(5), socket.send(Message::Text("PING".into()))).await.is_err_and(|_| true) {
                                    break;
                                }
                            }
                            message = socket.next() => match message {
                                Some(Ok(Message::Text(raw))) => {
                                    last_rx = std::time::Instant::now();
                                    let received_epoch = epoch_seconds();
                                    if raw.eq_ignore_ascii_case("PING") { let _ = socket.send(Message::Text("PONG".into())).await; continue; }
                                    if raw.eq_ignore_ascii_case("PONG") { continue; }
                                    if let Err(error) = parse_poly_ws(&raw, received_epoch, &pair, &token_outcomes, &tx).await { eprintln!("POLY_WS_PARSE_ERROR {error}"); }
                                }
                                Some(Ok(Message::Ping(data))) => {
                                    last_rx = std::time::Instant::now();
                                    let _ = socket.send(Message::Pong(data)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = std::time::Instant::now();
                                }
                                Some(Ok(Message::Close(_))) | None => break,
                                Some(Err(error)) => { eprintln!("POLY_WS_READ_ERROR {error}"); break; }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Ok(Err(error)) => {
                let _ = tx
                    .send(FeedEvent::StreamState {
                        venue: "polymarket",
                        connected: false,
                        error: Some(error.to_string()),
                    })
                    .await;
            }
            Err(_) => {
                let _ = tx
                    .send(FeedEvent::StreamState {
                        venue: "polymarket",
                        connected: false,
                        error: Some("Polymarket WebSocket connect timeout".into()),
                    })
                    .await;
            }
        }
        let _ = tx
            .send(FeedEvent::StreamState {
                venue: "polymarket",
                connected: false,
                error: Some("reconnecting".into()),
            })
            .await;
        if cancel_sleep(&mut cancel, delay).await {
            return;
        }
        delay = if connected_at.elapsed() >= Duration::from_secs(30) {
            1
        } else {
            (delay * 2).min(30)
        };
    }
}

async fn parse_poly_ws(
    raw: &str,
    received_epoch: f64,
    pair: &MarketPair,
    outcomes: &HashMap<String, &'static str>,
    tx: &mpsc::Sender<FeedEvent>,
) -> Result<(), String> {
    let value: Value = serde_json::from_str(raw).map_err(|error| error.to_string())?;
    let messages = match value {
        Value::Array(messages) => messages,
        value => vec![value],
    };
    for message in messages {
        let kind = value_string_any(&message, &["event_type", "eventType"])
            .unwrap_or_default()
            .to_lowercase();
        if kind == "book" {
            let Some(token) = value_string_any(&message, &["asset_id", "assetId", "token_id"])
            else {
                continue;
            };
            let Some(outcome) = outcomes.get(&token) else {
                continue;
            };
            let source_epoch = value_epoch_any(&message, &["timestamp", "updateTimestampMs"]);
            let update = BookUpdate {
                venue: "polymarket",
                market_key: pair.polymarket.key.clone(),
                outcome,
                token_id: token,
                received_epoch,
                source_epoch,
                payload: BookPayload::Snapshot {
                    bids: parse_levels(message.get("bids"), true),
                    asks: parse_levels(message.get("asks"), false),
                },
            };
            let _ = tx.send(FeedEvent::Book(update)).await;
        } else if kind == "price_change" {
            let Some(changes) = message
                .get("price_changes")
                .or_else(|| message.get("priceChanges"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            let event_source = value_epoch_any(&message, &["timestamp", "updateTimestampMs"]);
            let mut parsed = Vec::new();
            let mut by_token = HashMap::<String, Vec<PriceChange>>::new();
            for change in changes {
                let Some(token) = value_string_any(change, &["asset_id", "assetId", "token_id"])
                else {
                    continue;
                };
                if !outcomes.contains_key(&token) {
                    continue;
                }
                let (Some(price), Some(size), Some(side)) = (
                    value_f64(change.get("price")),
                    value_f64(change.get("size")),
                    value_string_any(change, &["side"]),
                ) else {
                    continue;
                };
                if !(0.0 < price && price < 1.0 && size >= 0.0) {
                    continue;
                }
                by_token
                    .entry(token.clone())
                    .or_default()
                    .push(PriceChange {
                        side: side.to_uppercase(),
                        price,
                        size,
                        source_epoch: value_epoch_any(change, &["timestamp", "updateTimestampMs"])
                            .or(event_source),
                    });
            }
            for (token, changes) in by_token.drain() {
                let outcome = outcomes[&token];
                let source_epoch = changes
                    .iter()
                    .filter_map(|c| c.source_epoch)
                    .max_by(f64::total_cmp);
                parsed.push(BookUpdate {
                    venue: "polymarket",
                    market_key: pair.polymarket.key.clone(),
                    outcome,
                    token_id: token,
                    received_epoch,
                    source_epoch,
                    payload: BookPayload::Delta(changes),
                });
            }
            for update in parsed {
                let _ = tx.send(FeedEvent::Book(update)).await;
            }
        } else if kind == "tick_size_change" {
            let Some(token) = value_string_any(&message, &["asset_id", "assetId", "token_id"])
            else {
                continue;
            };
            if !outcomes.contains_key(&token) {
                continue;
            }
            let Some(new_tick) = value_string_any(&message, &["new_tick_size", "newTickSize"])
            else {
                continue;
            };
            let _ = tx
                .send(FeedEvent::TickSizeChange {
                    market_key: pair.polymarket.key.clone(),
                    token_id: token,
                    new_tick_size: new_tick,
                })
                .await;
        }
    }
    Ok(())
}

async fn run_binance_stream(
    pair: MarketPair,
    api: BinanceApi,
    tx: mpsc::Sender<FeedEvent>,
    mut cancel: watch::Receiver<bool>,
) {
    let up_id = pair.binance.up_market_id.clone();
    let down_id = pair.binance.down_market_id.clone();
    let (Some(up_id), Some(down_id)) = (up_id, down_id) else {
        let _ = tx
            .send(FeedEvent::StreamState {
                venue: "binance",
                connected: false,
                error: Some("missing market IDs".into()),
            })
            .await;
        return;
    };
    let shared = up_id == down_id;
    let mut ids = vec![up_id.clone()];
    if !shared {
        ids.push(down_id.clone());
    }
    let mut id_outcomes = HashMap::from([(up_id, "UP")]);
    if !shared {
        id_outcomes.insert(down_id, "DOWN");
    }
    let mut delay = 1u64;
    loop {
        if *cancel.borrow() {
            return;
        }
        let connected_at = std::time::Instant::now();
        let ws_request = api.websocket_url(&ids).and_then(|url| {
            let mut request = url
                .into_client_request()
                .map_err(|_| "failed to build signed Binance WebSocket request".to_owned())?;
            let api_key_header = HeaderValue::from_str(&api.key)
                .map_err(|_| "BINANCE_API_KEY is not a valid WebSocket header".to_owned())?;
            request.headers_mut().insert("X-MBX-APIKEY", api_key_header);
            Ok(request)
        });
        match ws_request {
            Ok(request) => match timeout(Duration::from_secs(10), connect_async(request)).await {
                Ok(Ok((mut socket, _))) => {
                    let _ = tx
                        .send(FeedEvent::StreamState {
                            venue: "binance",
                            connected: true,
                            error: None,
                        })
                        .await;
                    delay = 1;
                    let mut ping_ticker = interval(Duration::from_secs(25));
                    ping_ticker.tick().await;
                    let mut last_rx = std::time::Instant::now();
                    let mut last_update_ms: HashMap<&'static str, i64> = HashMap::new();
                    loop {
                        tokio::select! {
                            _ = cancel.changed() => { let _ = socket.close(None).await; return; }
                            _ = ping_ticker.tick() => {
                                if last_rx.elapsed() >= Duration::from_secs(45) {
                                    eprintln!("BINANCE_WS_HEARTBEAT_TIMEOUT elapsed_s={:.1}; reconnecting", last_rx.elapsed().as_secs_f64());
                                    break;
                                }
                                if timeout(Duration::from_secs(5), socket.send(Message::Ping(Vec::new().into()))).await.is_err_and(|_| true) {
                                    break;
                                }
                            }
                            message = socket.next() => match message {
                                Some(Ok(Message::Text(raw))) => {
                                    last_rx = std::time::Instant::now();
                                    if raw.trim().eq_ignore_ascii_case("PING") {
                                        let _ = socket.send(Message::Text("PONG".into())).await;
                                        continue;
                                    }
                                    if raw.trim().eq_ignore_ascii_case("PONG") {
                                        continue;
                                    }
                                    match parse_binance_ws(&raw, &pair, &id_outcomes, shared, &mut last_update_ms, &tx).await {
                                        Ok(()) => {}
                                        Err(error) if error.starts_with("COMMAND_FAILED") => {
                                            eprintln!("BINANCE_WS_SUBSCRIPTION_ERROR {error}; reconnecting");
                                            break;
                                        }
                                        Err(error) => {
                                            eprintln!("BINANCE_WS_PARSE_ERROR {error}");
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(data))) => {
                                    last_rx = std::time::Instant::now();
                                    let _ = socket.send(Message::Pong(data)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = std::time::Instant::now();
                                }
                                Some(Ok(Message::Close(_))) | None => break,
                                Some(Err(error)) => { eprintln!("BINANCE_WS_READ_ERROR {error}"); break; }
                                _ => {}
                            }
                        }
                    }
                }
                Ok(Err(_)) => {
                    let _ = tx
                        .send(FeedEvent::StreamState {
                            venue: "binance",
                            connected: false,
                            error: Some("signed WebSocket connection failed (URL redacted)".into()),
                        })
                        .await;
                }
                Err(_) => {
                    let _ = tx
                        .send(FeedEvent::StreamState {
                            venue: "binance",
                            connected: false,
                            error: Some("Binance WebSocket connect timeout".into()),
                        })
                        .await;
                }
            },
            Err(error) => {
                let _ = tx
                    .send(FeedEvent::StreamState {
                        venue: "binance",
                        connected: false,
                        error: Some(error),
                    })
                    .await;
            }
        }
        let _ = tx
            .send(FeedEvent::StreamState {
                venue: "binance",
                connected: false,
                error: Some("reconnecting".into()),
            })
            .await;
        if cancel_sleep(&mut cancel, delay).await {
            return;
        }
        delay = if connected_at.elapsed() >= Duration::from_secs(30) {
            1
        } else {
            (delay * 2).min(30)
        };
    }
}

async fn parse_binance_ws(
    raw: &str,
    pair: &MarketPair,
    outcomes: &HashMap<String, &'static str>,
    shared: bool,
    last_update_ms: &mut HashMap<&'static str, i64>,
    tx: &mpsc::Sender<FeedEvent>,
) -> Result<(), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("PING")
        || trimmed.eq_ignore_ascii_case("PONG")
    {
        return Ok(());
    }
    let root: Value = serde_json::from_str(trimmed)
        .map_err(|error| format!("{error} (raw_prefix={:?})", &trimmed[..trimmed.len().min(80)]))?;
    let messages = match root {
        Value::Array(items) => items,
        single => vec![single],
    };
    for message in messages {
        if !message.is_object() {
            continue;
        }
        let msg_type = value_string_any(&message, &["type"])
            .unwrap_or_default()
            .to_ascii_uppercase();
        let envelope = message.get("data").unwrap_or(&message);
        let decoded;
        let payload = if let Some(text) = envelope.as_str() {
            let inner = text.trim();
            if inner.is_empty()
                || inner.eq_ignore_ascii_case("SUCCESS")
                || inner.eq_ignore_ascii_case("OK")
                || inner.eq_ignore_ascii_case("PONG")
                || inner.eq_ignore_ascii_case("PING")
            {
                if msg_type == "COMMAND" {
                    let code = value_string_any(&message, &["code"])
                        .and_then(|c| c.parse::<i64>().ok());
                    if let Some(code) = code.filter(|c| *c != 0) {
                        return Err(format!("COMMAND_FAILED code={code} data={inner}"));
                    }
                }
                continue;
            }
            match serde_json::from_str::<Value>(inner) {
                Ok(value) => {
                    decoded = value;
                    &decoded
                }
                Err(error) => {
                    if msg_type == "COMMAND" {
                        let code = value_string_any(&message, &["code"])
                            .and_then(|c| c.parse::<i64>().ok());
                        if code == Some(0) {
                            continue;
                        }
                        if let Some(code) = code {
                            return Err(format!(
                                "COMMAND_FAILED code={code} data={:?}",
                                &inner[..inner.len().min(80)]
                            ));
                        }
                    }
                    return Err(format!(
                        "envelope data JSON error: {error} (type={msg_type} data_prefix={:?})",
                        &inner[..inner.len().min(80)]
                    ));
                }
            }
        } else {
            envelope
        };
        let updates = payload
            .as_array()
            .cloned()
            .unwrap_or_else(|| vec![payload.clone()]);
        for update in updates {
            if value_string_any(&update, &["msgType"]).as_deref() != Some("orderbook") {
                continue;
            }
            let Some(market_id) = value_string_any(&update, &["marketId", "market_id"]) else {
                continue;
            };
            let Some(outcome) = outcomes.get(&market_id) else {
                continue;
            };
            if let Some(update_ms) = value_f64(
                update
                    .get("updateTimestampMs")
                    .or_else(|| update.get("timestamp")),
            )
            .map(|v| v as i64)
            {
                if last_update_ms
                    .get(outcome)
                    .is_some_and(|prev| update_ms < *prev)
                {
                    continue;
                }
                last_update_ms.insert(outcome, update_ms);
            }
            let source_epoch = value_epoch_any(&update, &["updateTimestampMs", "timestamp"]);
            let token_id = if *outcome == "UP" {
                pair.binance.up_token.clone()
            } else {
                pair.binance.down_token.clone()
            };
            let bids = parse_levels(update.get("bids"), true);
            let asks = parse_levels(update.get("asks"), false);
            let update = BookUpdate {
                venue: "binance",
                market_key: pair.binance.key.clone(),
                outcome,
                token_id: token_id.clone(),
                received_epoch: epoch_seconds(),
                source_epoch,
                payload: BookPayload::Snapshot {
                    bids: bids.clone(),
                    asks: asks.clone(),
                },
            };
            let _ = tx.send(FeedEvent::Book(update)).await;
            if shared && *outcome == "UP" {
                let down_bids = asks
                    .iter()
                    .map(|l| Level {
                        price: 1.0 - l.price,
                        size: l.size,
                    })
                    .collect();
                let down_asks = bids
                    .iter()
                    .map(|l| Level {
                        price: 1.0 - l.price,
                        size: l.size,
                    })
                    .collect();
                let down = BookUpdate {
                    venue: "binance",
                    market_key: pair.binance.key.clone(),
                    outcome: "DOWN",
                    token_id: pair.binance.down_token.clone(),
                    received_epoch: epoch_seconds(),
                    source_epoch,
                    payload: BookPayload::Snapshot {
                        bids: down_bids,
                        asks: down_asks,
                    },
                };
                let _ = tx.send(FeedEvent::Book(down)).await;
            }
        }
    }
    Ok(())
}

async fn cancel_sleep(cancel: &mut watch::Receiver<bool>, seconds: u64) -> bool {
    tokio::select! { _ = sleep(Duration::from_secs(seconds)) => false, _ = cancel.changed() => true }
}

fn parse_levels(value: Option<&Value>, descending: bool) -> Vec<Level> {
    let Some(rows) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut levels = rows
        .iter()
        .filter_map(|row| {
            let (price, size) = if let Some(object) = row.as_object() {
                (
                    value_f64(object.get("price")),
                    value_f64(object.get("size").or_else(|| object.get("quantity"))),
                )
            } else if let Some(array) = row.as_array() {
                (value_f64(array.first()), value_f64(array.get(1)))
            } else {
                (None, None)
            };
            match (price, size) {
                (Some(price), Some(size)) if price > 0.0 && price < 1.0 && size > 0.0 => {
                    Some(Level { price, size })
                }
                _ => None,
            }
        })
        .collect::<Vec<_>>();
    levels.sort_by(|a, b| {
        if descending {
            b.price.total_cmp(&a.price)
        } else {
            a.price.total_cmp(&b.price)
        }
    });
    levels
}

fn parse_json_array(value: &Value) -> Option<Vec<Value>> {
    if let Some(array) = value.as_array() {
        return Some(array.clone());
    }
    serde_json::from_str(value.as_str()?).ok()
}

fn merge_objects(a: &Value, b: &Value) -> Value {
    let mut result = a.as_object().cloned().unwrap_or_default();
    if let Some(other) = b.as_object() {
        for (key, value) in other {
            result.insert(key.clone(), value.clone());
        }
    }
    Value::Object(result)
}

fn value_string_any(value: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        value.get(*key).and_then(|v| {
            if let Some(s) = v.as_str() {
                Some(s.to_owned())
            } else if v.is_number() {
                Some(v.to_string())
            } else {
                None
            }
        })
    })
}

fn value_f64(value: Option<&Value>) -> Option<f64> {
    let raw = value?;
    raw.as_f64()
        .or_else(|| raw.as_str()?.parse::<f64>().ok())
        .filter(|v| v.is_finite())
}

fn value_epoch_any(value: &Value, keys: &[&str]) -> Option<f64> {
    let raw = keys.iter().find_map(|key| value.get(*key))?;
    if let Some(n) = value_f64(Some(raw)) {
        return Some(if n.abs() >= 100_000_000_000.0 {
            n / 1000.0
        } else {
            n
        });
    }
    let text = raw.as_str()?;
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|d| d.with_timezone(&Utc).timestamp_millis() as f64 / 1000.0)
}

fn epoch_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
fn epoch_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn redact(message: &str, key: &str, secret: &str) -> String {
    message
        .replace(key, "[REDACTED]")
        .replace(secret, "[REDACTED]")
        .chars()
        .take(240)
        .collect()
}

#[cfg(test)]
mod binance_ws_tests {
    use super::*;

    fn sample_pair() -> MarketPair {
        MarketPair {
            polymarket: Market {
                key: "btc-updown-5m-1000".into(),
                start_epoch: 1000.0,
                end_epoch: 1300.0,
                up_token: "1".into(),
                down_token: "2".into(),
                up_market_id: None,
                down_market_id: None,
                condition_id: Some("0x01".into()),
            },
            binance: Market {
                key: "topic-1".into(),
                start_epoch: 1000.0,
                end_epoch: 1300.0,
                up_token: "b_up".into(),
                down_token: "b_down".into(),
                up_market_id: Some("m1".into()),
                down_market_id: Some("m1".into()),
                condition_id: None,
            },
            start_skew_seconds: 0.0,
        }
    }

    #[tokio::test]
    async fn handles_command_acks_arrays_and_orderbooks() {
        let pair = sample_pair();
        let outcomes = HashMap::from([("m1".to_owned(), "UP")]);
        let (tx, mut rx) = mpsc::channel(16);
        let mut last_ms = HashMap::new();

        // Command ACK with non-JSON "SUCCESS" data must not error.
        parse_binance_ws(
            r#"{"type":"COMMAND","code":"000000","data":"SUCCESS"}"#,
            &pair,
            &outcomes,
            true,
            &mut last_ms,
            &tx,
        )
        .await
        .unwrap();

        // Plain PONG must not error.
        parse_binance_ws("PONG", &pair, &outcomes, true, &mut last_ms, &tx)
            .await
            .unwrap();

        // Non-zero command code must surface COMMAND_FAILED for reconnect.
        let err = parse_binance_ws(
            r#"{"type":"COMMAND","code":"100001","data":"INVALID_KEY"}"#,
            &pair,
            &outcomes,
            true,
            &mut last_ms,
            &tx,
        )
        .await
        .unwrap_err();
        assert!(err.starts_with("COMMAND_FAILED"));

        // Array envelope with stringified JSON orderbook emits UP + complementary DOWN.
        let frame = r#"[{"type":"DATA","data":"{\"msgType\":\"orderbook\",\"marketId\":\"m1\",\"updateTimestampMs\":1700000000000,\"bids\":[[\"0.45\",\"10\"]],\"asks\":[[\"0.55\",\"12\"]]}"}]"#;
        parse_binance_ws(frame, &pair, &outcomes, true, &mut last_ms, &tx)
            .await
            .unwrap();
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_ok());
    }
}
