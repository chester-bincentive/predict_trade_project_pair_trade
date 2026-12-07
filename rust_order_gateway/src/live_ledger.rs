use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

const DB_QUEUE_CAPACITY: usize = 2048;

pub struct LiveLedger {
    path: PathBuf,
    sender: mpsc::Sender<Command>,
}

enum Command {
    PersistUserEvent {
        event: Value,
        reply: oneshot::Sender<Result<(), String>>,
    },
}

impl LiveLedger {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|error| {
                format!("create live ledger directory {}: {error}", parent.display())
            })?;
        }
        let (sender, mut receiver) = mpsc::channel::<Command>(DB_QUEUE_CAPACITY);
        let (ready_sender, ready_receiver) = oneshot::channel::<Result<(), String>>();
        let actor_path = path.clone();
        tokio::task::spawn_blocking(move || {
            let opened = Connection::open(&actor_path)
                .map_err(|error| format!("open live ledger {}: {error}", actor_path.display()))
                .and_then(|connection| initialize(&connection).map(|()| connection));
            let mut connection = match opened {
                Ok(connection) => {
                    let _ = ready_sender.send(Ok(()));
                    connection
                }
                Err(error) => {
                    let _ = ready_sender.send(Err(error));
                    return;
                }
            };
            while let Some(command) = receiver.blocking_recv() {
                match command {
                    Command::PersistUserEvent { event, reply } => {
                        let result = persist_event(&mut connection, &event);
                        let _ = reply.send(result);
                    }
                }
            }
        });
        ready_receiver
            .await
            .map_err(|_| "live ledger actor stopped during startup".to_owned())??;
        Ok(Self { path, sender })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn persist_user_event(&self, event: Value) -> Result<(), String> {
        let (reply, response) = oneshot::channel();
        self.sender
            .send(Command::PersistUserEvent { event, reply })
            .await
            .map_err(|_| "live ledger actor is unavailable".to_owned())?;
        response
            .await
            .map_err(|_| "live ledger actor dropped the write result".to_owned())?
    }
}

fn initialize(connection: &Connection) -> Result<(), String> {
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(|error| format!("set live ledger busy timeout: {error}"))?;
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=NORMAL;
         CREATE TABLE IF NOT EXISTS live_exchange_events (
            event_key TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            order_id TEXT,
            trade_id TEXT,
            condition_id TEXT,
            asset_id TEXT,
            status TEXT,
            event_at REAL,
            received_at REAL NOT NULL,
            payload_json TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS live_exchange_events_order
            ON live_exchange_events(order_id, received_at);
         CREATE INDEX IF NOT EXISTS live_exchange_events_trade
            ON live_exchange_events(trade_id, received_at);
         CREATE TABLE IF NOT EXISTS live_order_trade_fills (
            trade_id TEXT NOT NULL,
            order_id TEXT NOT NULL,
            condition_id TEXT,
            asset_id TEXT,
            side TEXT,
            size TEXT NOT NULL,
            price TEXT NOT NULL,
            status TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'UNKNOWN',
            matched_at REAL,
            updated_at REAL NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY(trade_id, order_id)
         );
         CREATE INDEX IF NOT EXISTS live_order_trade_fills_order
            ON live_order_trade_fills(order_id, status, matched_at);",
        )
        .map_err(|error| format!("initialize live ledger schema: {error}"))
}

fn persist_event(connection: &mut Connection, event: &Value) -> Result<(), String> {
    let event_type = event
        .get("event_type")
        .and_then(Value::as_str)
        .ok_or_else(|| "User WS event omitted event_type".to_owned())?;
    let payload = event
        .get("payload")
        .ok_or_else(|| "User WS event omitted payload".to_owned())?;
    let entity_type = match event_type {
        "order" => "ORDER",
        "trade" => "TRADE",
        _ => return Ok(()),
    };
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("User WS {entity_type} event omitted id"))?;
    let raw_status = payload
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("UNKNOWN");
    let status = normalize_trade_status(raw_status);
    let revision = payload
        .get("last_update")
        .or_else(|| payload.get("timestamp"))
        .or_else(|| payload.get("matchtime"))
        .map(value_text)
        .unwrap_or_else(|| "none".to_owned());
    let amount_revision = payload
        .get("size")
        .or_else(|| payload.get("size_matched"))
        .map(value_text)
        .unwrap_or_default();
    let source = event
        .get("source")
        .and_then(Value::as_str)
        .unwrap_or("USER_WS");
    let base_event_key =
        format!("{source}:{entity_type}:{id}:{status}:{revision}:{amount_revision}");
    let mut order_ids = Vec::<String>::new();
    if entity_type == "ORDER" {
        order_ids.push(id.to_owned());
    } else {
        order_ids.extend(
            payload
                .get("taker_order_id")
                .and_then(Value::as_str)
                .map(str::to_owned),
        );
        if let Some(makers) = payload.get("maker_orders").and_then(Value::as_array) {
            order_ids.extend(makers.iter().filter_map(|maker| {
                maker
                    .get("order_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }));
        }
        order_ids.sort();
        order_ids.dedup();
    }
    if order_ids.is_empty() {
        order_ids.push(String::new());
    }
    let trade_id = (entity_type == "TRADE").then(|| id.to_owned());
    let condition_id = payload
        .get("market")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let asset_id = payload
        .get("asset_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let event_at = payload
        .get("last_update")
        .or_else(|| payload.get("matchtime"))
        .or_else(|| payload.get("timestamp"))
        .and_then(value_epoch_seconds);
    let received_at = event
        .get("ws_received_at_epoch")
        .and_then(value_epoch_seconds)
        .unwrap_or(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|error| format!("system clock before UNIX epoch: {error}"))?
                .as_secs_f64(),
        );
    let status_updated_at = payload
        .get("last_update")
        .or_else(|| payload.get("updated_at"))
        .or_else(|| payload.get("timestamp"))
        .and_then(value_epoch_seconds)
        .unwrap_or(received_at);
    let payload_json = serde_json::to_string(event)
        .map_err(|error| format!("serialize User WS event: {error}"))?;
    let transaction = connection
        .transaction()
        .map_err(|error| format!("begin User WS ledger transaction: {error}"))?;
    for order_id in order_ids {
        let event_key = format!(
            "{base_event_key}:{}",
            if order_id.is_empty() {
                "unassociated"
            } else {
                &order_id
            }
        );
        let order_id = if order_id.is_empty() {
            None
        } else {
            Some(order_id)
        };
        transaction
            .execute(
                "INSERT OR IGNORE INTO live_exchange_events
             (event_key, source, entity_type, order_id, trade_id, condition_id, asset_id,
              status, event_at, received_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    event_key,
                    source,
                    entity_type,
                    order_id,
                    trade_id,
                    condition_id,
                    asset_id,
                    status,
                    event_at,
                    received_at,
                    payload_json
                ],
            )
            .map_err(|error| format!("persist User WS {entity_type} event: {error}"))?;
    }

    // Commit the raw WS trade event and its deduplicated per-order fill rows
    // together. The runtime can project shares immediately, and restart can
    // recover the same trade_id/order_id fills before its REST reconciliation.
    if entity_type == "TRADE" {
        let taker_side = payload
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_uppercase();
        let top_asset = asset_id.as_deref().unwrap_or("");
        let mut fill_rows = Vec::<(String, String, String, String, String)>::new();
        if let (Some(order_id), Some(size), Some(price)) = (
            payload.get("taker_order_id").and_then(Value::as_str),
            payload.get("size").and_then(positive_number_text),
            payload.get("price").and_then(positive_number_text),
        ) {
            fill_rows.push((
                order_id.to_owned(),
                top_asset.to_owned(),
                taker_side.clone(),
                size,
                price,
            ));
        }
        if let Some(makers) = payload.get("maker_orders").and_then(Value::as_array) {
            for maker in makers {
                let Some(order_id) = maker
                    .get("order_id")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                else {
                    continue;
                };
                let Some(size) = maker
                    .get("matched_amount")
                    .or_else(|| maker.get("matchedAmount"))
                    .or_else(|| maker.get("size"))
                    .and_then(positive_number_text)
                else {
                    continue;
                };
                let Some(price) = maker
                    .get("price")
                    .or_else(|| payload.get("price"))
                    .and_then(positive_number_text)
                else {
                    continue;
                };
                let maker_side = maker
                    .get("side")
                    .and_then(Value::as_str)
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| match taker_side.as_str() {
                        "BUY" => "SELL".to_owned(),
                        "SELL" => "BUY".to_owned(),
                        _ => String::new(),
                    });
                let maker_asset = maker
                    .get("asset_id")
                    .or_else(|| maker.get("assetId"))
                    .and_then(Value::as_str)
                    .unwrap_or(top_asset)
                    .to_owned();
                fill_rows.push((order_id.to_owned(), maker_asset, maker_side, size, price));
            }
        }
        let matched_at = payload
            .get("matchtime")
            .or_else(|| payload.get("matched_at"))
            .and_then(value_epoch_seconds)
            .unwrap_or(received_at);
        for (order_id, fill_asset, fill_side, size, price) in fill_rows {
            let fill_payload = json!({
                "trade_id":id,"order_id":order_id,"asset_id":fill_asset,
                "side":fill_side,"size":size,"price":price,"status":status
            })
            .to_string();
            transaction
                .execute(
                    "INSERT INTO live_order_trade_fills
                     (trade_id,order_id,condition_id,asset_id,side,size,price,status,source,
                      matched_at,updated_at,payload_json)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
                     ON CONFLICT(trade_id,order_id) DO UPDATE SET
                        condition_id=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                           THEN excluded.condition_id ELSE live_order_trade_fills.condition_id END,
                        asset_id=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                      THEN excluded.asset_id ELSE live_order_trade_fills.asset_id END,
                        side=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                  THEN excluded.side ELSE live_order_trade_fills.side END,
                        size=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                  THEN excluded.size ELSE live_order_trade_fills.size END,
                        price=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                   THEN excluded.price ELSE live_order_trade_fills.price END,
                        status=CASE
                          WHEN UPPER(live_order_trade_fills.status) IN ('FAILED','CONFIRMED','TRADE_STATUS_FAILED','TRADE_STATUS_CONFIRMED')
                            THEN live_order_trade_fills.status
                          WHEN UPPER(excluded.status) IN ('FAILED','CONFIRMED','TRADE_STATUS_FAILED','TRADE_STATUS_CONFIRMED')
                            THEN excluded.status
                          WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                            THEN excluded.status
                          ELSE live_order_trade_fills.status END,
                        source=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                    THEN excluded.source ELSE live_order_trade_fills.source END,
                        matched_at=COALESCE(live_order_trade_fills.matched_at,excluded.matched_at),
                        updated_at=MAX(live_order_trade_fills.updated_at,excluded.updated_at),
                        payload_json=CASE WHEN excluded.updated_at >= live_order_trade_fills.updated_at
                                          THEN excluded.payload_json ELSE live_order_trade_fills.payload_json END",
                    params![
                        id,
                        order_id,
                        condition_id.as_deref(),
                        fill_asset,
                        fill_side,
                        size,
                        price,
                        status,
                        source,
                        matched_at,
                        status_updated_at,
                        fill_payload
                    ],
                )
                .map_err(|error| format!("persist User WS trade fill: {error}"))?;
        }
    }

    transaction
        .commit()
        .map_err(|error| format!("commit User WS ledger event: {error}"))
}

fn value_text(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn normalize_trade_status(status: &str) -> String {
    let upper = status.trim().to_ascii_uppercase();
    upper
        .strip_prefix("TRADE_STATUS_")
        .unwrap_or(&upper)
        .to_owned()
}

fn positive_number_text(value: &Value) -> Option<String> {
    let text = value_text(value);
    let number = text.parse::<f64>().ok()?;
    (number.is_finite() && number > 0.0).then_some(text)
}

fn value_epoch_seconds(value: &Value) -> Option<f64> {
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
        let timestamp = chrono::DateTime::parse_from_rfc3339(value.as_str()?).ok()?;
        timestamp.timestamp() as f64 + timestamp.timestamp_subsec_nanos() as f64 / 1_000_000_000.0
    };
    (epoch.is_finite() && epoch > 0.0).then_some(epoch)
}
