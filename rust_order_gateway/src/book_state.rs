use std::collections::HashMap;

use crate::market_data::{BookPayload, BookUpdate, Level};

#[derive(Clone, Debug)]
pub struct BookState {
    pub venue: String,
    pub market_key: String,
    pub token_id: String,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub received_epoch: f64,
    pub source_epoch: Option<f64>,
}

impl BookState {
    pub fn best_bid(&self) -> Option<&Level> {
        self.bids.first()
    }
    pub fn best_ask(&self) -> Option<&Level> {
        self.asks.first()
    }
    pub fn mid(&self) -> Option<f64> {
        Some((self.best_bid()?.price + self.best_ask()?.price) / 2.0)
    }
    pub fn age_seconds(&self, now: f64) -> f64 {
        (now - self.source_epoch.unwrap_or(self.received_epoch)).max(0.0)
    }
}

#[derive(Default)]
pub struct BookCache {
    books: HashMap<(String, String), BookState>,
}

impl BookCache {
    pub fn apply(&mut self, update: BookUpdate) -> Option<BookState> {
        let key = (update.venue.to_owned(), update.outcome.to_owned());
        match update.payload {
            BookPayload::Snapshot { bids, asks } => {
                let mut state = BookState {
                    venue: update.venue.to_owned(),
                    market_key: update.market_key,
                    token_id: update.token_id,
                    bids,
                    asks,
                    received_epoch: update.received_epoch,
                    source_epoch: update.source_epoch,
                };
                sort_levels(&mut state.bids, true);
                sort_levels(&mut state.asks, false);
                self.books.insert(key.clone(), state);
            }
            BookPayload::Delta(changes) => {
                let state = self.books.get_mut(&key)?;
                if state.market_key != update.market_key || state.token_id != update.token_id {
                    return None;
                }
                // A late delta must not roll a newer local book backwards.
                if update
                    .source_epoch
                    .zip(state.source_epoch)
                    .is_some_and(|(new, old)| new + 1e-9 < old)
                {
                    return Some(state.clone());
                }
                for change in changes {
                    let levels = match change.side.as_str() {
                        "BUY" | "BID" => &mut state.bids,
                        "SELL" | "ASK" => &mut state.asks,
                        _ => continue,
                    };
                    if let Some(index) = levels
                        .iter()
                        .position(|level| (level.price - change.price).abs() < 1e-9)
                    {
                        if change.size <= 0.0 {
                            levels.remove(index);
                        } else {
                            levels[index].size = change.size;
                        }
                    } else if change.size > 0.0 {
                        levels.push(Level {
                            price: change.price,
                            size: change.size,
                        });
                    }
                }
                sort_levels(&mut state.bids, true);
                sort_levels(&mut state.asks, false);
                state.received_epoch = update.received_epoch;
                // A missing exchange timestamp is not evidence that the old
                // timestamp still applies. Fall back to this update's receive
                // time when freshness is computed.
                state.source_epoch = update.source_epoch;
            }
        }
        self.books.get(&key).cloned()
    }

    pub fn get(&self, venue: &str, outcome: &str) -> Option<&BookState> {
        self.books.get(&(venue.to_owned(), outcome.to_owned()))
    }
}

fn sort_levels(levels: &mut Vec<Level>, descending: bool) {
    levels.retain(|level| {
        level.price.is_finite()
            && level.size.is_finite()
            && level.price > 0.0
            && level.price < 1.0
            && level.size > 0.0
    });
    levels.sort_by(|a, b| {
        if descending {
            b.price.total_cmp(&a.price)
        } else {
            a.price.total_cmp(&b.price)
        }
    });
    levels.dedup_by(|a, b| (a.price - b.price).abs() < 1e-9);
    levels.truncate(50);
}
