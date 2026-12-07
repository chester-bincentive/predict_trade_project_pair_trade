use std::collections::{HashMap, VecDeque};
use std::path::Path;

use rusqlite::{Connection, params};
use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub struct FeatureSettings {
    pub bucket_seconds: u32,
    pub spread_window: usize,
    pub rv_window: usize,
    pub min_history: usize,
    pub min_ou_history: usize,
    pub min_rv_history: usize,
    pub ou_entry_threshold: f64,
    pub min_market_time_left_seconds: f64,
}

struct Rv10 {
    bucket: Option<usize>,
    last: Option<(f64, f64)>,
    deltas: VecDeque<(f64, f64)>,
    sum_squares: f64,
}

impl Rv10 {
    fn new() -> Self {
        Self {
            bucket: None,
            last: None,
            deltas: VecDeque::new(),
            sum_squares: 0.0,
        }
    }

    fn update(&mut self, at: f64, bucket: usize, spread: f64) -> Option<f64> {
        if self.bucket != Some(bucket) {
            self.bucket = Some(bucket);
            self.last = None;
            self.deltas.clear();
            self.sum_squares = 0.0;
        }
        if let Some((previous_at, previous_spread)) = self.last {
            let gap = at - previous_at;
            if (0.0..=10.0 + 1e-9).contains(&gap) {
                let change = spread - previous_spread;
                let square = change * change;
                self.deltas.push_back((at, square));
                self.sum_squares += square;
            }
        }
        while self
            .deltas
            .front()
            .is_some_and(|(time, _)| *time < at - 10.0)
        {
            if let Some((_, square)) = self.deltas.pop_front() {
                self.sum_squares -= square;
            }
        }
        self.last = Some((at, spread));
        (!self.deltas.is_empty()).then(|| self.sum_squares.max(0.0).sqrt())
    }
}

struct BucketCalibration {
    ou: (Option<f64>, Option<f64>, Option<f64>, &'static str),
    spread_mean_sd: Option<(f64, f64)>,
    spread_count: usize,
    rv_q90: Option<f64>,
    rv_count: usize,
}

struct MarketCalibration {
    history_ready: bool,
    history_counts: Vec<usize>,
    buckets: Vec<BucketCalibration>,
}

pub struct FeatureEngine {
    calibration: Option<MarketCalibration>,
    db: Connection,
    settings: FeatureSettings,
    bucket_count: usize,
    current_key: Option<String>,
    current_end: f64,
    spread_samples: HashMap<usize, Vec<f64>>,
    rv_samples: HashMap<usize, Vec<f64>>,
    rv10: Rv10,
}

impl FeatureEngine {
    pub fn open(
        path: impl AsRef<Path>,
        history_source: Option<&Path>,
        settings: FeatureSettings,
    ) -> Result<Self, String> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("create calibration directory: {error}"))?;
        }
        let db = Connection::open(path)
            .map_err(|error| format!("open calibration database: {error}"))?;
        db.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(|error| error.to_string())?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS bucket_history (
                market_key TEXT NOT NULL, market_end REAL NOT NULL, bucket INTEGER NOT NULL,
                median_spread REAL NOT NULL, sample_count INTEGER NOT NULL,
                PRIMARY KEY(market_key,bucket));
             CREATE INDEX IF NOT EXISTS bucket_history_window ON bucket_history(bucket,market_end DESC);
             CREATE TABLE IF NOT EXISTS bucket_rv_history (
                market_key TEXT NOT NULL, market_end REAL NOT NULL, bucket INTEGER NOT NULL,
                median_rv10 REAL NOT NULL, sample_count INTEGER NOT NULL,
                PRIMARY KEY(market_key,bucket));
             CREATE INDEX IF NOT EXISTS bucket_rv_history_window ON bucket_rv_history(bucket,market_end DESC);"
        ).map_err(|error| format!("initialize calibration tables: {error}"))?;
        if let Some(source) = history_source {
            copy_calibration(&db, source)?;
        }
        let bucket_count =
            (300 + settings.bucket_seconds.saturating_sub(1)) / settings.bucket_seconds.max(1);
        prune(
            &db,
            settings.spread_window,
            settings.rv_window,
            bucket_count as usize,
        )?;
        Ok(Self {
            db,
            calibration: None,
            settings,
            bucket_count: bucket_count as usize,
            current_key: None,
            current_end: 0.0,
            spread_samples: HashMap::new(),
            rv_samples: HashMap::new(),
            rv10: Rv10::new(),
        })
    }

    pub fn observe(
        &mut self,
        market_key: &str,
        start: f64,
        end: f64,
        captured_at: f64,
        spread: f64,
    ) -> Result<Value, String> {
        if !spread.is_finite() {
            return Err("spread is non-finite".into());
        }
        if self.current_key.as_deref() != Some(market_key) {
            self.finish_current()?;
            self.current_key = Some(market_key.to_owned());
            self.current_end = end;
            self.spread_samples.clear();
            self.rv_samples.clear();
            self.rv10 = Rv10::new();
            self.calibration = None;
        }
        if self.calibration.is_none() {
            self.calibration = Some(self.load_calibration(start)?);
        }
        let elapsed = (captured_at - start).max(0.0);
        let bucket = ((elapsed / self.settings.bucket_seconds.max(1) as f64).floor() as usize)
            .min(self.bucket_count.saturating_sub(1));
        self.spread_samples.entry(bucket).or_default().push(spread);
        let rv10 = self.rv10.update(captured_at, bucket, spread);
        if let Some(value) = rv10 {
            self.rv_samples.entry(bucket).or_default().push(value);
        }

        let calibration = self
            .calibration
            .as_ref()
            .expect("current market calibration loaded");
        let bucket_calibration = &calibration.buckets[bucket];
        let ou = bucket_calibration.ou;
        let ou_score =
            ou.0.zip(ou.1)
                .filter(|(_, sd)| *sd > 1e-12)
                .map(|(mean, sd)| (spread - mean) / sd);
        let seconds_left = (end - captured_at).max(0.0);
        let zscore = bucket_calibration
            .spread_mean_sd
            .and_then(|(mean, sd)| (sd > 1e-12).then_some((spread - mean) / sd));
        Ok(json!({
            "market_key": market_key, "captured_at": captured_at,
            "market_seconds_left": seconds_left,
            "min_market_time_left_seconds": self.settings.min_market_time_left_seconds,
            "history_ready": calibration.history_ready, "history_bucket_counts": calibration.history_counts,
            "min_history_markets": self.settings.min_history, "bucket": bucket,
            "spread": spread, "zscore": zscore, "ou_score": ou_score,
            "ou_mean": ou.0, "ou_stdev": ou.1, "ou_phi": ou.2, "ou_model": ou.3,
            "ou_history_count": bucket_calibration.spread_count, "min_ou_history_markets": self.settings.min_ou_history,
            "rv10": rv10, "rv_q90": bucket_calibration.rv_q90, "rv_history_count": bucket_calibration.rv_count,
            "min_rv_history_markets": self.settings.min_rv_history,
            "ou_entry_threshold": self.settings.ou_entry_threshold,
        }))
    }

    pub fn close_completed(&mut self, now: f64) -> Result<(), String> {
        if self.current_key.is_some() && self.current_end <= now {
            self.finish_current()?;
            self.current_key = None;
        }
        Ok(())
    }

    fn finish_current(&mut self) -> Result<(), String> {
        let Some(key) = self.current_key.as_deref() else {
            return Ok(());
        };
        let tx = self
            .db
            .transaction()
            .map_err(|error| format!("start calibration close transaction: {error}"))?;
        for (bucket, samples) in &self.spread_samples {
            if samples.len() < 5 {
                continue;
            }
            tx.execute(
                "INSERT OR IGNORE INTO bucket_history VALUES (?1,?2,?3,?4,?5)",
                params![
                    key,
                    self.current_end,
                    *bucket as i64,
                    median(samples),
                    samples.len() as i64
                ],
            )
            .map_err(|error| format!("write spread history: {error}"))?;
        }
        for (bucket, samples) in &self.rv_samples {
            if samples.is_empty() {
                continue;
            }
            tx.execute(
                "INSERT OR IGNORE INTO bucket_rv_history VALUES (?1,?2,?3,?4,?5)",
                params![
                    key,
                    self.current_end,
                    *bucket as i64,
                    median(samples),
                    samples.len() as i64
                ],
            )
            .map_err(|error| format!("write RV10 history: {error}"))?;
        }
        tx.commit()
            .map_err(|error| format!("commit calibration history: {error}"))?;
        prune(
            &self.db,
            self.settings.spread_window,
            self.settings.rv_window,
            self.bucket_count,
        )
    }

    fn load_calibration(&self, before: f64) -> Result<MarketCalibration, String> {
        let mut buckets = Vec::with_capacity(self.bucket_count);
        for bucket in 0..self.bucket_count {
            let spread = self.history_values(bucket, before, self.settings.spread_window)?;
            let rv = self.rv_values(bucket, before, self.settings.rv_window)?;
            buckets.push(BucketCalibration {
                ou: ou_stats(bucket, &spread),
                spread_mean_sd: spread_rows_mean_sd(&spread),
                spread_count: spread.len(),
                rv_q90: if rv.len() >= self.settings.min_rv_history {
                    percentile(&rv, 90.0)
                } else {
                    None
                },
                rv_count: rv.len(),
            });
        }
        let history_counts: Vec<_> = buckets.iter().map(|bucket| bucket.spread_count).collect();
        let history_ready = history_counts
            .iter()
            .all(|count| *count >= self.settings.min_history);
        Ok(MarketCalibration {
            history_ready,
            history_counts,
            buckets,
        })
    }

    fn history_values(&self, bucket: usize, before: f64, limit: usize) -> Result<Vec<f64>, String> {
        let mut stmt = self.db.prepare("SELECT median_spread FROM bucket_history WHERE bucket=?1 AND market_end<=?2 ORDER BY market_end DESC LIMIT ?3")
            .map_err(|error| format!("prepare spread history query: {error}"))?;
        let mut values = stmt
            .query_map(params![bucket as i64, before, limit as i64], |row| {
                row.get::<_, f64>(0)
            })
            .map_err(|error| format!("query spread history: {error}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("read spread history: {error}"))?;
        values.reverse();
        Ok(values)
    }

    fn rv_values(&self, bucket: usize, before: f64, limit: usize) -> Result<Vec<f64>, String> {
        let mut stmt = self.db.prepare("SELECT median_rv10 FROM bucket_rv_history WHERE bucket=?1 AND market_end<=?2 ORDER BY market_end DESC LIMIT ?3")
            .map_err(|error| format!("prepare RV history query: {error}"))?;
        stmt.query_map(params![bucket as i64, before, limit as i64], |row| {
            row.get::<_, f64>(0)
        })
        .map_err(|error| format!("query RV history: {error}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("read RV history: {error}"))
    }
}

fn copy_calibration(dest: &Connection, source_path: &Path) -> Result<(), String> {
    if !source_path.exists() {
        return Ok(());
    }
    let source =
        Connection::open_with_flags(source_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|error| format!("open history source read-only: {error}"))?;
    for (table, value_column) in [
        ("bucket_history", "median_spread"),
        ("bucket_rv_history", "median_rv10"),
    ] {
        let exists: bool = source
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [table],
                |row| row.get(0),
            )
            .map_err(|error| format!("check source table {table}: {error}"))?;
        if !exists {
            continue;
        }
        let sql =
            format!("SELECT market_key,market_end,bucket,{value_column},sample_count FROM {table}");
        let mut stmt = source
            .prepare(&sql)
            .map_err(|error| format!("prepare source {table}: {error}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, f64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, f64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .map_err(|error| format!("query source {table}: {error}"))?;
        for row in rows {
            let (key, end, bucket, value, count) =
                row.map_err(|error| format!("read source {table}: {error}"))?;
            let insert = format!(
                "INSERT OR IGNORE INTO {table}(market_key,market_end,bucket,{value_column},sample_count) VALUES (?1,?2,?3,?4,?5)"
            );
            dest.execute(&insert, params![key, end, bucket, value, count])
                .map_err(|error| format!("copy source {table}: {error}"))?;
        }
    }
    Ok(())
}

fn prune(
    db: &Connection,
    spread_window: usize,
    rv_window: usize,
    bucket_count: usize,
) -> Result<(), String> {
    for (table, limit) in [
        ("bucket_history", spread_window),
        ("bucket_rv_history", rv_window),
    ] {
        for bucket in 0..bucket_count {
            let sql = format!(
                "DELETE FROM {table} WHERE bucket=?1 AND market_key NOT IN (SELECT market_key FROM {table} WHERE bucket=?1 ORDER BY market_end DESC,market_key DESC LIMIT ?2)"
            );
            db.execute(&sql, params![bucket, limit as i64])
                .map_err(|error| format!("prune {table}: {error}"))?;
        }
    }
    Ok(())
}

fn median(values: &[f64]) -> f64 {
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    let mid = ordered.len() / 2;
    if ordered.len() % 2 == 0 {
        (ordered[mid - 1] + ordered[mid]) / 2.0
    } else {
        ordered[mid]
    }
}

fn percentile(values: &[f64], percentile: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    let position = (ordered.len() - 1) as f64 * percentile / 100.0;
    let low = position.floor() as usize;
    let high = position.ceil() as usize;
    Some(ordered[low] + (ordered[high] - ordered[low]) * (position - low as f64))
}

fn spread_rows_mean_sd(values: &[f64]) -> Option<(f64, f64)> {
    if values.len() < 2 {
        return None;
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let variance = values
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (values.len() - 1) as f64;
    Some((mean, variance.max(0.0).sqrt()))
}

fn ou_stats(
    bucket: usize,
    values: &[f64],
) -> (Option<f64>, Option<f64>, Option<f64>, &'static str) {
    let Some((fallback_mean, fallback_sd)) = spread_rows_mean_sd(values) else {
        return (None, None, None, "unavailable");
    };
    if bucket == 0 {
        return (
            Some(fallback_mean),
            Some(fallback_sd),
            None,
            "unconditional_z",
        );
    }
    if values.len() < 4 {
        return (Some(fallback_mean), Some(fallback_sd), None, "z_fallback");
    }
    let x = &values[..values.len() - 1];
    let y = &values[1..];
    let mean_x = x.iter().sum::<f64>() / x.len() as f64;
    let mean_y = y.iter().sum::<f64>() / y.len() as f64;
    let covariance = x
        .iter()
        .zip(y)
        .map(|(a, b)| (a - mean_x) * (b - mean_y))
        .sum::<f64>();
    let variance_x = x.iter().map(|a| (a - mean_x).powi(2)).sum::<f64>();
    if variance_x <= 1e-14 {
        return (Some(fallback_mean), Some(fallback_sd), None, "z_fallback");
    }
    let phi = covariance / variance_x;
    if !phi.is_finite() || phi.abs() >= 0.999 {
        return (Some(fallback_mean), Some(fallback_sd), None, "z_fallback");
    }
    let intercept = mean_y - phi * mean_x;
    let mean = intercept / (1.0 - phi);
    let sse = x
        .iter()
        .zip(y)
        .map(|(a, b)| (b - intercept - phi * a).powi(2))
        .sum::<f64>();
    let innovation = (sse / (x.len().saturating_sub(2).max(1)) as f64).sqrt();
    let sd = innovation / (1.0 - phi * phi).sqrt();
    if !mean.is_finite() || !sd.is_finite() || sd <= 1e-12 {
        return (Some(fallback_mean), Some(fallback_sd), None, "z_fallback");
    }
    (Some(mean), Some(sd), Some(phi), "ar1_stationary")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calibration_is_reused_until_the_market_changes() {
        let settings = FeatureSettings {
            bucket_seconds: 300,
            spread_window: 10,
            rv_window: 10,
            min_history: 2,
            min_ou_history: 2,
            min_rv_history: 2,
            ou_entry_threshold: 3.0,
            min_market_time_left_seconds: 60.0,
        };
        let mut engine = FeatureEngine::open(":memory:", None, settings).unwrap();
        for (key, time, value) in [("a", 20.0, 0.01), ("b", 50.0, 0.03)] {
            engine
                .db
                .execute(
                    "INSERT INTO bucket_history VALUES (?1,?2,0,?3,5)",
                    params![key, time, value],
                )
                .unwrap();
            engine
                .db
                .execute(
                    "INSERT INTO bucket_rv_history VALUES (?1,?2,0,?3,5)",
                    params![key, time, value],
                )
                .unwrap();
        }
        let first = engine
            .observe("current", 100.0, 400.0, 101.0, 0.02)
            .unwrap();
        assert_eq!(first["ou_history_count"], 2);
        let first_q90 = first["rv_q90"].as_f64().unwrap();
        engine
            .db
            .execute("INSERT INTO bucket_rv_history VALUES ('c',90,0,0.5,5)", [])
            .unwrap();
        let same = engine
            .observe("current", 100.0, 400.0, 102.0, 0.03)
            .unwrap();
        assert_eq!(same["rv_q90"].as_f64(), Some(first_q90));
        let next = engine.observe("next", 400.0, 700.0, 401.0, 0.03).unwrap();
        assert!(next["rv_q90"].as_f64().unwrap() > first_q90);
    }
}
