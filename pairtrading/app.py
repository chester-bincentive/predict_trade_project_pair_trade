from __future__ import annotations

import argparse
import asyncio
import csv
from collections import defaultdict
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import uuid

import httpx
from dotenv import load_dotenv

from .config import Settings
from .discord_pnl import DiscordPnLNotifier
from .feeds import FeedError, PairMarketFeed
from .live_execution import PolymarketLiveExecutor
from .models import Market
from .paper import demo
from .shadow import ShadowEngine
from .storage import Store
from .strategy import RollingCalibration


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BTC 5-minute Polymarket single-leg shadow-trading demo")
    parser.add_argument("mode", choices=("demo", "live", "import-history", "history-status", "clear-history", "report"), nargs="?", default="demo")
    parser.add_argument("--history-csv", type=Path, help="normalized closed-market bucket medians CSV")
    parser.add_argument("--duration-seconds", type=float, default=0.0, help="stop live shadow scan after N seconds; 0 runs until Ctrl+C")
    parser.add_argument("--execution-mode", choices=("paper", "live"), default=None,
                        help="execution mode for the live command; defaults to PAIR_TRADING_MODE")
    return parser.parse_args()


def _import_history(path: Path, store: Store, settings: Settings) -> int:
    required = {"market_key", "market_end_time", "bucket", "median_spread"}
    inserted = 0
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames is None or not required.issubset(reader.fieldnames):
            raise ValueError("CSV columns required: market_key,market_end_time,bucket,median_spread[,sample_count]")
        for row in reader:
            end = row["market_end_time"]
            try:
                end_epoch = float(end)
                if end_epoch > 100_000_000_000:
                    end_epoch /= 1000.0
            except ValueError:
                end_epoch = datetime.fromisoformat(end.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()
            bucket = int(row["bucket"])
            bucket_count = (300 + settings.bucket_seconds - 1) // settings.bucket_seconds
            if not 0 <= bucket < bucket_count:
                raise ValueError(f"bucket must be 0..{bucket_count - 1}, got {bucket}")
            store.save_history(row["market_key"], end_epoch, bucket, float(row["median_spread"]),
                               int(row.get("sample_count") or 1))
            inserted += 1
    return inserted


def _line(snapshot, message: str) -> str:
    elapsed = max(0.0, (snapshot.captured_at - snapshot.start_at).total_seconds())
    pu, bu = snapshot.book("polymarket", "UP"), snapshot.book("binance", "UP")
    def side(book, key):
        level = getattr(book, key)
        return "--" if level is None else f"{level.price:.3f}x{level.size:g}"
    spread = "--" if pu.mid is None or bu.mid is None else f"{pu.mid - bu.mid:+.4f}"
    return (f"{snapshot.captured_at.isoformat(timespec='seconds')}  {snapshot.market_key}  t={elapsed:5.1f}s "
            f"skew={snapshot.start_skew_seconds:.2f}s  PolyUP {side(pu, 'best_bid')}/{side(pu, 'best_ask')} "
            f"BinUP {side(bu, 'best_bid')}/{side(bu, 'best_ask')}  S={spread}  {message}")


LIVE_STATUS_LOG_INTERVAL_SECONDS = 60.0
LIVE_STATUS_CHANGE_LOG_INTERVAL_SECONDS = 5.0
_FEED_ERROR_URL_QUERY_RE = re.compile(r"""(https?://[^\s?'\"<>]+)\?[^\s'\"<>]*""", re.IGNORECASE)


def _status_log_key(message: str) -> str:
    if message.startswith("SKIP stale quotes:"):
        return "SKIP stale quotes"
    if message.startswith("DATA COLLECTION ONLY; insufficient closed-market history"):
        return "DATA COLLECTION ONLY; insufficient closed-market history"
    if message.startswith("DATA COLLECTION ONLY; bucket="):
        return message.split(" has ", 1)[0]
    if message.startswith(("SHADOW ENTRY pending", "LIVE ENTRY pending")):
        return message.split(";", 1)[0]
    for prefix in (
        "LIVE OPEN",
        "LIVE SINGLE-LEG EXPOSURE",
        "LIVE NO POSITION",
        "LIVE EXIT pending",
        "LIVE EXIT TRIGGER",
        "LIVE ENTRY",
        "LIVE CLOSED",
        "LIVE ORDER RESULT UNKNOWN",
        "LIVE POSITION UNRESOLVED",
        "LIVE UNRESOLVED",
        "SHADOW OPEN",
        "SHADOW SINGLE-LEG EXPOSURE",
        "SHADOW NO POSITION",
        "SHADOW EXIT pending",
    ):
        if message.startswith(prefix):
            return prefix
    if message.startswith("OPEN shadow trade"):
        return message.split(";", 1)[0]
    return message


class _LiveStatusLogger:
    """Keep live snapshots useful without logging every WebSocket update."""

    def __init__(self) -> None:
        self.last_key: str | None = None
        self.last_logged_at = 0.0

    def log(self, snapshot, message: str) -> None:
        now = time.monotonic()
        key = _status_log_key(message)
        changed = key != self.last_key
        heartbeat_due = now - self.last_logged_at >= LIVE_STATUS_LOG_INTERVAL_SECONDS
        important_change = changed and key.startswith((
            "LIVE ENTRY",
            "LIVE SINGLE-LEG",
            "LIVE OPEN",
            "LIVE EXIT",
            "LIVE CLOSED",
            "LIVE NO PAIR",
            "LIVE NO POSITION",
            "LIVE ORDER RESULT UNKNOWN",
            "LIVE POSITION UNRESOLVED",
            "LIVE UNRESOLVED",
            "SHADOW ENTRY",
            "SHADOW SINGLE-LEG",
            "SHADOW OPEN",
            "SHADOW EXIT",
            "SHADOW CLOSED",
            "SHADOW NO PAIR",
            "SHADOW NO POSITION",
            "SHADOW UNRESOLVED",
            "OPEN shadow trade",
        ))
        ordinary_change_due = changed and now - self.last_logged_at >= LIVE_STATUS_CHANGE_LOG_INTERVAL_SECONDS
        if self.last_key is None or heartbeat_due or important_change or ordinary_change_due:
            print(_line(snapshot, message), flush=True)
            self.last_key = key
            self.last_logged_at = now


class _FeedErrorLogger:
    """Collapse repeated identical feed errors while preserving recovery signals."""

    def __init__(self) -> None:
        self.last_key: str | None = None
        self.last_logged_at = 0.0

    def report(self, exc: Exception) -> None:
        now = time.monotonic()
        safe_message = _FEED_ERROR_URL_QUERY_RE.sub(r"\1?[query redacted]", str(exc))
        key = f"{type(exc).__name__}: {safe_message}"
        if key != self.last_key or now - self.last_logged_at >= LIVE_STATUS_LOG_INTERVAL_SECONDS:
            print(f"FEED ERROR ({type(exc).__name__}): {safe_message}; retrying", flush=True)
            self.last_key = key
            self.last_logged_at = now

    def recovered(self) -> None:
        if self.last_key is not None:
            print("FEED RECOVERED; live market data resumed.", flush=True)
            self.last_key = None
            self.last_logged_at = 0.0


async def _run_live_exit_watchdog(
    engine: ShadowEngine,
    feed: PairMarketFeed,
    settings: Settings,
) -> None:
    """Drive live max-hold and sell retries without waiting for Binance books."""
    last_error_key: str | None = None
    last_error_at = 0.0
    while True:
        deadline = engine.next_live_exit_wakeup_epoch()
        now = time.time()
        if deadline is None or deadline > now:
            delay = 0.25 if deadline is None else min(0.25, max(0.01, deadline - now))
            await asyncio.sleep(delay)
            continue
        try:
            status = await engine.process_live_exit_due(feed.current_polymarket_market())
            if status and not status.startswith("LIVE EXIT pending"):
                print(status, flush=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error_key = type(exc).__name__
            if error_key != last_error_key or time.monotonic() - last_error_at >= 60.0:
                print(f"LIVE EXIT WATCHDOG ERROR ({error_key}); retrying", flush=True)
                last_error_key = error_key
                last_error_at = time.monotonic()
        else:
            last_error_key = None
            last_error_at = 0.0
        await asyncio.sleep(min(0.25, max(0.05, settings.live_retry_interval_seconds / 4.0)))


async def _run_live_order_reconciliation_watchdog(
    engine: ShadowEngine,
    settings: Settings,
) -> None:
    """Reconcile persisted GTC entries and ambiguous FAKs without market books."""
    last_error_key: str | None = None
    last_error_at = 0.0
    while True:
        try:
            await engine.process_live_entry_reconciliation_due()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error_key = type(exc).__name__
            if error_key != last_error_key or time.monotonic() - last_error_at >= 60.0:
                print(f"LIVE ORDER RECONCILIATION WATCHDOG ERROR ({error_key}); retrying", flush=True)
                last_error_key = error_key
                last_error_at = time.monotonic()
        else:
            last_error_key = None
            last_error_at = 0.0
        await asyncio.sleep(min(0.25, max(0.05, settings.live_retry_interval_seconds / 4.0)))


class _EventLoopHeartbeatWatchdog:
    """Observe event-loop progress from another thread so a blocked loop is still visible."""

    def __init__(self, *, stale_after_seconds: float = 2.0) -> None:
        self._stale_after_seconds = float(stale_after_seconds)
        self._last_beat = time.monotonic()
        self._stop_event = threading.Event()
        self._thread = threading.Thread(
            target=self._watch, name="live-event-loop-heartbeat-watchdog", daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def beat(self) -> None:
        self._last_beat = time.monotonic()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _watch(self) -> None:
        stalled = False
        last_report = 0.0
        while not self._stop_event.wait(0.5):
            now = time.monotonic()
            lag = now - self._last_beat
            if lag >= self._stale_after_seconds:
                if not stalled or now - last_report >= 60.0:
                    print(
                        f"CRITICAL EVENT LOOP STALLED lag_seconds={lag:.1f}; "
                        "live order and WebSocket tasks may be delayed",
                        flush=True,
                    )
                    last_report = now
                stalled = True
            elif stalled:
                print(f"EVENT LOOP RECOVERED lag_seconds={lag:.1f}", flush=True)
                stalled = False


async def _run_event_loop_lag_monitor(
    store: Store, run_id: str,
    heartbeat_watchdog: _EventLoopHeartbeatWatchdog | None = None,
) -> None:
    """Persist long event-loop stalls that can delay live reconciliation work."""
    loop = asyncio.get_running_loop()
    interval = 0.25
    threshold = 0.5
    expected = loop.time() + interval
    while True:
        await asyncio.sleep(max(0.0, expected - loop.time()))
        observed = loop.time()
        if heartbeat_watchdog is not None:
            heartbeat_watchdog.beat()
        lag_ms = max(0.0, observed - expected) * 1000.0
        if lag_ms >= threshold * 1000.0:
            details = {"lag_ms": round(lag_ms, 3),
                       "monitor_interval_ms": int(interval * 1000),
                       "threshold_ms": int(threshold * 1000),
                       "observed_epoch": time.time()}
            print(f"EVENT LOOP LAG DETECTED lag_ms={lag_ms:.1f}", flush=True)
            try:
                store.record_runtime_event(
                    run_id=run_id, event_type="event_loop_lag_detected",
                    venue="polymarket", details=details,
                )
            except Exception as exc:
                print(f"EVENT LOOP LAG RECORD ERROR ({type(exc).__name__})", flush=True)
        expected = observed + interval


def _rust_runtime_binary() -> Path:
    configured = __import__("os").environ.get("PAIR_RUST_ORDER_GATEWAY_BIN", "").strip()
    if configured:
        path = Path(configured).expanduser()
        return path if path.is_absolute() else Path(__file__).resolve().parents[1] / path
    root = Path(__file__).resolve().parents[1]
    executable = "pair_order_gateway.exe" if __import__("sys").platform == "win32" else "pair_order_gateway"
    release = root / "rust_order_gateway" / "target" / "release" / executable
    debug = root / "rust_order_gateway" / "target" / "debug" / executable
    return release if release.is_file() else debug


async def _run_rust_live_runtime(duration: float) -> None:
    """Launch the Rust-owned live runtime; this Python process only bootstraps it."""
    import os

    order_engine = os.environ.get("PAIR_LIVE_ORDER_ENGINE", "rust").strip().casefold()
    if order_engine != "rust":
        raise ValueError("live execution requires PAIR_LIVE_ORDER_ENGINE=rust")
    binary = _rust_runtime_binary()
    if not binary.is_file():
        raise FileNotFoundError(
            f"Rust runtime binary is missing at {binary}; build rust_order_gateway first"
        )
    child_env = dict(os.environ)
    if not child_env.get("POLYMARKET_PRIVATE_KEY", "").strip():
        try:
            from .live_execution import fetch_private_key
            child_env["POLYMARKET_PRIVATE_KEY"] = fetch_private_key()
        except Exception as exc:
            raise RuntimeError(
                "Rust live runtime needs POLYMARKET_PRIVATE_KEY or a working credstore lookup"
            ) from exc
    if duration > 0:
        child_env["PAIR_RUNTIME_DURATION_SECONDS"] = str(duration)
    else:
        child_env.pop("PAIR_RUNTIME_DURATION_SECONDS", None)
    child_env["PAIR_TRADING_MODE"] = "live"
    child_env["PAIR_RUST_RUNTIME_OWNER"] = "1"
    print(
        "RUST LIVE RUNTIME | Rust owns WebSocket feeds, calibration, orders, "
        "position state, reconciliation and exits; Python is the persistent strategy worker.",
        flush=True,
    )
    process = await asyncio.create_subprocess_exec(
        str(binary), "runtime", env=child_env,
    )
    try:
        return_code = await process.wait()
    except asyncio.CancelledError:
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
        raise
    if return_code != 0:
        raise RuntimeError(f"Rust live runtime exited with status {return_code}")


async def _live(settings: Settings, duration: float, execution_mode: str = "paper") -> None:
    if execution_mode not in {"paper", "live"}:
        raise ValueError("execution mode must be paper or live")
    if execution_mode == "live":
        await _run_rust_live_runtime(duration)
        return
    db_path = settings.live_db_path if execution_mode == "live" else settings.db_path
    store = Store(db_path)
    if execution_mode == "live":
        copied_spread, copied_rv = store.copy_calibration_from(
            settings.db_path,
            spread_window=settings.history_window_markets,
            rv_window=settings.rv_history_window_markets,
        )
        print(f"Copied calibration summaries to live ledger: spread={copied_spread}, RV10={copied_rv}.")
    run_id = uuid.uuid4().hex
    start = time.monotonic()
    store.record_runtime_event(
        run_id=run_id, event_type="run_started",
        details={
            "mode": "live_real_orders" if execution_mode == "live" else "live_shadow",
            "ou_entry_threshold": settings.ou_entry_threshold,
            "ou_exit_threshold": settings.ou_exit_threshold,
            "min_ou_history_markets": settings.min_ou_history_markets,
            "spread_history_window_markets": settings.history_window_markets,
            "min_history_markets": settings.min_history_markets,
            "rv_history_window_markets": settings.rv_history_window_markets,
            "min_rv_history_markets": settings.min_rv_history_markets,
            "min_market_time_left_seconds": settings.min_market_time_left_seconds,
            "max_hold_seconds": settings.max_hold_seconds,
            "execution_mode": "polymarket_only",
            "trading_mode": execution_mode,
            "shares_per_order": settings.min_shares,
            "fee_coefficient": settings.taker_fee_coefficient,
            "max_quote_age_seconds": settings.max_quote_age_seconds,
            "order_delay_ms": {"polymarket": 0 if execution_mode == "live" else
                                settings.poly_order_network_ms + settings.poly_order_api_ms},
            "live_buy_order_type": (
                f"pre-signed GTC limit; target {settings.min_shares:g} shares; "
                f"limit=memory best ask+{settings.live_buy_price_offset_ticks} ticks"
                if execution_mode == "live" else None
            ),
            "live_buy_price_offset_ticks": (
                settings.live_buy_price_offset_ticks if execution_mode == "live" else None
            ),
            "live_buy_unfilled_ttl_seconds": (
                settings.live_buy_unfilled_ttl_seconds if execution_mode == "live" else None
            ),
            "live_max_book_age_seconds": settings.live_max_book_age_seconds if execution_mode == "live" else None,
            "live_retry_interval_seconds": settings.live_retry_interval_seconds if execution_mode == "live" else None,
            "resolution_grace_seconds": settings.resolution_grace_seconds if execution_mode == "live" else None,

        },
    )

    def record_subscription(venue: str, market_key: str, details: dict[str, Any]) -> None:
        store.record_runtime_event(
            run_id=run_id, event_type="market_subscription",
            market_key=market_key, venue=venue, details=details,
        )

    live_executor = (
        PolymarketLiveExecutor(settings.taker_fee_coefficient, store=store)
        if execution_mode == "live" else None
    )
    engine = ShadowEngine(store, settings, run_id=run_id, live_executor=live_executor)

    async def prepare_live_market(market: Market) -> None:
        if live_executor is None:
            return
        started = time.perf_counter()
        try:
            tick_size = await live_executor.verify_market(market)
            metadata = await live_executor.prewarm_order_metadata(market)
            buy_order_pool = await live_executor.prepare_buy_order_pool(
                market,
                shares=settings.min_shares,
                tick_size=tick_size,
                offset_ticks=settings.live_buy_price_offset_ticks,
            )
            details = {
                "condition_id": market.condition_id, "tick_size": str(tick_size),
                "sdk_metadata_prewarm": metadata,
                "buy_order_prepare": buy_order_pool,
                "recovered_sell_order_pools": await engine.prepare_open_live_sell_orders(
                    market, tick_size,
                ),
                "elapsed_ms": round((time.perf_counter() - started) * 1000.0, 3),
            }
            store.record_runtime_event(
                run_id=run_id, event_type="live_market_prepared", market_key=market.key,
                venue="polymarket", details=details,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            store.record_runtime_event(
                run_id=run_id, event_type="live_market_prepare_failed", market_key=market.key,
                venue="polymarket",
                details={"condition_id": market.condition_id,
                         "error_type": type(exc).__name__,
                         "elapsed_ms": round((time.perf_counter() - started) * 1000.0, 3)},
            )
            raise

    async def on_market_resolved(market: Market, winner: str, resolved_at: datetime) -> None:
        settled = await engine.resolve_market_async(market, winner, resolved_at)
        if settled:
            print(f"LIVE SETTLED {market.key}; winner={winner}")

    feed = PairMarketFeed(
        settings, subscription_recorder=record_subscription,
        market_ready_callback=prepare_live_market if live_executor is not None else None,
        resolution_callback=on_market_resolved if live_executor is not None else None,
    )
    if live_executor is not None:
        engine.set_current_book_provider(feed.current_book)
    next_clock_sync = start + 3600.0
    next_live_latency_report = start + 300.0
    notifier: DiscordPnLNotifier | None = None
    notifier_task: asyncio.Task[None] | None = None
    exit_watchdog_task: asyncio.Task[None] | None = None
    order_watchdog_task: asyncio.Task[None] | None = None
    event_loop_monitor_task: asyncio.Task[None] | None = None
    event_loop_heartbeat_watchdog: _EventLoopHeartbeatWatchdog | None = None
    status_logger = _LiveStatusLogger()
    feed_error_logger = _FeedErrorLogger()
    if execution_mode == "live":
        print("LIVE REAL ORDERS | Polymarket single-leg GTC BUY and FAK SELL orders are enabled; Binance supplies signal data only.")
        print(f"Live execution: pre-signed BUY GTC limit; target={settings.min_shares:g} shares; "
              f"limit=best ask+{settings.live_buy_price_offset_ticks} ticks; "
              f"post_only=False; cancel remainder after {settings.live_buy_unfilled_ttl_seconds:g}s; "
              f"max memory-book age="
              f"{settings.live_max_book_age_seconds:g}s; SELL FAK floor=$0.01; ledger={db_path}.")
    else:
        print("SHADOW MODE ONLY | Polymarket single-leg paper positions; Binance supplies signal data only; no real orders are sent.")
    print(f"rolling={settings.history_window_markets} completed markets, "
          f"min-spread-history={settings.min_history_markets}, "
          f"min-OU-history={settings.min_ou_history_markets}, bucket={settings.bucket_seconds}s, "
          f"shares={settings.min_shares:g}, fee=%.3g*p*(1-p)" % settings.taker_fee_coefficient)
    print(f"Entry filter: |OU score| > {settings.ou_entry_threshold:g} and "
          "RV10 > same-bucket historical q90 "
          f"(last {settings.rv_history_window_markets} completed markets; "
          f"minimum {settings.min_rv_history_markets}).")
    print(f"Exit rule: directional OU score returns to ±{settings.ou_exit_threshold:g}; "
          f"maximum hold {settings.max_hold_seconds}s; entry requires at least "
          f"{settings.min_market_time_left_seconds}s left in the market.")
    if execution_mode == "live":
        print("Live ledger stores trade/order events and reconciled GTC BUY / FAK SELL fills; raw quote/orderbook snapshots are not stored.")
        print("Live max-hold exits use an independent clock; sell attempts use fresh Polymarket books only.")
    else:
        print("Paper fill events retain WebSocket source-data age; raw quote/orderbook snapshots are not stored. "
              "Order-book request RTT is unavailable from the stream.")
    if execution_mode == "paper":
        print("Simulated order delay: fixed 330ms from submit to arrival, with no jitter.")
        print("At arrival, the first IOC uses the newest in-memory WebSocket book received by that instant; "
              "it does not wait for a new quote. IOC remainder retries wait for a later book update.")
    try:
        if live_executor is not None:
            await live_executor.connect()
        await feed.start()
        if live_executor is not None:
            resume_trades = store.open_shadow_trades() + store.settlement_pending_trades()
            watched: set[str] = set()
            for trade in resume_trades:
                market_data = trade.get("resolution_market") or {}
                try:
                    market = Market(
                        venue="polymarket", key=str(market_data["key"]),
                        label=str(market_data["key"]),
                        start_at=datetime.fromtimestamp(float(market_data["start_at"]), timezone.utc),
                        end_at=datetime.fromtimestamp(float(market_data["end_at"]), timezone.utc),
                        up_token=str(market_data["up_token"]),
                        down_token=str(market_data["down_token"]),
                        condition_id=str(market_data["condition_id"]),
                    )
                except (KeyError, TypeError, ValueError, OverflowError):
                    if trade.get("status") == "SETTLEMENT_PENDING":
                        print(f"Cannot resume auto-settlement watcher for {trade.get('market_key')}: "
                              "stored trade predates resolution-market metadata; account redemption is separate.")
                    continue
                if market.key in watched:
                    continue
                watched.add(market.key)
                resolution = store.market_resolution(market.key)
                if resolution is not None:
                    engine.resolve_market(
                        market, str(resolution["winning_asset_id"]),
                        datetime.fromisoformat(str(resolution["resolved_at"])),
                    )
                else:
                    feed.watch_market_resolution(market)
            exit_watchdog_task = asyncio.create_task(
                _run_live_exit_watchdog(engine, feed, settings),
                name="live-polymarket-exit-watchdog",
            )
            order_watchdog_task = asyncio.create_task(
                _run_live_order_reconciliation_watchdog(engine, settings),
                name="live-order-reconciliation-watchdog",
            )
            event_loop_heartbeat_watchdog = _EventLoopHeartbeatWatchdog()
            event_loop_heartbeat_watchdog.start()
            event_loop_monitor_task = asyncio.create_task(
                _run_event_loop_lag_monitor(store, run_id, event_loop_heartbeat_watchdog),
                name="live-event-loop-lag-monitor",
            )
        if settings.discord_webhook_url:
            notifier = DiscordPnLNotifier(
                store,
                settings.discord_webhook_url,
                settings.discord_pnl_interval_seconds,
                trading_mode=execution_mode,
                mention_user_id=settings.discord_mention_user_id,
                collateral_balance_provider=(
                    None if live_executor is None else live_executor.get_collateral_balance
                ),
            )
            if execution_mode == "live":
                engine.set_risk_alert_callback(notifier.schedule_alert)
            notifier_task = asyncio.create_task(notifier.run(), name="discord-pnl-notifier")
            if execution_mode == "live":
                print(f"Discord notifications enabled; PnL interval={settings.discord_pnl_interval_seconds}s; "
                      "live risk alerts mention the configured user ID.")
            else:
                print(f"Discord PnL notifications enabled; interval={settings.discord_pnl_interval_seconds}s.")
        elif execution_mode == "live":
            print("Discord risk alerts are disabled because PAIR_DISCORD_WEBHOOK_URL is unset.")
        while True:
            now = time.monotonic()
            if duration > 0 and now - start >= duration:
                break
            if now >= next_clock_sync:
                await feed.binance.sync_clock()
                next_clock_sync = now + 3600.0
            if live_executor is not None and now >= next_live_latency_report:
                summary = store.live_order_latency_summary(run_id)
                metrics = summary.get("metrics", {})
                fields = []
                for name in (
                    "trigger_to_post_start_ms", "intent_to_post_start_ms", "order_create_ms",
                    "sdk_post_order_call_ms", "post_http_total_ms",
                ):
                    values = metrics.get(name)
                    if values and values.get("p50") is not None:
                        fields.append(
                            f"{name}=p50:{values['p50']:.1f}/p90:{values['p90']:.1f}/p99:{values['p99']:.1f}ms"
                        )
                print("Live order latency (current run): " + ("; ".join(fields) if fields else "no completed samples"))
                next_live_latency_report = now + 300.0
            try:
                remaining = None if duration <= 0 else max(0.0, duration - (now - start))
                due = engine.next_wakeup_epoch()
                wall_now = time.time()
                if due is not None and due <= wall_now:
                    arrival_snapshot = feed.snapshot_at(due)
                    if arrival_snapshot is not None:
                        status = await engine.process_async(arrival_snapshot, evaluate_signals=False)
                        status_logger.log(arrival_snapshot, status)
                        next_due = engine.next_wakeup_epoch()
                        # A timer that did not advance must never trap the main loop
                        # replaying the same historical book without yielding to WS.
                        if (next_due is None or next_due > time.time()
                                or abs(next_due - due) > 1e-6):
                            continue
                until_due = 1.0 if due is None or due <= wall_now else due - wall_now
                timeout = min(1.0, until_due)
                if remaining is not None:
                    timeout = min(timeout, remaining)
                snapshot = await feed.capture(
                    timeout_seconds=timeout,
                    trigger_venue="polymarket" if live_executor is not None else None,
                )
                if snapshot is None:
                    due = engine.next_wakeup_epoch()
                    if due is not None and due <= time.time():
                        arrival_snapshot = feed.snapshot_at(due)
                        if arrival_snapshot is not None:
                            status = await engine.process_async(arrival_snapshot, evaluate_signals=False)
                            status_logger.log(arrival_snapshot, status)
                    continue
                feed_error_logger.recovered()
                # If a WebSocket update and an order timer race, replay every
                # due arrival against its exact as-of memory-book snapshot first.
                due = engine.next_wakeup_epoch()
                while due is not None and due <= snapshot.captured_at.timestamp():
                    processed_due = due
                    arrival_snapshot = feed.snapshot_at(due)
                    if arrival_snapshot is None:
                        break
                    status = await engine.process_async(arrival_snapshot, evaluate_signals=False)
                    status_logger.log(arrival_snapshot, status)
                    next_due = engine.next_wakeup_epoch()
                    if (next_due is not None and next_due <= snapshot.captured_at.timestamp()
                            and abs(next_due - processed_due) <= 1e-6):
                        # State did not consume this deadline; process fresh market
                        # data and let the event loop schedule workers between passes.
                        break
                    due = next_due
                status = await engine.process_async(snapshot)
                status_logger.log(snapshot, status)
                engine.calibration.close_completed(snapshot.captured_at)
            except (FeedError, httpx.HTTPError, OSError, TimeoutError, ValueError) as exc:
                feed_error_logger.report(exc)
                await asyncio.sleep(settings.poll_seconds)
    finally:
        try:
            if event_loop_monitor_task is not None:
                event_loop_monitor_task.cancel()
                await asyncio.gather(event_loop_monitor_task, return_exceptions=True)
            if event_loop_heartbeat_watchdog is not None:
                event_loop_heartbeat_watchdog.stop()
            if order_watchdog_task is not None:
                order_watchdog_task.cancel()
                await asyncio.gather(order_watchdog_task, return_exceptions=True)
            if exit_watchdog_task is not None:
                exit_watchdog_task.cancel()
                await asyncio.gather(exit_watchdog_task, return_exceptions=True)
            await engine.stop_live_background_tasks()
        finally:
            try:
                if notifier_task is not None:
                    notifier_task.cancel()
                    await asyncio.gather(notifier_task, return_exceptions=True)
            finally:
                try:
                    if notifier is not None:
                        await notifier.close()
                finally:
                    try:
                        await feed.close()
                    finally:
                        try:
                            store.record_runtime_event(
                                run_id=run_id, event_type="run_stopped",
                                details={"duration_seconds": round(time.monotonic() - start, 3)},
                            )
                        finally:
                            try:
                                if live_executor is not None:
                                    await live_executor.close()
                            finally:
                                store.close()


def main() -> None:
    load_dotenv()
    args = _arguments()
    settings = Settings.from_env()
    execution_mode = args.execution_mode or settings.trading_mode
    if args.mode == "demo":
        if execution_mode == "live":
            raise SystemExit("demo is paper-only; use 'live --execution-mode live' to enable real orders")
        demo(settings)
        return
    if args.mode == "import-history":
        if args.history_csv is None:
            raise SystemExit("import-history needs --history-csv")
        store = Store(settings.db_path)
        try:
            count = _import_history(args.history_csv, store, settings)
            print(f"Imported {count} rows into {settings.db_path} (duplicate market/bucket rows are ignored).")
        finally:
            store.close()
        return
    if args.mode == "history-status":
        store = Store(settings.db_path)
        try:
            RollingCalibration(
                store, window=settings.history_window_markets,
                rv_window=settings.rv_history_window_markets,
                bucket_seconds=settings.bucket_seconds,
            )
            spread_rows = {bucket: (count, latest) for bucket, count, latest in store.history_status()}
            rv_rows = {bucket: (count, latest) for bucket, count, latest in
                       store.rv_history_status(before_market_start=time.time())}
            print(f"Calibration database: {settings.db_path}")
            bucket_count = (300 + settings.bucket_seconds - 1) // settings.bucket_seconds
            for bucket in range(bucket_count):
                count, latest = spread_rows.get(bucket, (0, None))
                last_text = "none" if latest is None else datetime.fromtimestamp(latest, timezone.utc).isoformat()
                state = "READY" if count >= settings.min_history_markets else "WARMUP"
                ou_state = "READY" if count >= settings.min_ou_history_markets else "WARMUP"
                bucket_end = min(300, (bucket + 1) * settings.bucket_seconds)
                print(f"bucket {bucket} ({bucket * settings.bucket_seconds}-{bucket_end}s): "
                      f"spread-history={min(count, settings.history_window_markets)}/"
                      f"{settings.history_window_markets} ({state}); "
                      f"OU-entry-history={min(count, settings.history_window_markets)}/"
                      f"{settings.min_ou_history_markets} ({ou_state}); latest={last_text}")
            for bucket in range(bucket_count):
                count, latest = rv_rows.get(bucket, (0, None))
                state = "READY" if count >= settings.min_rv_history_markets else "WARMUP"
                latest_text = "none" if latest is None else datetime.fromtimestamp(
                    latest, timezone.utc
                ).isoformat()
                print(f"RV10 q90 bucket {bucket}: stored={count}; rolling-window="
                      f"{min(count, settings.rv_history_window_markets)}/"
                      f"{settings.rv_history_window_markets}; min={settings.min_rv_history_markets}; "
                      f"{state}; latest={latest_text}")
            if not any(count for count, _ in spread_rows.values()):
                print("No spread calibration history yet. Run live mode to collect market data.")
        finally:
            store.close()
        return
    if args.mode == "clear-history":
        store = Store(settings.db_path)
        try:
            deleted_rows = store.clear_history()
        finally:
            store.close()
        seed_csv = Path(__file__).resolve().parents[1] / "data" / "market_history.csv"
        removed_seed = seed_csv.exists()
        if removed_seed:
            seed_csv.unlink()
        print(f"Deleted {deleted_rows} calibration rows from {settings.db_path}.")
        print(f"Removed old bundled market_history.csv: {'yes' if removed_seed else 'no'}.")
        print("Legacy quote/orderbook rows and paper-trade logs were preserved; live mode no longer writes raw snapshots.")
        print("RV10 history was cleared too; preserved legacy quote ticks will not rebuild it automatically.")
        return
    if args.mode == "report":
        report_db_path = settings.live_db_path if execution_mode == "live" else settings.db_path
        store = Store(report_db_path)
        try:
            rows = store.shadow_trade_rows()
            total = len(rows)
            scenario_keys = sorted({str(row["scenario_key"]) for row in rows})
            closed = [row for row in rows if row["status"] in {"CLOSED", "SETTLED"}]
            completed = [row for row in rows if row["status"] in {"CLOSED", "SETTLED", "NO_PAIR", "NO_POSITION"}
                         and row["net_pnl"] is not None]
            no_position = sum(row["status"] in {"NO_PAIR", "NO_POSITION"} for row in rows)
            unresolved = sum(str(row["status"]).startswith("UNRESOLVED") for row in rows)
            settlement_pending = sum(row["status"] == "SETTLEMENT_PENDING" for row in rows)
            full_size = sum(float(row["paired_shares"]) + 1e-9 >= float(row["requested_shares"])
                            for row in rows if float(row["requested_shares"]) > 0)
            any_position = sum(float(row["paired_shares"]) > 1e-9 for row in rows)
            mean_fill_ratio = (sum(min(1.0, float(row["paired_shares"]) / float(row["requested_shares"]))
                                   for row in rows if float(row["requested_shares"]) > 0) / total) if total else None
            closed_pnls = [float(row["net_pnl"]) for row in completed]
            win_rate = (sum(pnl > 0 for pnl in closed_pnls) / len(closed_pnls)) if closed_pnls else None
            mean_pnl = sum(closed_pnls) / len(closed_pnls) if closed_pnls else None
            daily: dict[str, list[float]] = defaultdict(list)
            for row in completed:
                if row["net_pnl"] is not None:
                    day = datetime.fromtimestamp(float(row["decision_epoch"]), timezone.utc).date().isoformat()
                    daily[day].append(float(row["net_pnl"]))
            print(f"{'Live' if execution_mode == 'live' else 'Shadow'} report: {report_db_path}")
            print(f"Signals={total}; position opened={any_position}/{total}; full requested size={full_size}/{total}; "
                  f"no position={no_position}; unresolved={unresolved}; settlement pending={settlement_pending}")
            for scenario in scenario_keys:
                group = [row for row in rows if row["scenario_key"] == scenario]
                group_done = [row for row in group if row["status"] in {"CLOSED", "SETTLED", "NO_PAIR", "NO_POSITION"}
                              and row["net_pnl"] is not None]
                group_pnls = [float(row["net_pnl"]) for row in group_done]
                group_rate = (sum(value > 0 for value in group_pnls) / len(group_pnls)) if group_pnls else None
                print(f"Scenario [{scenario}] trades={len(group)}; completed={len(group_done)}; "
                      f"net={sum(group_pnls):+.4f}; mean="
                      f"{(sum(group_pnls)/len(group_pnls)):+.4f}" if group_pnls else
                      f"Scenario [{scenario}] trades={len(group)}; completed=0; PnL=n/a")
                if group_rate is not None:
                    print(f"  win rate={group_rate:.1%}")
            print(f"Mean requested-size fill ratio={mean_fill_ratio:.1%}" if mean_fill_ratio is not None
                  else "Mean requested-size fill ratio: n/a")
            if closed_pnls:
                print(f"Closed/settled net PnL: total={sum(closed_pnls):+.4f}; mean/trade={mean_pnl:+.4f}; "
                      f"win rate={win_rate:.1%}; completed trades={len(closed_pnls)} "
                      f"(closed positions={len(closed)}, no-position records={no_position})")
                print("Daily closed PnL (UTC): " + "; ".join(
                    f"{day} {sum(values):+.4f} ({len(values)} trades, "
                    f"{sum(value > 0 for value in values)/len(values):.0%} wins)"
                    for day, values in sorted(daily.items())
                ))
            else:
                print("Closed/settled net PnL / win rate: n/a")
            if execution_mode == "live":
                print("Live BUYs use a pre-signed GTC limit at signal-time best ask+configured ticks; "
                      "unfilled remainder is canceled after the configured rest interval. "
                      "SELLs remain FAK orders; "
                      "unresolved API outcomes require account reconciliation.")
            else:
                print("Simulated order delay: fixed "
                      f"{settings.poly_order_network_ms + settings.poly_order_api_ms:g}ms per order; "
                      f"jitter=0..{settings.order_latency_jitter_ms:g}ms; "
                      "first IOC uses latest in-memory book as of arrival")
            print("Live mode keeps books in memory; the database stores trade and runtime events only.")
            if unresolved:
                print("Unresolved order outcomes are excluded from PnL and still require account reconciliation.")
            if settlement_pending:
                print("Settlement-pending positions are excluded from PnL until Polymarket resolution is recorded.")
        finally:
            store.close()
        return
    try:
        asyncio.run(_live(settings, args.duration_seconds, execution_mode))
    except KeyboardInterrupt:
        print("\nStopped.")
    except FeedError as exc:
        raise SystemExit(str(exc)) from exc
    except (ValueError, RuntimeError, OSError, ImportError) as exc:
        raise SystemExit(f"Could not start {execution_mode} execution: {exc}") from exc
