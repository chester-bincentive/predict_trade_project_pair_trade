from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import random
import re
import secrets
import time
from collections import OrderedDict, deque
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Mapping, Sequence
from urllib.parse import urlencode

import httpx
import websockets

from .models import Book, Level, Market, PairSnapshot, utc_now


GAMMA_URL = "https://gamma-api.polymarket.com"
BINANCE_URL = "https://api.binance.com"
BINANCE_WS_URL = "wss://api.binance.com/sapi/wss"
POLYMARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
_SLUG_RE = re.compile(r"btc-updown-5m-(\d+)")
_LOGGER = logging.getLogger(__name__)
# Arrival-time replay only needs a short cushion around the configured order
# delay. Retain ten seconds to absorb scheduler stalls without keeping a long
# tail of repeated book snapshots in memory.
BOOK_HISTORY_SECONDS = 10.0
MARKET_READY_CACHE_LIMIT = 32
RESOLVED_MARKET_CACHE_LIMIT = 128


class FeedError(RuntimeError):
    pass


def _value(row: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if row.get(key) is not None:
            return row[key]
    return default


def _timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, (int, float)) or (isinstance(value, str) and value.replace(".", "", 1).isdigit()):
        number = float(value)
        if abs(number) >= 100_000_000_000:
            number /= 1000.0
        result = datetime.fromtimestamp(number, tz=timezone.utc)
    elif isinstance(value, str):
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise FeedError(f"unrecognized market timestamp: {value!r}")
    if result.tzinfo is None or result.utcoffset() is None:
        raise FeedError("market timestamp is missing a timezone")
    return result.astimezone(timezone.utc)


def _market_outcomes(raw: Mapping[str, Any]) -> tuple[str, str, str, str]:
    outcomes = _json_array(raw.get("outcomes"))
    tokens = _json_array(raw.get("clobTokenIds"))
    if len(outcomes) != len(tokens):
        raise FeedError("Polymarket outcomes/token IDs do not align")
    mapped = {str(name).strip().upper(): str(token) for name, token in zip(outcomes, tokens)}
    up = next((mapped[k] for k in ("UP", "YES") if k in mapped), None)
    down = next((mapped[k] for k in ("DOWN", "NO") if k in mapped), None)
    if not up or not down:
        raise FeedError(f"could not identify Polymarket UP/DOWN tokens: {list(mapped)}")
    up_name = "UP" if "UP" in mapped else "YES"
    down_name = "DOWN" if "DOWN" in mapped else "NO"
    return up, down, up_name, down_name


def _json_array(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        parsed = json.loads(value)
        if isinstance(parsed, list):
            return parsed
    raise FeedError("expected a JSON array")


def _parse_poly_market(row: Mapping[str, Any]) -> Market:
    slug = str(row.get("slug", ""))
    match = _SLUG_RE.fullmatch(slug)
    if not match:
        raise FeedError(f"not a BTC 5-minute Polymarket slug: {slug}")
    start = datetime.fromtimestamp(int(match.group(1)), tz=timezone.utc)
    end = _timestamp(_value(row, "endDate", "endDateIso"))
    if abs((end - start).total_seconds() - 300.0) > 2.0:
        end = start + timedelta(seconds=300)
    up, down, _, _ = _market_outcomes(row)
    condition_id = _value(row, "conditionId", "condition_id")
    try:
        min_order_size = float(_value(
            row, "minimumOrderSize", "minOrderSize", "minimum_order_size", default=5.0
        ))
    except (TypeError, ValueError):
        min_order_size = 5.0
    if min_order_size <= 0:
        min_order_size = 5.0
    return Market(
        "polymarket", slug, slug, start, end, up, down,
        condition_id=None if condition_id is None else str(condition_id),
        min_order_size=min_order_size,
    )


def _parse_binance_market(topic: Mapping[str, Any]) -> Market:
    market_key = str(_value(topic, "marketTopicId", "market_topic_id", default=""))
    start = _timestamp(_value(topic, "startDate", "start_time", "startTime"))
    end = _timestamp(_value(topic, "endDate", "end_time", "endTime"))
    if not market_key or abs((end - start).total_seconds() - 300.0) > 2.0:
        raise FeedError("Binance topic is not a 5-minute market")
    if str(topic.get("symbol", "BTCUSDT")).upper() not in {"", "BTCUSDT"}:
        raise FeedError("Binance topic is not BTCUSDT")
    markets = topic.get("markets")
    if not isinstance(markets, Sequence) or isinstance(markets, (str, bytes)):
        raise FeedError("Binance topic has no markets array")

    records: dict[str, Mapping[str, Any]] = {}
    tokens: dict[str, str] = {}
    for entry in markets:
        if not isinstance(entry, Mapping):
            continue
        title = str(_value(entry, "title", "marketTitle", "name", default="")).upper()
        outcomes = entry.get("outcomes")
        named_tokens: dict[str, str] = {}
        if isinstance(outcomes, Sequence) and not isinstance(outcomes, (str, bytes)):
            for outcome in outcomes:
                if not isinstance(outcome, Mapping):
                    continue
                name = str(outcome.get("name", "")).strip().upper()
                token = _value(outcome, "tokenId", "token_id")
                if token is not None and name:
                    named_tokens[name] = str(token)

        # Binance models each direction as its own internal market in the
        # current response shape (market title UP/DOWN, outcome token YES).
        # Also accept an explicitly labelled UP/DOWN or YES/NO outcome pair.
        direction = None
        if "UP" in title and "DOWN" not in title:
            direction = "UP"
        elif "DOWN" in title and "UP" not in title:
            direction = "DOWN"
        if direction:
            token = named_tokens.get(direction) or named_tokens.get("YES")
            records[direction] = entry
            if token:
                tokens[direction] = token
        else:
            up_token = named_tokens.get("UP") or named_tokens.get("YES")
            down_token = named_tokens.get("DOWN") or named_tokens.get("NO")
            if up_token and down_token:
                records["UP"] = records["DOWN"] = entry
                tokens["UP"], tokens["DOWN"] = up_token, down_token

    if not tokens.get("UP") or not tokens.get("DOWN"):
        raise FeedError("Binance topic does not expose unambiguous UP and DOWN token IDs")
    up_id = _value(records.get("UP", {}), "marketId", "market_id")
    down_id = _value(records.get("DOWN", {}), "marketId", "market_id")
    return Market(
        "binance", market_key, str(_value(topic, "slug", "title", default=market_key)),
        start, end, tokens["UP"], tokens["DOWN"],
        None if up_id is None else str(up_id), None if down_id is None else str(down_id),
    )


def _levels(value: Any, *, reverse: bool) -> tuple[Level, ...]:
    if isinstance(value, Mapping):
        value = [[price, size] for price, size in value.items()]
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        return ()
    result: list[Level] = []
    for item in value:
        try:
            if isinstance(item, Mapping):
                price = float(item["price"])
                size = float(_value(item, "size", "quantity", "qty"))
            else:
                price, size = float(item[0]), float(item[1])
            if math.isfinite(price) and math.isfinite(size) and 0.0 < price < 1.0 and size > 0.0:
                result.append(Level(price, size))
        except (KeyError, TypeError, ValueError, IndexError):
            continue
    return tuple(sorted(result, key=lambda level: level.price, reverse=reverse))


def _levels_for_shares(levels: tuple[Level, ...], shares: float) -> tuple[Level, ...]:
    """Keep only depth that can affect an IOC no larger than ``shares``."""
    if shares <= 0.0 or not levels:
        return levels
    retained: list[Level] = []
    total_size = 0.0
    for level in levels:
        retained.append(level)
        total_size += level.size
        if total_size >= shares:
            if len(retained) == len(levels):
                return levels
            return tuple(retained)
    return levels


def _source_timestamp(payload: Mapping[str, Any], *keys: str) -> datetime | None:
    raw_ts = _value(payload, *keys)
    if raw_ts is None:
        return None
    try:
        return _timestamp(raw_ts)
    except (ValueError, OSError, OverflowError, FeedError):
        return None


def _ws_book(venue: str, outcome: str, token: str, bids: Any, asks: Any,
             received: datetime, source_at: datetime | None) -> Book:
    return Book(
        venue, outcome, token,
        _levels(bids, reverse=True), _levels(asks, reverse=False),
        received, source_at, received, None,
    )


def _complement_binary_book(up_book: Book, down_token: str) -> Book:
    """Derive the complementary DOWN book from a binary market's UP book."""
    down_bids = tuple(sorted(
        (Level(1.0 - level.price, level.size) for level in up_book.asks),
        key=lambda level: level.price,
        reverse=True,
    ))
    down_asks = tuple(sorted(
        (Level(1.0 - level.price, level.size) for level in up_book.bids),
        key=lambda level: level.price,
    ))
    return Book(
        "binance", "DOWN", down_token, down_bids, down_asks,
        up_book.received_at, up_book.source_at,
        up_book.request_started_at, up_book.request_rtt_ms,
    )


class PolymarketFeed:
    """Read-only Gamma market discovery; CLOB books arrive from its market WebSocket."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client

    async def markets(self, now: datetime) -> tuple[Market, ...]:
        epoch = int(now.timestamp())
        base = epoch - epoch % 300
        markets: list[Market] = []
        starts = (base - 300, base, base + 300, base + 600)
        responses = await asyncio.gather(*(
            self.client.get(
                f"{GAMMA_URL}/markets",
                params={"slug": f"btc-updown-5m-{start}"},
            )
            for start in starts
        ))
        for response in responses:
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, list):
                continue
            for row in payload:
                if not isinstance(row, Mapping):
                    continue
                try:
                    market = _parse_poly_market(row)
                    tradable = row.get("active") is not False and row.get("acceptingOrders") is not False
                    if tradable and row.get("closed") is not True:
                        markets.append(market)
                except (FeedError, ValueError, TypeError):
                    continue
        return tuple(markets)

class BinancePredictFeed:
    """Read-only signed Binance Wallet Predict metadata and order-book WebSocket."""

    MARKET_LIST = "/sapi/v1/w3w/wallet/prediction/market/list"
    MARKET_DETAIL = "/sapi/v1/w3w/wallet/prediction/market/detail"
    def __init__(self, client: httpx.AsyncClient, api_key: str, api_secret: str) -> None:
        self.client = client
        self.api_key = api_key.strip()
        self.api_secret = api_secret.strip()
        self.time_offset_ms = 0

    def _signed_params(self, params: Mapping[str, Any]) -> dict[str, Any]:
        if not self.api_key or not self.api_secret:
            raise FeedError("Set BINANCE_API_KEY and BINANCE_API_SECRET for Binance Predict market data")
        values = dict(params)
        values.setdefault("timestamp", int(time.time() * 1000) + self.time_offset_ms)
        values.setdefault("recvWindow", 5000)
        query = urlencode(values)
        signature = hmac.new(self.api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
        values["signature"] = signature
        return values

    def _safe_api_error_message(self, value: Any) -> str:
        message = " ".join(str(value or "").split())
        for secret in (self.api_key, self.api_secret):
            if secret:
                message = message.replace(secret, "[REDACTED]")
        message = re.sub(
            r"(?i)(signature|api[_ -]?key|secret)(\s*[:=]\s*)[^,\s&]+",
            r"\1\2[REDACTED]", message,
        )
        return message[:240]

    async def _get(self, path: str, params: Mapping[str, Any], *, signed: bool = True) -> Mapping[str, Any]:
        headers = {"X-MBX-APIKEY": self.api_key} if self.api_key else {}
        request_params = self._signed_params(params) if signed else params
        response = await self.client.get(
            f"{BINANCE_URL}{path}", params=request_params, headers=headers,
        )
        try:
            payload = response.json()
        except ValueError:
            payload = None
        safe_path = str(path).split("?", 1)[0]
        if response.is_error:
            if isinstance(payload, Mapping):
                code = payload.get("code", "unknown")
                message = self._safe_api_error_message(payload.get("msg", ""))
            else:
                code, message = "unknown", "non-JSON error response"
            raise FeedError(
                f"Binance Predict HTTP {response.status_code} {safe_path} "
                f"code={code}: {message}"
            )
        if not isinstance(payload, Mapping):
            raise FeedError(f"Binance Predict returned a non-object for {safe_path}")
        if "code" in payload:
            try:
                code = int(payload["code"])
            except (ValueError, TypeError):
                code = payload["code"]
            if code != 0:
                message = self._safe_api_error_message(payload.get("msg", ""))
                raise FeedError(f"Binance Predict API error {code} {safe_path}: {message}")
        return payload

    async def sync_clock(self) -> None:
        started = time.time_ns()
        payload = await self._get("/api/v3/time", {}, signed=False)
        finished = time.time_ns()
        server_ms = int(payload["serverTime"])
        self.time_offset_ms = server_ms - ((started + finished) // 2 // 1_000_000)

    async def markets(self, now: datetime) -> tuple[Market, ...]:
        payload = await self._get(
            self.MARKET_LIST,
            {"l1Category": "crypto", "l2Category": "up-down", "sortBy": "END_DATE",
             "orderBy": "ASC", "offset": 0, "limit": 100},
        )
        rows = payload.get("marketTopics", ())
        if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
            raise FeedError("Binance market list is missing marketTopics")
        selected: list[Mapping[str, Any]] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            symbol = str(row.get("symbol", "BTCUSDT")).upper()
            title = str(_value(row, "title", "slug", default="")).upper()
            if symbol == "BTCUSDT" or "BTC" in title:
                selected.append(row)

        async def resolve(row: Mapping[str, Any]) -> Market | None:
            candidate: Mapping[str, Any] = row
            try:
                market = _parse_binance_market(candidate)
            except (FeedError, ValueError, TypeError, KeyError):
                topic_id = _value(row, "marketTopicId", "market_topic_id")
                if topic_id is None:
                    return None
                detail = await self._get(self.MARKET_DETAIL, {"marketTopicId": str(topic_id)})
                nested = detail.get("data")
                if isinstance(nested, Mapping):
                    detail = nested
                candidate = {**row, **detail}
                try:
                    market = _parse_binance_market(candidate)
                except (FeedError, ValueError, TypeError, KeyError):
                    return None
            if market.end_at <= now - timedelta(seconds=1) or market.start_at > now + timedelta(seconds=900):
                return None
            if str(row.get("status", "")).upper() in {"RESOLVED", "CLOSED", "SETTLED", "REMOVED"}:
                return None
            return market

        resolved = await asyncio.gather(*(resolve(row) for row in selected))
        return tuple(sorted((market for market in resolved if market is not None), key=lambda market: market.start_at))

    async def resolved_winner(self, market: Market) -> str | None:
        """Return only a terminal binary outcome from Gamma; ambiguous prices stay pending."""
        response = await self.client.get(
            f"{GAMMA_URL}/markets", params={"slug": market.key},
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, list):
            return None
        for row in payload:
            if not isinstance(row, Mapping) or str(row.get("slug", "")) != market.key:
                continue
            condition = str(_value(row, "conditionId", "condition_id", default="") or "")
            if market.condition_id and condition and condition.lower() != market.condition_id.lower():
                continue
            resolved = row.get("resolved") is True or str(row.get("resolved", "")).lower() == "true"
            closed = row.get("closed") is True or str(row.get("closed", "")).lower() == "true"
            if not (resolved or closed):
                return None
            try:
                tokens = _json_array(row.get("clobTokenIds"))
                prices = _json_array(row.get("outcomePrices"))
                if len(tokens) != 2 or len(prices) != 2:
                    return None
                numeric_prices = [float(value) for value in prices]
            except (FeedError, TypeError, ValueError, OverflowError):
                return None
            winners = [index for index, price in enumerate(numeric_prices) if price >= 0.999]
            losers = [index for index, price in enumerate(numeric_prices) if price <= 0.001]
            if len(winners) != 1 or len(losers) != 1 or winners[0] == losers[0]:
                return None
            winner = str(tokens[winners[0]])
            return winner if winner in {market.up_token, market.down_token} else None
        return None

    def websocket_url(self, market_ids: Sequence[str]) -> str:
        if not self.api_key or not self.api_secret:
            raise FeedError("Set BINANCE_API_KEY and BINANCE_API_SECRET for Binance Predict WebSocket")
        topics = "|".join(f"web3_prediction_orderbook_{market_id}" for market_id in market_ids)
        params = {
            "random": secrets.token_hex(16),
            "topic": topics,
            "recvWindow": 30000,
            "timestamp": int(time.time() * 1000) + self.time_offset_ms,
        }
        query = urlencode(sorted(params.items()))
        signature = hmac.new(self.api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
        return f"{BINANCE_WS_URL}?{query}&signature={signature}"


class PairMarketFeed:
    """Refresh market metadata over REST and stream paired L2 books over WebSockets."""

    def __init__(self, settings: Any, *,
                 subscription_recorder: Callable[[str, str, dict[str, Any]], None] | None = None,
                 market_ready_callback: Callable[[Market], Awaitable[Any]] | None = None,
                 resolution_callback: Callable[[Market, str, datetime], Awaitable[Any]] | None = None) -> None:
        timeout = httpx.Timeout(8.0, connect=5.0)
        self.client = httpx.AsyncClient(timeout=timeout)
        self.settings = settings
        self.subscription_recorder = subscription_recorder
        self.market_ready_callback = market_ready_callback
        self.resolution_callback = resolution_callback
        self.poly = PolymarketFeed(self.client)
        self.binance = BinancePredictFeed(
            self.client, os.getenv("BINANCE_API_KEY", ""), os.getenv("BINANCE_API_SECRET", "")
        )
        self._markets_loaded_at = 0.0
        self._poly_markets: tuple[Market, ...] = ()
        self._binance_markets: tuple[Market, ...] = ()
        self._closed = False
        self._books: dict[tuple[str, str], Book] = {}
        self._book_history: dict[tuple[str, str], deque[Book]] = {}
        self._poly_state: dict[str, dict[str, Any]] = {}
        self._binance_update_ms: dict[str, int] = {}
        self._binance_id_outcomes: dict[str, str] = {}
        self._binance_shared_market_id = False
        self._book_updated = asyncio.Event()
        self._poly_book_updated = asyncio.Event()
        self._last_poly_book_update_at: datetime | None = None
        self._market_refresh_task: asyncio.Task[None] | None = None
        self._stream_key: tuple[str, ...] | None = None
        self._stream_tasks: tuple[asyncio.Task[None], ...] = ()
        self._active_pair: tuple[Market, Market, float] | None = None
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._market_ready_keys: OrderedDict[str, None] = OrderedDict()
        self._resolution_watchers: dict[str, asyncio.Task[None]] = {}
        self._resolution_rest_watchers: dict[str, asyncio.Task[None]] = {}
        self._resolved_market_keys: OrderedDict[str, None] = OrderedDict()
        self._resolution_publish_inflight: set[str] = set()

    def _record_subscription(self, venue: str, market: Market,
                             details: dict[str, Any]) -> None:
        if self.subscription_recorder is not None:
            self.subscription_recorder(venue, market.key, details)

    async def start(self) -> None:
        if not self.binance.api_key or not self.binance.api_secret:
            raise FeedError("Copy .env.example to .env and set BINANCE_API_KEY and BINANCE_API_SECRET first")
        await self.binance.sync_clock()

    async def close(self) -> None:
        self._closed = True
        tasks = (*self._stream_tasks, *tuple(self._background_tasks),
                 *tuple(self._resolution_watchers.values()),
                 *tuple(self._resolution_rest_watchers.values()))
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._stream_tasks = ()
        self._background_tasks.clear()
        self._resolution_watchers.clear()
        self._resolution_rest_watchers.clear()
        if self._market_refresh_task is not None:
            self._market_refresh_task.cancel()
            await asyncio.gather(self._market_refresh_task, return_exceptions=True)
            self._market_refresh_task = None
        await self.client.aclose()

    def current_book(self, venue: str, outcome: str) -> Book | None:
        """Return the latest mutable in-memory L2 view for live execution."""
        return self._books.get((venue, outcome))

    def current_polymarket_market(self) -> Market | None:
        """Return the Polymarket market whose outcome books are currently streamed."""
        return None if self._active_pair is None else self._active_pair[0]

    def watch_market_resolution(self, market: Market) -> None:
        self._start_resolution_watcher(market)

    async def capture(self, timeout_seconds: float | None = None, *,
                      trigger_venue: str | None = None) -> PairSnapshot | None:
        """Capture books on any venue, or on a specific venue's update event.

        Live trading uses Polymarket as the signal clock and snapshots the latest
        Binance books received no later than that Polymarket event. Paper mode
        keeps the existing cross-venue coalescing behavior.
        """
        if trigger_venue not in {None, "polymarket"}:
            raise ValueError(f"unsupported capture trigger venue: {trigger_venue}")
        trigger_event = self._poly_book_updated if trigger_venue == "polymarket" else self._book_updated
        deadline = None if timeout_seconds is None else time.monotonic() + max(0.0, timeout_seconds)
        while not self._closed:
            if deadline is not None and time.monotonic() >= deadline:
                return None
            now = utc_now()
            # Consume a ready live signal before any periodic market-metadata work.
            if (trigger_venue == "polymarket" and trigger_event.is_set()
                    and self._active_pair is not None):
                event_at = self._last_poly_book_update_at
                self._poly_book_updated.clear()
                if event_at is not None:
                    snapshot = self.snapshot_at(event_at.timestamp())
                    if snapshot is not None:
                        return snapshot
            if self._market_refresh_task is not None and self._market_refresh_task.done():
                refresh_task, self._market_refresh_task = self._market_refresh_task, None
                await refresh_task
            refresh_due = (
                time.monotonic() - self._markets_loaded_at >= 10.0
                or not self._poly_markets or not self._binance_markets
            )
            if refresh_due:
                if not self._poly_markets or not self._binance_markets or self._active_pair is None:
                    # Initial discovery must finish before a pair can be streamed.
                    await self._refresh_markets(now)
                elif self._market_refresh_task is None:
                    # Keep periodic REST metadata refresh off the live event path.
                    self._market_refresh_task = asyncio.create_task(
                        self._refresh_markets(now), name="market-metadata-refresh",
                    )
            pair = self._select_pair(now)
            if pair is None:
                raise FeedError(
                    f"No active BTC 5m pair matched within {self.settings.match_tolerance_seconds:g}s "
                    f"(Polymarket markets={len(self._poly_markets)}, Binance markets={len(self._binance_markets)})"
                )
            await self._ensure_streams(*pair)

            if trigger_event.is_set():
                if trigger_venue == "polymarket":
                    event_at = self._last_poly_book_update_at
                    self._poly_book_updated.clear()
                    if event_at is None:
                        continue
                    snapshot = self.snapshot_at(event_at.timestamp())
                    if snapshot is not None:
                        return snapshot
                    continue
                # Coalesce bursts from the two venues while preserving event-driven processing.
                coalesce_for = 0.1 if deadline is None else min(0.1, max(0.0, deadline - time.monotonic()))
                if coalesce_for <= 0.0:
                    return None
                await asyncio.sleep(coalesce_for)
                if deadline is not None and time.monotonic() >= deadline:
                    return None
                self._book_updated.clear()
                snapshot = self._snapshot_if_ready()
                if snapshot is not None:
                    return snapshot
                continue

            until_refresh = max(0.05, 10.0 - (time.monotonic() - self._markets_loaded_at))
            until_deadline = float("inf") if deadline is None else max(0.0, deadline - time.monotonic())
            if until_deadline <= 0.0:
                return None
            try:
                await asyncio.wait_for(trigger_event.wait(), timeout=min(1.0, until_refresh, until_deadline))
            except TimeoutError:
                stale = [
                    f"{venue}/{outcome}={book.age_seconds(utc_now()):.2f}s"
                    for (venue, outcome), book in self._books.items()
                    if book.age_seconds(utc_now()) > self.settings.max_quote_age_seconds
                ]
                if stale:
                    raise FeedError("WebSocket order book stale: " + ", ".join(stale))
                if deadline is not None and time.monotonic() >= deadline:
                    return None
        raise FeedError("Feed is closed")

    async def _refresh_markets(self, now: datetime) -> None:
        poly_markets, binance_markets = await asyncio.gather(
            self.poly.markets(now), self.binance.markets(now)
        )
        self._poly_markets, self._binance_markets = poly_markets, binance_markets
        self._markets_loaded_at = time.monotonic()

    def _select_pair(self, now: datetime) -> tuple[Market, Market, float] | None:
        pairs: list[tuple[float, Market, Market]] = []
        for poly in self._poly_markets:
            for binance in self._binance_markets:
                skew = abs((poly.start_at - binance.start_at).total_seconds())
                overlap = min(poly.end_at, binance.end_at) > max(poly.start_at, binance.start_at)
                active = poly.start_at <= now < poly.end_at and binance.start_at <= now < binance.end_at
                if skew <= self.settings.match_tolerance_seconds and overlap and active:
                    pairs.append((skew, poly, binance))
        if not pairs:
            return None
        skew, poly, binance = min(pairs, key=lambda item: item[0])
        return poly, binance, skew

    async def _ensure_streams(self, poly_market: Market, binance_market: Market, skew: float) -> None:
        self._start_market_background_tasks(poly_market)
        key = (
            poly_market.up_token, poly_market.down_token,
            binance_market.up_token, binance_market.down_token,
            binance_market.up_market_id or "", binance_market.down_market_id or "",
        )
        if key == self._stream_key:
            self._active_pair = (poly_market, binance_market, skew)
            return
        for task in self._stream_tasks:
            task.cancel()
        if self._stream_tasks:
            await asyncio.gather(*self._stream_tasks, return_exceptions=True)
        self._books.clear()
        self._book_history.clear()
        self._poly_state.clear()
        self._binance_update_ms.clear()
        self._book_updated.clear()
        self._poly_book_updated.clear()
        self._last_poly_book_update_at = None
        up_id, down_id = binance_market.up_market_id, binance_market.down_market_id
        if not up_id or not down_id:
            raise FeedError("Binance market metadata is missing the outcome marketId needed for WebSocket topics")
        if str(up_id) == str(down_id):
            if binance_market.up_token == binance_market.down_token:
                raise FeedError("Binance binary market exposes the same token ID for UP and DOWN")
            # Current Binance metadata provides one binary marketId with UP and DOWN
            # outcome tokens. Its orderbook stream identifies only that marketId;
            # the stream's single book tracks UP, so derive DOWN at complementary prices.
            self._binance_id_outcomes = {str(up_id): "UP"}
            self._binance_shared_market_id = True
        else:
            self._binance_id_outcomes = {str(up_id): "UP", str(down_id): "DOWN"}
            self._binance_shared_market_id = False
        self._stream_key = key
        self._active_pair = (poly_market, binance_market, skew)
        self._stream_tasks = (
            asyncio.create_task(self._run_polymarket(poly_market), name="polymarket-orderbook-ws"),
            asyncio.create_task(self._run_binance(binance_market), name="binance-predict-orderbook-ws"),
        )

    def _market_watch_key(self, market: Market) -> str:
        return str(market.condition_id or market.key).lower()

    def _start_market_background_tasks(self, market: Market) -> None:
        watch_key = self._market_watch_key(market)
        if self.market_ready_callback is not None and watch_key not in self._market_ready_keys:
            self._market_ready_keys[watch_key] = None
            self._market_ready_keys.move_to_end(watch_key)
            while len(self._market_ready_keys) > MARKET_READY_CACHE_LIMIT:
                self._market_ready_keys.popitem(last=False)
            task = asyncio.create_task(
                self.market_ready_callback(market), name=f"polymarket-prepare-{market.key}"
            )
            self._background_tasks.add(task)

            def on_prepare_done(done: asyncio.Task[Any], key: str = watch_key) -> None:
                self._background_tasks.discard(done)
                if done.cancelled():
                    self._market_ready_keys.pop(key, None)
                    return
                error = done.exception()
                if error is not None:
                    self._market_ready_keys.pop(key, None)
                    _LOGGER.warning("Polymarket live-market preparation failed (%s)", type(error).__name__)

            task.add_done_callback(on_prepare_done)
        self._start_resolution_watcher(market)

    def _start_resolution_watcher(self, market: Market) -> None:
        if self.resolution_callback is None or not market.up_token or not market.down_token:
            return
        key = self._market_watch_key(market)
        if key in self._resolved_market_keys:
            return
        ws_task = self._resolution_watchers.get(key)
        rest_task = self._resolution_rest_watchers.get(key)
        if ((ws_task is not None and not ws_task.done())
                or (rest_task is not None and not rest_task.done())):
            return
        ws_task = asyncio.create_task(
            self._run_resolution_watcher(market), name=f"polymarket-resolution-{market.key}"
        )
        self._resolution_watchers[key] = ws_task
        rest_task = asyncio.create_task(
            self._run_resolution_rest_watcher(market),
            name=f"polymarket-resolution-rest-{market.key}",
        )
        self._resolution_rest_watchers[key] = rest_task

        def on_resolution_done(done: asyncio.Task[None], watch_key: str = key,
                               watchers: dict[str, asyncio.Task[None]] | None = None) -> None:
            if watchers is not None and watchers.get(watch_key) is done:
                watchers.pop(watch_key, None)
            if not done.cancelled() and done.exception() is not None:
                _LOGGER.warning("Polymarket resolution watcher stopped (%s)",
                                type(done.exception()).__name__)

        ws_task.add_done_callback(
            lambda done: on_resolution_done(done, watchers=self._resolution_watchers),
        )
        rest_task.add_done_callback(
            lambda done: on_resolution_done(done, watchers=self._resolution_rest_watchers),
        )

    async def _publish_market_resolution(self, market: Market, winner: str) -> None:
        key = self._market_watch_key(market)
        if (self.resolution_callback is None or key in self._resolved_market_keys
                or key in self._resolution_publish_inflight):
            return
        self._resolution_publish_inflight.add(key)
        try:
            await self.resolution_callback(market, winner, utc_now())
            self._resolved_market_keys[key] = None
            self._resolved_market_keys.move_to_end(key)
            while len(self._resolved_market_keys) > RESOLVED_MARKET_CACHE_LIMIT:
                self._resolved_market_keys.popitem(last=False)
            for watchers in (self._resolution_watchers, self._resolution_rest_watchers):
                task = watchers.get(key)
                if task is not None and task is not asyncio.current_task() and not task.done():
                    task.cancel()
        finally:
            self._resolution_publish_inflight.discard(key)

    async def _run_resolution_rest_watcher(self, market: Market) -> None:
        grace_seconds = max(0.0, float(getattr(self.settings, "resolution_grace_seconds", 900.0)))
        wait_until = market.end_at.timestamp() + grace_seconds
        delay = max(0.0, wait_until - time.time())
        if delay:
            await asyncio.sleep(delay)
        retry_seconds = 60.0
        last_error_key: str | None = None
        last_error_at = 0.0
        while not self._closed:
            key = self._market_watch_key(market)
            if key in self._resolved_market_keys:
                return
            try:
                winner = await self.poly.resolved_winner(market)
                if winner is not None:
                    await self._publish_market_resolution(market, winner)
                    return
                last_error_key = None
                retry_seconds = 300.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error_key = type(exc).__name__
                if error_key != last_error_key or time.monotonic() - last_error_at >= 300.0:
                    _LOGGER.warning("Polymarket Gamma resolution lookup failed (%s); retrying", error_key)
                    last_error_key = error_key
                    last_error_at = time.monotonic()
                retry_seconds = min(300.0, max(60.0, retry_seconds * 2.0))
            await asyncio.sleep(retry_seconds)

    async def _run_resolution_watcher(self, market: Market) -> None:
        grace_seconds = float(getattr(self.settings, "resolution_grace_seconds", 900.0))
        grace_seconds = max(0.0, grace_seconds)
        deadline = max(market.end_at.timestamp() + grace_seconds, time.time() + grace_seconds)
        delay = 1.0
        while not self._closed and time.time() <= deadline:
            connected_at = time.monotonic()
            heartbeat: asyncio.Task[None] | None = None
            try:
                async with websockets.connect(
                    POLYMARKET_WS_URL, ping_interval=None, open_timeout=10, close_timeout=3,
                    max_queue=64,
                ) as ws:
                    await ws.send(json.dumps({
                        "type": "market", "assets_ids": [market.up_token, market.down_token],
                        "custom_feature_enabled": True,
                    }))
                    heartbeat = asyncio.create_task(self._polymarket_heartbeat(ws))
                    delay = 1.0
                    async for raw in ws:
                        if isinstance(raw, str) and raw.upper() in {"PING", "PONG"}:
                            if raw.upper() == "PING":
                                await ws.send("PONG")
                            continue
                        try:
                            decoded = json.loads(raw)
                        except (json.JSONDecodeError, TypeError):
                            continue
                        messages = decoded if isinstance(decoded, list) else [decoded]
                        for message in messages:
                            if not isinstance(message, Mapping):
                                continue
                            event_type = str(_value(message, "event_type", "eventType", default="")).lower()
                            if event_type != "market_resolved":
                                continue
                            payload = message.get("payload") if isinstance(message.get("payload"), Mapping) else message
                            winner = str(_value(payload, "winning_asset_id", "winningAssetId", default=""))
                            if winner not in {market.up_token, market.down_token}:
                                continue
                            assert self.resolution_callback is not None
                            await self._publish_market_resolution(market, winner)
                            return
                    if time.time() > deadline:
                        return
                    raise ConnectionError("Polymarket resolution WebSocket closed")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                _LOGGER.warning("Polymarket resolution watcher disconnected (%s); reconnecting in %.1fs",
                                type(exc).__name__, delay)
                remaining = deadline - time.time()
                if remaining <= 0:
                    return
                await asyncio.sleep(min(remaining, delay + random.uniform(0.0, min(1.0, delay * 0.25))))
                delay = 1.0 if time.monotonic() - connected_at >= 30.0 else min(delay * 2.0, 30.0)
            finally:
                if heartbeat is not None:
                    heartbeat.cancel()
                    await asyncio.gather(heartbeat, return_exceptions=True)

    def _snapshot_if_ready(self) -> PairSnapshot | None:
        if self._active_pair is None:
            return None
        poly_market, binance_market, skew = self._active_pair
        keys = (("polymarket", "UP"), ("polymarket", "DOWN"), ("binance", "UP"), ("binance", "DOWN"))
        if any(key not in self._books for key in keys):
            return None
        return PairSnapshot(
            poly_market.key, poly_market, binance_market,
            {key: self._books[key] for key in keys}, utc_now(), skew,
        )

    def snapshot_at(self, at_epoch: float) -> PairSnapshot | None:
        """Return the newest in-memory order books received by this instant."""
        if self._active_pair is None:
            return None
        poly_market, binance_market, skew = self._active_pair
        keys = (("polymarket", "UP"), ("polymarket", "DOWN"),
                ("binance", "UP"), ("binance", "DOWN"))
        books: dict[tuple[str, str], Book] = {}
        for key in keys:
            history = self._book_history.get(key)
            if not history:
                return None
            for book in reversed(history):
                if book.received_at.timestamp() <= at_epoch + 1e-9:
                    books[key] = book
                    break
            else:
                return None
        return PairSnapshot(
            poly_market.key, poly_market, binance_market, books,
            datetime.fromtimestamp(at_epoch, tz=timezone.utc), skew,
        )

    def _remember_book(self, key: tuple[str, str], book: Book) -> None:
        history = self._book_history.setdefault(key, deque())
        shares = float(self.settings.min_shares)
        bids = _levels_for_shares(book.bids, shares)
        asks = _levels_for_shares(book.asks, shares)
        if bids is book.bids and asks is book.asks:
            history.append(book)
        else:
            history.append(Book(
                book.venue, book.outcome, book.token_id, bids, asks,
                book.received_at, book.source_at,
                book.request_started_at, book.request_rtt_ms,
            ))
        cutoff = book.received_at.timestamp() - BOOK_HISTORY_SECONDS
        while len(history) > 1 and history[0].received_at.timestamp() < cutoff:
            history.popleft()

    def _clear_venue_books(self, venue: str) -> None:
        for key in tuple(self._books):
            if key[0] == venue:
                del self._books[key]
        for key in tuple(self._book_history):
            if key[0] == venue:
                del self._book_history[key]
        if venue == "polymarket":
            self._poly_state.clear()
            self._poly_book_updated.clear()
            self._last_poly_book_update_at = None
        else:
            self._binance_update_ms.clear()
        self._book_updated.set()

    async def _run_polymarket(self, market: Market) -> None:
        delay = 1.0
        token_outcomes = {market.up_token: "UP", market.down_token: "DOWN"}
        while not self._closed:
            self._clear_venue_books("polymarket")
            connected_at = time.monotonic()
            try:
                async with websockets.connect(
                    POLYMARKET_WS_URL, ping_interval=None, open_timeout=10, close_timeout=3,
                ) as ws:
                    await ws.send(json.dumps({
                        "type": "market", "assets_ids": [market.up_token, market.down_token],
                        "custom_feature_enabled": True,
                    }))
                    self._record_subscription("polymarket", market, {
                        "status": "subscribed", "token_ids": [market.up_token, market.down_token],
                    })
                    heartbeat = asyncio.create_task(self._polymarket_heartbeat(ws))
                    try:
                        async for raw in ws:
                            if isinstance(raw, str) and raw.upper() in {"PING", "PONG"}:
                                if raw.upper() == "PING":
                                    await ws.send("PONG")
                                continue
                            self._handle_polymarket_message(raw, token_outcomes)
                    finally:
                        heartbeat.cancel()
                        await asyncio.gather(heartbeat, return_exceptions=True)
                raise ConnectionError("Polymarket market WebSocket closed")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._clear_venue_books("polymarket")
                _LOGGER.warning("Polymarket orderbook WebSocket disconnected (%s); reconnecting in %.1fs",
                                type(exc).__name__, delay)
                await asyncio.sleep(delay + random.uniform(0.0, min(1.0, delay * 0.25)))
                delay = 1.0 if time.monotonic() - connected_at >= 30.0 else min(delay * 2.0, 30.0)

    async def _polymarket_heartbeat(self, ws: Any) -> None:
        while True:
            await asyncio.sleep(10.0)
            await ws.send("PING")

    def _handle_polymarket_message(self, raw: Any, token_outcomes: Mapping[str, str]) -> None:
        try:
            decoded = json.loads(raw)
        except (json.JSONDecodeError, TypeError) as exc:
            raise FeedError("Polymarket sent malformed WebSocket JSON") from exc
        messages = decoded if isinstance(decoded, list) else [decoded]
        for message in messages:
            if not isinstance(message, Mapping):
                continue
            event_type = str(_value(message, "event_type", "eventType", default="")).lower()
            if event_type == "book":
                token = str(_value(message, "asset_id", "assetId", "token_id", default=""))
                outcome = token_outcomes.get(token)
                if outcome is None:
                    continue
                source_at = _source_timestamp(message, "timestamp", "updateTimestampMs")
                previous = self._poly_state.get(token)
                if previous and source_at and previous.get("last_source_at") and source_at < previous["last_source_at"]:
                    continue
                received = utc_now()
                bids = {level.price: level.size for level in _levels(message.get("bids"), reverse=True)}
                asks = {level.price: level.size for level in _levels(message.get("asks"), reverse=False)}
                self._poly_state[token] = {
                    "bids": bids, "asks": asks, "source_at": source_at, "last_source_at": source_at,
                }
                self._publish_ws_book("polymarket", outcome, token, bids, asks, received, source_at)
            elif event_type == "price_change":
                changes = _value(message, "price_changes", "priceChanges", default=())
                if not isinstance(changes, Sequence) or isinstance(changes, (str, bytes)):
                    continue
                event_source_at = _source_timestamp(message, "timestamp", "updateTimestampMs")
                received = utc_now()
                touched: set[str] = set()
                for change in changes:
                    if not isinstance(change, Mapping):
                        continue
                    token = str(_value(change, "asset_id", "assetId", "token_id", default=""))
                    outcome = token_outcomes.get(token)
                    state = self._poly_state.get(token)
                    if outcome is None or state is None:
                        continue  # wait for a full book seed after connect
                    source_at = _source_timestamp(change, "timestamp", "updateTimestampMs") or event_source_at
                    if source_at and state.get("last_source_at") and source_at < state["last_source_at"]:
                        continue
                    try:
                        price, size = float(change["price"]), float(change["size"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    if not math.isfinite(price) or not math.isfinite(size) or not 0.0 < price < 1.0 or size < 0.0:
                        continue
                    side = str(change.get("side", "")).upper()
                    levels = state["bids"] if side == "BUY" else state["asks"] if side == "SELL" else None
                    if levels is None:
                        continue
                    if size == 0.0:
                        levels.pop(price, None)
                    else:
                        levels[price] = size
                    state["source_at"] = source_at
                    if source_at is not None:
                        state["last_source_at"] = source_at
                    touched.add(token)
                for token in touched:
                    state = self._poly_state[token]
                    self._publish_ws_book(
                        "polymarket", token_outcomes[token], token, state["bids"], state["asks"],
                        received, state.get("source_at"),
                    )

    def _handle_binance_message(self, raw: Any) -> None:
        try:
            envelope = json.loads(raw)
        except (json.JSONDecodeError, TypeError) as exc:
            raise FeedError("Binance sent malformed WebSocket JSON") from exc
        messages = envelope if isinstance(envelope, list) else [envelope]
        for message in messages:
            if not isinstance(message, Mapping):
                continue
            payload: Any = message.get("data", message)
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except json.JSONDecodeError as exc:
                    if str(message.get("type", "")).upper() == "COMMAND":
                        try:
                            ack_code = int(message.get("code"))
                        except (TypeError, ValueError):
                            ack_code = None
                        if ack_code == 0:
                            continue
                        if ack_code is not None:
                            raise FeedError(
                                f"Binance orderbook subscription failed with code {ack_code}"
                            ) from exc
                    raise FeedError("Binance orderbook envelope contains malformed data JSON") from exc
            updates = payload if isinstance(payload, list) else [payload]
            for update in updates:
                if not isinstance(update, Mapping) or update.get("msgType") != "orderbook":
                    continue
                market_id = str(_value(update, "marketId", "market_id", default=""))
                outcome = self._binance_id_outcomes.get(market_id)
                if outcome is None:
                    continue
                raw_timestamp = _value(update, "updateTimestampMs", "timestamp")
                try:
                    update_ms = int(raw_timestamp)
                except (ValueError, TypeError):
                    continue
                if update_ms < self._binance_update_ms.get(outcome, -1):
                    continue
                self._binance_update_ms[outcome] = update_ms
                token = self._active_pair[1].up_token if outcome == "UP" else self._active_pair[1].down_token
                received = utc_now()
                source_at = _source_timestamp(update, "updateTimestampMs", "timestamp")
                self._publish_ws_book(
                    "binance", outcome, token, update.get("bids"), update.get("asks"), received, source_at,
                )
                if self._binance_shared_market_id and outcome == "UP":
                    up_book = self._books[("binance", "UP")]
                    down_token = self._active_pair[1].down_token
                    down_book = _complement_binary_book(up_book, down_token)
                    self._books[("binance", "DOWN")] = down_book
                    self._remember_book(("binance", "DOWN"), down_book)
                    self._book_updated.set()

    def _publish_ws_book(self, venue: str, outcome: str, token: str, bids: Any, asks: Any,
                         received: datetime, source_at: datetime | None) -> None:
        key = (venue, outcome)
        book = _ws_book(venue, outcome, token, bids, asks, received, source_at)
        self._books[key] = book
        self._remember_book(key, book)
        self._book_updated.set()
        if venue == "polymarket":
            self._last_poly_book_update_at = received
            self._poly_book_updated.set()

    async def _run_binance(self, market: Market) -> None:
        assert market.up_market_id is not None and market.down_market_id is not None
        market_ids = tuple(dict.fromkeys((str(market.up_market_id), str(market.down_market_id))))
        delay = 1.0
        while not self._closed:
            self._clear_venue_books("binance")
            connected_at = time.monotonic()
            try:
                url = self.binance.websocket_url(market_ids)
                async with websockets.connect(
                    url, additional_headers={"X-MBX-APIKEY": self.binance.api_key},
                    ping_interval=30.0, ping_timeout=15.0, open_timeout=10, close_timeout=3,
                ) as ws:
                    self._record_subscription("binance", market, {
                        "status": "subscribed", "market_ids": list(market_ids),
                    })
                    async for raw in ws:
                        self._handle_binance_message(raw)
                raise ConnectionError("Binance Predict orderbook WebSocket closed")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._clear_venue_books("binance")
                _LOGGER.warning("Binance Predict orderbook WebSocket disconnected (%s); reconnecting in %.1fs",
                                type(exc).__name__, delay)
                await asyncio.sleep(delay + random.uniform(0.0, min(1.0, delay * 0.25)))
                delay = 1.0 if time.monotonic() - connected_at >= 30.0 else min(delay * 2.0, 30.0)
