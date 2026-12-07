from __future__ import annotations

import asyncio
import concurrent.futures
import inspect
import logging
import math
import os
import re
import time
from collections import OrderedDict
from contextvars import ContextVar, Token
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_UP
from typing import Any, Callable

from .credstore_bridge import fetch_private_key
from .live_cancel_worker import LiveGtcCancelWorker
from .models import Fill, Market
from .storage import Store
from .rust_order_gateway import (
    PreparedRustOrder,
    RustOrderGateway,
    RustOrderGatewayError,
)

logger = logging.getLogger(__name__)

_ACTIVE_ORDER_TRACE: ContextVar[dict[str, Any] | None] = ContextVar(
    "active_polymarket_order_trace", default=None
)
_ORDER_HTTP_ATTEMPT_EXTENSION = "paper_btc_live_order_http_attempt"
_METADATA_HTTP_ATTEMPT_EXTENSION = "paper_btc_live_metadata_http_attempt"
_MARKET_BOOK_HTTP_ATTEMPT_EXTENSION = "paper_btc_live_market_book_http_attempt"
_HTTPCORE_TRACE_EVENT_PREFIXES = (
    "connection.connect_tcp.",
    "connection.start_tls.",
    "http2.send_connection_init.",
    "http2.send_request_headers.",
    "http2.send_request_body.",
    "http2.receive_response_headers.",
    "http11.send_request_headers.",
    "http11.send_request_body.",
    "http11.receive_response_headers.",
)


def _market_buy_amount_for_shares(shares: str | Decimal, max_price: str | Decimal) -> Decimal:
    """Return a cent-rounded-up USDC budget for the requested shares at the cap."""
    amount = Decimal(str(shares)) * Decimal(str(max_price))
    return amount.quantize(Decimal("0.01"), rounding=ROUND_UP)


class LiveOrderUnknown(RuntimeError):
    """The request may have reached Polymarket, but its fill is not known."""

    def __init__(self, message: str, *, diagnostic_fields: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.diagnostic_fields = dict(diagnostic_fields or {})


class LiveFakNoFill(RuntimeError):
    """A FAK received an explicit rejection stating that it matched nothing."""

    def __init__(self, message: str, *, diagnostic_fields: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.diagnostic_fields = dict(diagnostic_fields or {})


class LiveBalanceAllowanceRejected(LiveFakNoFill):
    """A sell was definitively rejected because shares or allowance were unavailable."""


_SENSITIVE_HEX_RE = re.compile(r"(?i)\b0x[a-f0-9]{40,64}\b")
_FAK_NO_FILL_MESSAGE = (
    "no orders found to match with fak order. "
    "fak orders are partially filled or killed if no match is found."
)
_FAK_NO_FILL_MESSAGE_PREFIX = "no orders found to match with fak order"
_FAK_NO_FILL_CODES = frozenset({"fak_not_filled", "no_matching_orders"})


def _safe_diagnostic_text(value: Any, *, limit: int = 500) -> str:
    text = _SENSITIVE_HEX_RE.sub("0x[redacted]", str(value))
    return text[:limit]


def _request_rejection_diagnostics(exc: Exception) -> dict[str, Any]:
    fields: dict[str, Any] = {"sdk_error_type": type(exc).__name__}
    extra = getattr(exc, "details", None)
    if isinstance(extra, dict):
        for name in (
            "sdk_post_order_ms", "sdk_post_started_epoch_ns",
            "sdk_post_completed_epoch_ns",
        ):
            if name in extra:
                fields[name] = extra[name]
    fields["sdk_error_message"] = _safe_diagnostic_text(exc)
    status = getattr(exc, "status", None) or getattr(exc, "status_code", None)
    if status is not None:
        fields["sdk_status"] = status
    for name in ("status", "code", "retry_after", "restriction"):
        if hasattr(exc, name):
            fields[f"sdk_{name}"] = getattr(exc, name)
    return fields


def _is_definitive_client_rejection(exc: Exception) -> bool:
    """An explicit 4xx response rejects the request; transport failures remain unknown."""
    try:
        status = int(getattr(exc, "status", None) or getattr(exc, "status_code", 0) or 0)
    except (TypeError, ValueError, OverflowError):
        return False
    message = str(exc).lower()
    return (400 <= status < 500 and status not in {408, 409}
            and "duplicate" not in message and "already exists" not in message)


def _is_explicit_fak_no_fill(exc: Exception) -> bool:
    if getattr(exc, "status", None) != 400:
        return False
    if str(getattr(exc, "code", "") or "").strip().casefold() in _FAK_NO_FILL_CODES:
        return True
    message = " ".join(str(exc).strip().casefold().split())
    return message == _FAK_NO_FILL_MESSAGE or message.startswith(_FAK_NO_FILL_MESSAGE_PREFIX)


def _is_explicit_fak_no_fill_response(response: Any) -> bool:
    code = str(_field(response, "code", default="") or "").strip().casefold()
    if code in _FAK_NO_FILL_CODES:
        return True
    message = " ".join(
        str(_field(response, "message", "error", default="") or "").strip().casefold().split()
    )
    return message == _FAK_NO_FILL_MESSAGE or message.startswith(_FAK_NO_FILL_MESSAGE_PREFIX)


_BALANCE_ALLOWANCE_REJECTION_PHRASES = (
    "not enough balance / allowance",
    "balance is not enough",
    "allowance is not enough",
    "insufficient balance",
    "insufficient allowance",
    "not enough balance",
    "not enough allowance",
)


def _contains_balance_allowance_rejection(value: Any) -> bool:
    message = " ".join(str(value or "").strip().casefold().split())
    return any(phrase in message for phrase in _BALANCE_ALLOWANCE_REJECTION_PHRASES)


def _is_explicit_balance_allowance_rejection(exc: Exception) -> bool:
    return getattr(exc, "status", None) == 400 and _contains_balance_allowance_rejection(exc)


def _is_explicit_balance_allowance_rejection_response(response: Any) -> bool:
    message = _field(response, "message", "error", "error_msg", "errorMsg", default="")
    return _contains_balance_allowance_rejection(message)


def _field(value: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if isinstance(value, dict) and name in value:
            return value[name]
        candidate = getattr(value, name, None)
        if candidate is not None:
            return candidate
    return default


def _post_amount_diagnostics(response: Any) -> dict[str, str | None]:
    amounts = {}
    for field, aliases in (
        ("making", ("making_amount", "makingAmount", "maker_amount", "makerAmount")),
        ("taking", ("taking_amount", "takingAmount", "taker_amount", "takerAmount")),
    ):
        amount = _field(response, *aliases)
        amounts[f"post_{field}_amount"] = None if amount is None else _safe_diagnostic_text(amount, limit=80)
    return amounts


def _post_rejection_kind(message: Any, status: Any = None) -> str:
    reason = str(message or "").lower()
    if _contains_balance_allowance_rejection(reason):
        return "insufficient_balance_or_allowance"
    if "min size" in reason or "minimum size" in reason or "invalid_order_min_size" in reason:
        return "below_minimum_order"
    if "tick" in reason:
        return "invalid_tick_size"
    if str(status) == "429":
        return "rate_limited"
    if str(status) in {"401", "403"}:
        return "authentication_or_restriction"
    if str(status) == "425":
        return "matching_engine_restarting"
    return "explicit_client_rejection"


def _post_fill(response: Any, side: str, requested_qty: float, fee_rate: float) -> Fill | None:
    status = _event_status(_field(response, "status", default=""))
    if status not in {"matched", "filled"}:
        return None
    making = _field(response, "making_amount", "makingAmount", "maker_amount", "makerAmount")
    taking = _field(response, "taking_amount", "takingAmount", "taker_amount", "takerAmount")
    try:
        maker, taker = Decimal(str(making)), Decimal(str(taking))
    except (InvalidOperation, TypeError, ValueError):
        return None
    qty, notional = (taker, maker) if side.upper() == "BUY" else (maker, taker)
    if not (qty.is_finite() and notional.is_finite() and 0 < notional < qty):
        return None
    # SDK objects expose display units. The raw camel-case wire payload can
    # expose integer amounts with six decimals.
    if qty > Decimal(str(requested_qty)) and isinstance(response, dict) and (
        "makingAmount" in response and "takingAmount" in response
        and qty == qty.to_integral_value() and notional == notional.to_integral_value()
    ):
        qty, notional = qty.scaleb(-6), notional.scaleb(-6)
    if not (Decimal("0.000001") <= qty <= Decimal(str(requested_qty))):
        return None
    shares, value = float(qty), float(notional)
    vwap = value / shares
    return Fill(
        requested_qty=requested_qty, filled_qty=shares, notional=value,
        fee=shares * fee_rate * vwap * (1.0 - vwap), vwap=vwap,
        levels=({"price": vwap, "available_size": shares, "filled_size": shares},),
        filled_at_epoch=time.time(),
    )


def _event_status(value: Any) -> str:
    """Normalize SDK enums and wire strings to their final status token."""
    raw = getattr(value, "value", None)
    if not isinstance(raw, str):
        raw = getattr(value, "name", value)
    text = str(raw or "").strip().casefold()
    return text.rsplit(".", 1)[-1].replace(" ", "_")


def _epoch_seconds(value: Any) -> float | None:
    if value is None:
        return None
    timestamp = getattr(value, "timestamp", None)
    if callable(timestamp):
        try:
            return float(timestamp())
        except (TypeError, ValueError, OverflowError, OSError):
            return None
    text = str(value).strip()
    try:
        numeric = float(text)
    except (TypeError, ValueError, OverflowError):
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except (TypeError, ValueError, OverflowError, OSError):
            return None
    if numeric > 100_000_000_000_000_000:
        numeric /= 1_000_000_000.0
    elif numeric > 100_000_000_000_000:
        numeric /= 1_000_000.0
    elif numeric > 100_000_000_000:
        numeric /= 1000.0
    return numeric if math.isfinite(numeric) and numeric > 0 else None


def _user_event_payload(event: Any) -> tuple[str, Any]:
    """Return the canonical User WS event kind and its nested payload.

    Current SDK versions wrap order/trade fields in ``event.payload``. Older
    SDK releases exposed those fields directly, so both wire shapes remain
    supported.
    """
    raw_kind = _field(event, "type", "event_type", "eventType", default="")
    kind = _event_status(raw_kind)
    payload = _field(event, "payload", default=None)
    if payload is None:
        payload = event
    if kind.endswith("_order") or kind == "order":
        kind = "order"
    elif kind.endswith("_trade") or kind == "trade":
        kind = "trade"
    else:
        # Some SDK wrappers keep the event kind only in the nested object.
        nested_kind = _event_status(_field(payload, "type", "event_type", default=""))
        if nested_kind.endswith("_order") or nested_kind == "order":
            kind = "order"
        elif nested_kind.endswith("_trade") or nested_kind == "trade":
            kind = "trade"
    return kind, payload


def _signed_order_diagnostics(signed_order: Any, side: str) -> dict[str, Any]:
    maker_amount = _field(signed_order, "maker_amount", "makerAmount")
    taker_amount = _field(signed_order, "taker_amount", "takerAmount")
    share_amount = maker_amount if side.upper() == "SELL" else taker_amount
    fields: dict[str, Any] = {
        "sdk_signed_maker_amount": str(maker_amount) if maker_amount is not None else None,
        "sdk_signed_taker_amount": str(taker_amount) if taker_amount is not None else None,
        "sdk_order_price_source": "signed_order_amount_ratio",
    }
    try:
        maker = Decimal(str(maker_amount))
        taker = Decimal(str(taker_amount))
        shares = Decimal(str(share_amount)) / Decimal("1000000")
        if maker <= 0 or taker <= 0:
            raise InvalidOperation
        # SELL offers outcome shares (maker) for collateral (taker); BUY does the reverse.
        price = taker / maker if side.upper() == "SELL" else maker / taker
        if not price.is_finite() or price <= 0:
            raise InvalidOperation
    except (InvalidOperation, TypeError, ValueError, ZeroDivisionError):
        fields["sdk_order_price"] = None
        fields["sdk_signed_share_qty"] = None
    else:
        fields["sdk_order_price"] = float(price)
        fields["sdk_signed_share_qty"] = format(shares, "f")
    return fields


class PolymarketLiveExecutor:
    """Authenticated Polymarket order execution through the unified Python SDK."""

    _HTTP_KEEPALIVE_INTERVAL_SECONDS = 20.0
    _HTTP_KEEPALIVE_WARNING_INTERVAL_SECONDS = 300.0
    # SQLite is the durable source of truth; keep only a small working set in RAM.
    _USER_EVENT_CACHE_LIMIT = 128
    _USER_TRADE_CACHE_PER_ORDER = 16
    _USER_STREAM_RECONNECT_MAX_SECONDS = 30.0
    _VERIFIED_MARKET_CACHE_LIMIT = 16
    # Keep reads bounded while leaving room for the Rust gateway's 7 s SDK
    # deadline plus its JSON-lines response handoff.
    _GTC_REST_CALL_TIMEOUT_SECONDS = 8.5
    _ORDER_POST_TIMEOUT_SECONDS = 9.5
    _EXACT_BUY_PRESIGN_TTL_SECONDS = 1.0
    _MAX_EXACT_BUY_PRESIGNED_ORDERS = 32

    def __init__(self, fee_rate: float, *, store: Store | None = None) -> None:
        self.fee_rate = float(fee_rate)
        self.store = store
        self.client: Any | None = None
        self._client_context: Any | None = None
        self._verified_markets: OrderedDict[
            str, tuple[set[str], set[str], Decimal]
        ] = OrderedDict()
        self._timing_hook_clients: set[int] = set()
        self._http_keepalive_task: asyncio.Task[Any] | None = None
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._last_keepalive_warning_monotonic = 0.0
        self._prepared_buy_orders: dict[
            tuple[str, str, str], tuple[Any, int, tuple[str, str, str, str]]
        ] = {}
        self._prepared_buy_pool_specs: dict[
            tuple[str, str, str, str], tuple[Market, str, Decimal, int]
        ] = {}
        self._prepared_buy_pool_ready: set[tuple[str, str, str, str]] = set()
        self._prepared_buy_refills_inflight: set[tuple[str, str, str]] = set()
        self._prepared_sell_orders: dict[
            tuple[str, str, str, str], tuple[Any, int]
        ] = {}
        self._user_stream_task: asyncio.Task[Any] | None = None
        self._user_stream_connected = False
        self._user_state_changed = asyncio.Event()
        self._user_order_states: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._user_trade_rows: OrderedDict[str, OrderedDict[str, dict[str, Any]]] = OrderedDict()
        self._tracked_gtc_orders: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._user_order_intents: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._resolved_user_order_intents: OrderedDict[str, str] = OrderedDict()
        self._gtc_cancel_worker: LiveGtcCancelWorker | None = None
        self._rust_order_gateway: RustOrderGateway | None = None
        self._order_engine_name = "python"
        self._gtc_cancel_futures: dict[
            str, concurrent.futures.Future[dict[str, Any]]
        ] = {}
        self._main_loop: asyncio.AbstractEventLoop | None = None

    def _is_connected(self) -> bool:
        return self._rust_order_gateway is not None or self.client is not None

    async def _cancel_from_worker_loop(self, order_id: str) -> dict[str, Any]:
        loop = self._main_loop
        if loop is None or loop.is_closed() or self._rust_order_gateway is None:
            raise RuntimeError("shared Rust CLOB gateway is unavailable for cancel request")
        owner = None if self.store is None else self.store.live_order_owner(str(order_id))
        if (owner is None or bool(owner.get("ownership_conflict"))
                or str(owner.get("order_type") or "").upper() not in {"GTC", "GTD"}):
            if self.store is not None:
                self.store.record_runtime_event(
                    run_id="rust-cancel-worker",
                    event_type="live_order_ownership_check_failed",
                    venue="polymarket",
                    details={
                        "order_id": str(order_id),
                        "owner": owner,
                        "cancel_skipped": True,
                    },
                )
            raise RuntimeError("refusing to cancel an order without a unique persisted GTC owner")
        concurrent_future = asyncio.run_coroutine_threadsafe(
            self._rust_order_gateway.cancel_order(str(order_id)), loop,
        )
        return await asyncio.wrap_future(concurrent_future)

    async def connect(self) -> None:
        order_engine = os.environ.get("PAIR_LIVE_ORDER_ENGINE", "rust").strip().casefold()
        if order_engine != "rust":
            raise ValueError("PAIR_LIVE_ORDER_ENGINE must be 'rust'; Python CLOB engine is disabled")
        self._order_engine_name = order_engine
        self._main_loop = asyncio.get_running_loop()

        try:
            private_key = fetch_private_key()
            logger.info("LIVE_SIGNER_KEY_RESOLVED source=credstore")
        except Exception as exc:
            # Match the existing trader: prefer credstore, with .env as an
            # optional local fallback. Never log credential payloads.
            private_key = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
            if private_key:
                logger.warning(
                    "LIVE_SIGNER_KEY_CREDSTORE_FALLBACK error_type=%s",
                    type(exc).__name__,
                )
        wallet = os.environ.get("POLYMARKET_WALLET_ADDRESS", "").strip() or None
        relayer_key = os.environ.get("POLYMARKET_RELAYER_API_KEY", "").strip()
        relayer_address = os.environ.get("POLYMARKET_RELAYER_API_KEY_ADDRESS", "").strip()
        if order_engine == "rust":
            if self.store is None:
                raise ValueError("Rust live order engine requires the durable order-intent Store")
            wallet_type = os.environ.get("PAIR_POLYMARKET_WALLET_TYPE", "").strip()
            missing = [
                name for name, value in (
                    ("POLYMARKET_PRIVATE_KEY", private_key),
                    ("PAIR_POLYMARKET_WALLET_TYPE", wallet_type),
                ) if not value
            ]
            if wallet_type.upper() != "EOA" and not wallet:
                missing.append("POLYMARKET_WALLET_ADDRESS")
            if missing:
                raise ValueError("Rust live mode requires credentials: " + ", ".join(missing))
            rust_gateway = RustOrderGateway(
                private_key=private_key,
                wallet=wallet,
                wallet_type=wallet_type,
            )
            rust_gateway.set_event_handler(self._on_rust_gateway_event)
            self._rust_order_gateway = rust_gateway
            try:
                await rust_gateway.start()
            except Exception:
                await self.close()
                raise
            connected_wallet = str(rust_gateway.connected_wallet or wallet or "unknown")
            connected_type = str(rust_gateway.connected_wallet_type or wallet_type)
        else:
            from polymarket import AsyncSecureClient, RelayerApiKey

            missing = [
                name
                for name, value in (
                    ("POLYMARKET_PRIVATE_KEY", private_key),
                    ("POLYMARKET_RELAYER_API_KEY", relayer_key),
                    ("POLYMARKET_RELAYER_API_KEY_ADDRESS", relayer_address),
                )
                if not value
            ]
            if missing:
                raise ValueError("live mode requires credentials: " + ", ".join(missing))

            context = await AsyncSecureClient.create(
                private_key=private_key,
                wallet=wallet,
                api_key=RelayerApiKey(key=relayer_key, address=relayer_address),
            )
            self._client_context = context
            self.client = await context.__aenter__()
            connected_wallet = str(_field(self.client, "wallet", default=wallet or "unknown"))
            connected_type = str(_field(self.client, "wallet_type", default="unknown"))
            if wallet and connected_wallet.lower() != wallet.lower():
                await self.close()
                raise ValueError("connected Polymarket wallet does not match POLYMARKET_WALLET_ADDRESS")
        cancel_worker = LiveGtcCancelWorker(
            private_key=private_key,
            wallet=connected_wallet,
            relayer_key=relayer_key,
            relayer_address=relayer_address,
            order_engine=order_engine,
            wallet_type=connected_type,
            cancel_callback=self._cancel_from_worker_loop if order_engine == "rust" else None,
        )
        self._gtc_cancel_worker = cancel_worker
        try:
            await cancel_worker.start()
        except Exception:
            await self.close()
            raise
        if order_engine == "python":
            self._install_http_timing_hooks()
            self._http_keepalive_task = asyncio.create_task(
                self._keep_order_http_connection_alive(),
                name="polymarket-order-http-keepalive",
            )
        logger.info("LIVE_ACCOUNT_CONNECTED wallet=%s wallet_type=%s", connected_wallet, connected_type)
        if order_engine == "python":
            self._user_stream_task = asyncio.create_task(
                self._run_user_stream(), name="polymarket-user-order-stream"
            )

    async def _on_rust_gateway_event(self, message: dict[str, Any]) -> None:
        if message.get("type") == "stream_status":
            stream_state = str(message.get("state", "")).lower()
            connected = stream_state == "connected"
            self._user_stream_connected = connected
            if stream_state in {"connected", "subscribed"}:
                self._schedule_user_stream_reconciliation()
            return
        event_type = str(message.get("event_type", "") or "").lower()
        payload = message.get("payload")
        if event_type in {"order", "trade"} and isinstance(payload, dict):
            await self._record_user_event({"type": event_type, "payload": payload}, source="RUST_USER_WS")

    def _schedule_user_stream_reconciliation(self) -> None:
        task = asyncio.create_task(
            self._reconcile_user_stream_gap(), name="polymarket-user-stream-reconciliation",
        )
        self._background_tasks.add(task)

        def report(done: asyncio.Task[Any]) -> None:
            self._background_tasks.discard(done)
            if done.cancelled():
                return
            error = done.exception()
            if error is not None:
                logger.warning("LIVE_USER_WS_RECONCILIATION_FAILED error_type=%s", type(error).__name__)

        task.add_done_callback(report)

    def _remember_user_order(self, order_id: str, payload: Any, source: str) -> None:
        if not order_id:
            return
        state = dict(self._user_order_states.get(order_id, {}))
        status = _event_status(_field(payload, "status", default=""))
        terminal = {"matched", "filled", "canceled", "cancelled", "expired"}
        old_status = _event_status(state.get("status", ""))
        if status and not (old_status in terminal and status not in terminal):
            state["status"] = status
        raw = _field(payload, "size_matched", "sizeMatched")
        if raw is not None:
            try:
                qty = Decimal(str(raw))
                previous = Decimal(str(state.get("size_matched", "-1")))
                if qty.is_finite() and qty >= 0:
                    state["size_matched"] = format(max(qty, previous), "f")
                    if str(source).upper().endswith("USER_WS"):
                        previous_ws = Decimal(str(state.get("user_ws_size_matched", "-1")))
                        state["user_ws_size_matched"] = format(max(qty, previous_ws), "f")
            except (InvalidOperation, TypeError, ValueError):
                pass
        if str(source).upper().endswith("USER_WS") and status:
            old_ws_status = _event_status(state.get("user_ws_status", ""))
            if not (old_ws_status in terminal and status not in terminal):
                state["user_ws_status"] = status
        state["source"] = source
        self._user_order_states[order_id] = state
        self._user_order_states.move_to_end(order_id)
        while len(self._user_order_states) > self._USER_EVENT_CACHE_LIMIT:
            self._user_order_states.popitem(last=False)
        self._user_state_changed.set()

    def register_user_order_intent(
        self, intent_key: str, *, asset_id: str, condition_id: str,
        side: str, requested_qty: float, price: Any, intent_epoch: float,
    ) -> None:
        if not intent_key:
            return
        self._user_order_intents[intent_key] = {
            "asset_id": str(asset_id), "condition_id": str(condition_id).lower(),
            "side": str(side).upper(), "requested_qty": str(requested_qty),
            "price": str(price), "intent_epoch": float(intent_epoch),
        }
        self._user_order_intents.move_to_end(intent_key)
        while len(self._user_order_intents) > self._USER_EVENT_CACHE_LIMIT:
            self._user_order_intents.popitem(last=False)

    def resolved_user_order_intent(self, intent_key: str) -> str | None:
        order_id = self._resolved_user_order_intents.get(str(intent_key))
        if order_id is not None:
            self._resolved_user_order_intents.move_to_end(str(intent_key))
        return order_id

    def forget_user_order_intent(self, intent_key: str) -> None:
        key = str(intent_key or "")
        if not key:
            return
        self._user_order_intents.pop(key, None)
        self._resolved_user_order_intents.pop(key, None)

    def _associate_user_order_intent(self, order_id: str, payload: Any) -> str | None:
        asset_id = str(_field(payload, "asset_id", "assetId", "token_id", "tokenId", default="") or "")
        condition_id = str(_field(payload, "market", "condition_id", "conditionId", default="") or "").lower()
        side = _event_status(_field(payload, "side", default="")).upper()
        raw_size = _field(payload, "original_size", "originalSize", "size", default=None)
        raw_price = _field(payload, "price", default=None)
        created_epoch = _epoch_seconds(_field(
            payload, "created_at", "createdAt", "timestamp", default=None,
        ))
        if not asset_id or side not in {"BUY", "SELL"} or raw_size is None or raw_price is None:
            return None
        try:
            size = Decimal(str(raw_size))
            price = Decimal(str(raw_price))
        except (InvalidOperation, TypeError, ValueError):
            return None
        matches = []
        for intent_key, intent in self._user_order_intents.items():
            if asset_id != intent["asset_id"] or side != intent["side"]:
                continue
            if condition_id and condition_id != intent["condition_id"]:
                continue
            try:
                expected_size = Decimal(intent["requested_qty"])
                expected_price = Decimal(intent["price"])
            except (InvalidOperation, TypeError, ValueError):
                continue
            if (abs(size - expected_size) > Decimal("0.0001")
                    or abs(price - expected_price) > Decimal("0.000001")):
                continue
            if (created_epoch is not None
                    and abs(created_epoch - float(intent["intent_epoch"])) > 180.0):
                continue
            matches.append(intent_key)
        if len(matches) != 1:
            return None
        intent_key = matches[0]
        self._resolved_user_order_intents[intent_key] = str(order_id)
        self._resolved_user_order_intents.move_to_end(intent_key)
        while len(self._resolved_user_order_intents) > self._USER_EVENT_CACHE_LIMIT:
            old_key, _ = self._resolved_user_order_intents.popitem(last=False)
            self._user_order_intents.pop(old_key, None)
        return intent_key

    async def find_open_order_for_intent(
        self, *, asset_id: str, condition_id: str, side: str,
        requested_qty: float, price: Any, intent_epoch: float,
    ) -> tuple[str | None, dict[str, Any]]:
        """Find a unique matching open order after a POST reply was lost."""
        if not self._is_connected():
            raise LiveOrderUnknown("Polymarket account is disconnected during order-intent lookup")

        async def collect() -> list[Any]:
            if self._rust_order_gateway is not None:
                return await self._rust_order_gateway.list_open_orders(
                    asset_id=asset_id, condition_id=condition_id,
                )
            rows = []
            async for item in self.client.list_open_orders(
                asset_id=asset_id, market=condition_id,
            ).iter_items():
                rows.append(item)
            return rows

        task = asyncio.ensure_future(collect())
        try:
            done, _ = await asyncio.wait({task}, timeout=self._GTC_REST_CALL_TIMEOUT_SECONDS)
        except asyncio.CancelledError:
            task.cancel()
            task.add_done_callback(lambda item: None if item.cancelled() else item.exception())
            raise
        if not done:
            task.cancel()
            task.add_done_callback(lambda item: None if item.cancelled() else item.exception())
            raise asyncio.TimeoutError("open-order intent lookup exceeded the REST timeout")
        candidates = []
        expected_size = Decimal(str(requested_qty))
        expected_price = Decimal(str(price))
        for row in task.result():
            oid = str(_field(row, "id", "order_id", "orderId", default="") or "")
            row_asset = str(_field(row, "asset_id", "assetId", "token_id", "tokenId", default="") or "")
            row_market = str(_field(row, "market", "condition_id", "conditionId", default="") or "").lower()
            row_side = _event_status(_field(row, "side", default="")).upper()
            try:
                size = Decimal(str(_field(row, "original_size", "originalSize", "size", default="")))
                row_price = Decimal(str(_field(row, "price", default="")))
            except (InvalidOperation, TypeError, ValueError):
                continue
            created_epoch = _epoch_seconds(_field(
                row, "created_at", "createdAt", "timestamp", default=None,
            ))
            if (not oid or row_asset != str(asset_id) or row_side != str(side).upper()
                    or (row_market and row_market != str(condition_id).lower())
                    or abs(size - expected_size) > Decimal("0.0001")
                    or abs(row_price - expected_price) > Decimal("0.000001")
                    or (created_epoch is not None and abs(created_epoch - float(intent_epoch)) > 180.0)):
                continue
            candidates.append(oid)
        candidates = sorted(set(candidates))
        if len(candidates) > 1:
            raise LiveOrderUnknown(
                "multiple open orders match the persisted order intent",
                diagnostic_fields={"candidate_count": len(candidates),
                                   "candidate_order_ids": candidates[:5]},
            )
        if not candidates:
            return None, {"candidate_count": 0, "lookup_source": "REST_OPEN_ORDERS"}
        return candidates[0], {"candidate_count": 1, "lookup_source": "REST_OPEN_ORDERS"}

    async def _post_order_with_timeout(self, signed_order: Any) -> Any:
        """Bound the caller wait without waiting for cancellation-resistant SDK I/O."""
        if isinstance(signed_order, PreparedRustOrder):
            if self._rust_order_gateway is None:
                raise RuntimeError("Rust prepared order has no running gateway")
            post_call = self._rust_order_gateway.post_prepared(signed_order)
        elif self.client is not None:
            post_call = self.client.post_order(signed_order)
        else:
            raise RuntimeError("Polymarket account is disconnected")
        task = asyncio.ensure_future(post_call)

        def consume_late_result(done_task: asyncio.Future[Any]) -> None:
            if done_task.cancelled():
                return
            try:
                done_task.exception()
            except Exception:
                pass

        try:
            done, _ = await asyncio.wait({task}, timeout=self._ORDER_POST_TIMEOUT_SECONDS)
        except asyncio.CancelledError:
            task.cancel()
            task.add_done_callback(consume_late_result)
            raise
        if not done:
            task.cancel()
            task.add_done_callback(consume_late_result)
            raise asyncio.TimeoutError(
                f"Polymarket POST /order exceeded {self._ORDER_POST_TIMEOUT_SECONDS:.1f}s"
            )
        return task.result()

    async def _cancel_live_order(self, order_id: str) -> Any:
        if self._rust_order_gateway is not None:
            return await self._rust_order_gateway.cancel_order(order_id)
        if self.client is None:
            raise RuntimeError("Polymarket account is disconnected")
        return await self.client.cancel_order(order_id=order_id)

    async def _get_order_state(self, order_id: str) -> Any:
        if self._rust_order_gateway is not None:
            result = await self._rust_order_gateway.get_order(order_id)
        elif self.client is not None:
            result = await self.client.get_order(order_id=order_id)
        else:
            raise RuntimeError("Polymarket account is disconnected")
        if self.store is not None:
            normalized = self._plain_user_payload("order", result)
            self.store.record_live_exchange_event(
                source="REST", entity_type="order", payload=normalized,
            )
            self._remember_user_order(str(order_id), normalized, "REST")
        return result

    @staticmethod
    def _record_rust_post_timing(
        response: Any,
        trace: dict[str, Any],
        timing_context: dict[str, Any] | None,
    ) -> None:
        if not isinstance(response, dict) or "sdk_post_order_ms" not in response:
            return
        timing = {
            "order_engine": "rust",
            "rust_sdk_post_order_ms": response.get("sdk_post_order_ms"),
            "rust_sdk_post_started_epoch_ns": response.get("sdk_post_started_epoch_ns"),
            "rust_sdk_post_completed_epoch_ns": response.get("sdk_post_completed_epoch_ns"),
            "rust_post_timing_source": "official_sdk_client_call",
        }
        trace.update(timing)
        if isinstance(timing_context, dict):
            timing_context.update(timing)

    @staticmethod
    def _record_rust_post_failure(
        exc: Exception,
        timing_context: dict[str, Any] | None,
    ) -> None:
        if not isinstance(exc, RustOrderGatewayError) or not isinstance(timing_context, dict):
            return
        timing_context["order_engine"] = "rust"
        mapping = {
            "sdk_post_order_ms": "rust_sdk_post_order_ms",
            "sdk_post_started_epoch_ns": "rust_sdk_post_started_epoch_ns",
            "sdk_post_completed_epoch_ns": "rust_sdk_post_completed_epoch_ns",
        }
        for source, target in mapping.items():
            if source in exc.details:
                timing_context[target] = exc.details[source]
        if any(source in exc.details for source in mapping):
            timing_context["rust_post_timing_source"] = "official_sdk_client_call"

    def _remember_user_trade(self, order_id: str, trade_id: str, size: Any,
                             price: Any, status: str, source: str,
                             matched_at: Any = None) -> None:
        if not order_id or not trade_id:
            return
        try:
            qty, px = Decimal(str(size)), Decimal(str(price))
        except (InvalidOperation, TypeError, ValueError):
            return
        if not (qty.is_finite() and qty > 0 and px.is_finite() and px > 0):
            return
        trades = self._user_trade_rows.setdefault(order_id, OrderedDict())
        status = _event_status(status).upper()
        previous = trades.get(trade_id, {})
        previous_status = str(previous.get("status", "")).upper()
        terminal_statuses = {"FAILED", "MINED", "CONFIRMED"}
        if previous_status in terminal_statuses and status not in terminal_statuses:
            status = previous_status
        trades[trade_id] = {"size": qty, "price": px, "status": status,
                            "source": source,
                            "matched_at_epoch": _epoch_seconds(matched_at)}
        trades.move_to_end(trade_id)
        while len(trades) > self._USER_TRADE_CACHE_PER_ORDER:
            trades.popitem(last=False)
        self._user_trade_rows.move_to_end(order_id)
        while len(self._user_trade_rows) > self._USER_EVENT_CACHE_LIMIT:
            self._user_trade_rows.popitem(last=False)
        self._user_state_changed.set()

    @staticmethod
    def _plain_user_payload(kind: str, payload: Any) -> dict[str, Any]:
        def value(*names: str) -> Any:
            item = _field(payload, *names)
            if item is None:
                return None
            if isinstance(item, (str, int, float, bool, list, dict)):
                return item
            return str(item)

        if kind == "order":
            fields = (
                ("id", ("id", "order_id", "orderId")),
                ("market", ("market", "condition_id", "conditionId")),
                ("asset_id", ("asset_id", "assetId", "token_id", "tokenId")),
                ("side", ("side",)), ("price", ("price",)),
                ("original_size", ("original_size", "originalSize", "size")),
                ("size_matched", ("size_matched", "sizeMatched")),
                ("timestamp", ("timestamp", "created_at", "createdAt")),
                ("status", ("status",)),
            )
            output = {name: value(*aliases) for name, aliases in fields}
            associated = value("associate_trades", "associateTrades")
            if associated is not None:
                output["associate_trades"] = associated
            output["side"] = _event_status(output.get("side", "")).upper()
            output["status"] = _event_status(output.get("status", "")).upper()
            return {key: item for key, item in output.items() if item is not None}

        fields = (
            ("id", ("id", "trade_id", "tradeId")),
            ("market", ("market", "condition_id", "conditionId")),
            ("asset_id", ("asset_id", "assetId", "token_id", "tokenId")),
            ("side", ("side",)), ("size", ("size", "amount")),
            ("price", ("price",)), ("status", ("status",)),
            ("taker_order_id", ("taker_order_id", "takerOrderId")),
            ("match_time", ("matched_at", "matchedAt", "match_time", "matchTime", "matchtime")),
            ("last_update", ("last_update", "lastUpdate", "timestamp")),
        )
        output = {name: value(*aliases) for name, aliases in fields}
        output["side"] = _event_status(output.get("side", "")).upper()
        output["status"] = _event_status(output.get("status", "")).upper()
        makers = _field(payload, "maker_orders", "makerOrders", default=()) or ()
        output["maker_orders"] = [
            {
                "order_id": str(_field(maker, "order_id", "orderId", default="") or ""),
                "asset_id": str(_field(maker, "asset_id", "assetId", default="") or ""),
                "matched_amount": str(_field(maker, "matched_amount", "matchedAmount", "size", default="") or ""),
                "price": str(_field(maker, "price", default=output.get("price") or "") or ""),
                "side": _event_status(_field(maker, "side", default=output.get("side") or "")).upper(),
            }
            for maker in makers
        ]
        return {key: item for key, item in output.items() if item is not None}

    def _cached_user_trades(
        self, order_id: str,
    ) -> dict[str, tuple[str, Decimal, Decimal, str, float | None]]:
        rows = {}
        cached = dict(self._user_trade_rows.get(order_id, {}))
        if self.store is not None:
            for item in self.store.live_user_trade_rows(order_id):
                cached[str(item["trade_id"])] = {
                    "size": Decimal(str(item["size"])),
                    "price": Decimal(str(item["price"])),
                    "status": str(item["status"] or "").upper(),
                    "source": str(item.get("source") or "UNKNOWN").upper(),
                    "matched_at_epoch": item.get("matched_at"),
                }
        for trade_id, item in cached.items():
            status = str(item.get("status", "")).upper()
            if status == "FAILED":
                continue
            if str(item.get("source") or "").upper() == "REST" or status in {"MINED", "CONFIRMED"}:
                rows[trade_id] = (
                    trade_id, item["size"], item["price"], status,
                    item.get("matched_at_epoch"),
                )
        return rows

    async def _record_user_event(self, event: Any, *, source: str = "USER_WS") -> None:
        kind, payload = _user_event_payload(event)
        if kind not in {"order", "trade"}:
            return
        normalized = self._plain_user_payload(kind, payload)
        if self.store is not None:
            # SQLite commit completes before the in-memory projection is updated.
            self.store.record_live_exchange_event(
                source=source, entity_type=kind, payload=normalized,
            )
        if kind == "order":
            oid = str(_field(payload, "id", "order_id", "orderId", default="") or "")
            self._remember_user_order(oid, normalized, source)
            intent_key = self._associate_user_order_intent(oid, payload)
            if intent_key and self.store is not None:
                self.store.attach_live_order_intent_order_id(
                    intent_id=intent_key, order_id=oid,
                    event_type="LIVE_USER_WS_ORDER_INTENT_MATCHED",
                    details={"source": source, "status": normalized.get("status")},
                )
            return
        tid = str(_field(payload, "id", "trade_id", "tradeId", default="") or "")
        status = _event_status(_field(payload, "status", default="")).upper()
        size, price = _field(payload, "size", "amount"), _field(payload, "price")
        matched_at = _field(
            payload, "matched_at", "matchedAt", "match_time", "matchTime",
            "timestamp", "created_at", "createdAt",
        )
        taker = str(_field(payload, "taker_order_id", "takerOrderId", default="") or "")
        if taker:
            self._remember_user_trade(taker, tid, size, price, status, source, matched_at)
        for maker in (_field(payload, "maker_orders", "makerOrders", default=()) or ()):
            oid = str(_field(maker, "order_id", "orderId", default="") or "")
            qty = _field(maker, "matched_amount", "matchedAmount", "size")
            if oid:
                maker_price = _field(maker, "price", default=price)
                self._remember_user_trade(oid, tid, qty, maker_price, status, source, matched_at)

    async def _fetch_account_trade_rows(self, order_id: str, asset_id: str,
                                        condition_id: str) -> dict[str, tuple[str, Decimal, Decimal, str, float | None]]:
        if not self._is_connected():
            raise RuntimeError("Polymarket account is disconnected")
        # Filter by condition only. Filtering by asset_id drops maker-side fills:
        # the trade row's top-level asset can be the counterparty's complementary token.
        if self._rust_order_gateway is not None:
            trade_rows: Any = await self._rust_order_gateway.list_account_trades(condition_id=condition_id)
        else:
            assert self.client is not None
            paginator = self.client.list_account_trades(market=condition_id)
            trade_rows = paginator.iter_items()
        rows = {}
        if isinstance(trade_rows, list):
            iterator = trade_rows
        else:
            iterator = trade_rows
        if hasattr(iterator, "__aiter__"):
            async for trade in iterator:
                row = self._trade_row_for_order(
                    trade, order_id=order_id, asset_id=asset_id,
                )
                if row is None:
                    continue
                tid, size, price, trade_status, matched_epoch, normalized = row
                rows[tid] = (tid, size, price, trade_status, matched_epoch)
                if self.store is not None:
                    self.store.record_live_exchange_event(
                        source="REST", entity_type="trade", payload=normalized,
                    )
        else:
            for trade in iterator:
                row = self._trade_row_for_order(
                    trade, order_id=order_id, asset_id=asset_id,
                )
                if row is None:
                    continue
                tid, size, price, trade_status, matched_epoch, normalized = row
                rows[tid] = (tid, size, price, trade_status, matched_epoch)
                if self.store is not None:
                    self.store.record_live_exchange_event(
                        source="REST", entity_type="trade", payload=normalized,
                    )
        return rows

    async def _fetch_condition_trade_history(self, condition_id: str) -> int:
        """Persist recent account trades so an intent with a lost POST reply can be recovered."""
        if not self._is_connected():
            raise RuntimeError("Polymarket account is disconnected")
        if self._rust_order_gateway is not None:
            trade_rows: Any = await self._rust_order_gateway.list_account_trades(
                condition_id=condition_id,
            )
        else:
            assert self.client is not None
            trade_rows = self.client.list_account_trades(market=condition_id).iter_items()

        count = 0
        if hasattr(trade_rows, "__aiter__"):
            async for trade in trade_rows:
                await self._record_user_event({"type": "trade", "payload": trade}, source="REST")
                count += 1
        else:
            for trade in trade_rows:
                await self._record_user_event({"type": "trade", "payload": trade}, source="REST")
                count += 1
        return count

    def _trade_row_for_order(
        self, trade: Any, *, order_id: str, asset_id: str,
    ) -> tuple[str, Decimal, Decimal, str, float | None, dict[str, Any]] | None:
        trade_status = _event_status(_field(trade, "status", default="")).upper()
        if trade_status == "FAILED":
            return None
        tid = str(_field(trade, "id", "trade_id", "tradeId", default="") or "")
        taker = str(_field(trade, "taker_order_id", "takerOrderId", default="") or "")
        qty = _field(trade, "size", "amount") if taker == order_id else None
        trade_price = _field(trade, "price")
        matched_at = _field(
            trade, "matched_at", "matchedAt", "match_time", "matchTime",
            "timestamp", "created_at", "createdAt",
        )
        row_asset = str(_field(trade, "asset_id", "assetId", default="") or "")
        if taker == order_id and row_asset and row_asset != str(asset_id):
            return None
        if qty is None:
            for maker in (_field(trade, "maker_orders", "makerOrders", default=()) or ()):
                if str(_field(maker, "order_id", "orderId", default="") or "") == order_id:
                    maker_asset = str(_field(maker, "asset_id", "assetId", default="") or "")
                    if maker_asset and maker_asset != str(asset_id):
                        return None
                    qty = _field(maker, "matched_amount", "matchedAmount", "size")
                    trade_price = _field(maker, "price", default=trade_price)
                    matched_at = _field(
                        maker, "match_time", "matchTime", "timestamp", default=matched_at,
                    )
                    break
        if qty is None:
            return None
        try:
            size, price = Decimal(str(qty)), Decimal(str(trade_price))
        except (InvalidOperation, TypeError, ValueError):
            return None
        if not (size.is_finite() and size > 0 and price.is_finite() and price > 0):
            return None
        if not tid:
            return None
        normalized = self._plain_user_payload("trade", trade)
        if not normalized.get("taker_order_id"):
            normalized["taker_order_id"] = taker
        if not normalized.get("maker_orders"):
            normalized["maker_orders"] = [
                {
                    "order_id": str(_field(maker, "order_id", "orderId", default="") or ""),
                    "asset_id": str(_field(maker, "asset_id", "assetId", default="") or ""),
                    "matched_amount": str(_field(maker, "matched_amount", "matchedAmount", "size", default="") or ""),
                    "price": str(_field(maker, "price", default=trade_price) or ""),
                    "side": _event_status(_field(maker, "side", default="")).upper(),
                }
                for maker in (_field(trade, "maker_orders", "makerOrders", default=()) or ())
            ]
        return tid, size, price, trade_status, _epoch_seconds(matched_at), normalized

    async def _reconcile_user_stream_gap(self) -> None:
        if not self._is_connected():
            return
        try:
            async def collect_open_orders() -> list[Any]:
                if self._rust_order_gateway is not None:
                    return await self._rust_order_gateway.list_open_orders()
                assert self.client is not None
                return [item async for item in self.client.list_open_orders().iter_items()]

            open_orders = await asyncio.wait_for(collect_open_orders(), timeout=9.5)
            for order in open_orders:
                oid = str(_field(order, "id", "order_id", "orderId", default="") or "")
                if oid:
                    await self._record_user_event({"type": "order", "payload": order}, source="REST")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("LIVE_USER_WS_RECONNECT_OPEN_ORDERS_FAILED error_type=%s", type(exc).__name__)
        for oid, context in list(self._tracked_gtc_orders.items()):
            if not self._is_connected():
                return
            try:
                rows = await asyncio.wait_for(
                    self._fetch_account_trade_rows(
                        oid, context["asset_id"], context["condition_id"]
                    ),
                    timeout=9.5,
                )
                for tid, qty, price, status, matched_at in rows.values():
                    self._remember_user_trade(oid, tid, qty, price, status, "REST", matched_at)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("LIVE_USER_WS_RECONNECT_TRADE_RECONCILIATION_FAILED error_type=%s", type(exc).__name__)
        if self.store is not None:
            hydrated_trade_conditions: set[str] = set()
            for intent in self.store.live_order_intents_for_recovery():
                order_id = str(intent.get("order_id") or "")
                condition_id = str(intent.get("condition_id") or "")
                asset_id = str(intent.get("asset_id") or "")
                side = str(intent.get("side") or "").upper()
                if not condition_id or not asset_id or side not in {"BUY", "SELL"}:
                    continue
                order_state: Any = None
                try:
                    if not order_id:
                        intent_epoch = _epoch_seconds(intent.get("created_at"))
                        expected_price = intent.get("limit_price")
                        expected_qty = float(intent.get("requested_qty") or 0.0)
                        order_type = str(intent.get("order_type") or "").upper()
                        open_lookup_ambiguous = False

                        # First resolve an accepted-but-unfilled GTC by its exact
                        # server order fields. A lookup is evidence gathering only;
                        # ambiguity leaves the durable intent pending.
                        if (intent_epoch is not None and expected_price is not None
                                and expected_qty > 0 and order_type in {"GTC", "GTD"}):
                            try:
                                open_order_id, lookup = await asyncio.wait_for(
                                    self.find_open_order_for_intent(
                                        asset_id=asset_id,
                                        condition_id=condition_id,
                                        side=side,
                                        requested_qty=expected_qty,
                                        price=expected_price,
                                        intent_epoch=intent_epoch,
                                    ),
                                    timeout=9.5,
                                )
                                if open_order_id:
                                    self.store.attach_live_order_intent_order_id(
                                        intent_id=str(intent["intent_id"]),
                                        order_id=open_order_id,
                                        event_type="LIVE_RESTART_OPEN_ORDER_RECOVERED",
                                        details=lookup,
                                    )
                                    order_id = open_order_id
                                    logger.info(
                                        "LIVE_PERSISTED_ORDER_ID_RECOVERED source=REST_OPEN_ORDERS order_id=%s",
                                        order_id[:12],
                                    )
                            except asyncio.CancelledError:
                                raise
                            except Exception as exc:
                                open_lookup_ambiguous = (
                                    isinstance(exc, LiveOrderUnknown)
                                    and int(exc.diagnostic_fields.get("candidate_count", 0) or 0) > 1
                                )
                                logger.warning(
                                    "LIVE_PERSISTED_OPEN_ORDER_LOOKUP_FAILED intent_id=%s error_type=%s",
                                    str(intent.get("intent_id", ""))[:16], type(exc).__name__,
                                )

                        # If no open order remains, hydrate the condition's
                        # authoritative trade history, then map a trade's order
                        # ID back only when exactly one order matches the saved
                        # intent identity. This covers accepted GTCs that filled
                        # before their POST response/order event was persisted.
                        if (not order_id and not open_lookup_ambiguous
                                and intent_epoch is not None):
                            if condition_id not in hydrated_trade_conditions:
                                await asyncio.wait_for(
                                    self._fetch_condition_trade_history(condition_id),
                                    timeout=9.5,
                                )
                                hydrated_trade_conditions.add(condition_id)
                            candidates = self.store.live_rest_trade_order_candidates(
                                condition_id=condition_id,
                                asset_id=asset_id,
                                after_epoch=max(0.0, intent_epoch - 180.0),
                                before_epoch=intent_epoch + 180.0,
                            )
                            if len(candidates) > 16:
                                logger.warning(
                                    "LIVE_PERSISTED_ORDER_ID_RECOVERY_AMBIGUOUS intent_id=%s candidate_count=%d",
                                    str(intent.get("intent_id", ""))[:16], len(candidates),
                                )
                            else:
                                expected_size = Decimal(str(expected_qty))
                                expected_price_invalid = False
                                try:
                                    expected_limit = (
                                        None if expected_price is None
                                        else Decimal(str(expected_price))
                                    )
                                except (InvalidOperation, TypeError, ValueError):
                                    expected_limit = None
                                    expected_price_invalid = True
                                if expected_price_invalid:
                                    logger.warning(
                                        "LIVE_PERSISTED_ORDER_ID_RECOVERY_INVALID_INTENT_PRICE intent_id=%s",
                                        str(intent.get("intent_id", ""))[:16],
                                    )
                                    candidates = []
                                semaphore = asyncio.Semaphore(4)

                                async def inspect_candidate(candidate_id: str) -> tuple[str, Any] | None:
                                    async with semaphore:
                                        candidate_state = await asyncio.wait_for(
                                            self._get_order_state(candidate_id), timeout=8.5,
                                        )
                                    current_owner = self.store.live_order_owner(candidate_id)
                                    if (current_owner is not None
                                            and (bool(current_owner.get("ownership_conflict"))
                                                 or str(current_owner.get("intent_id") or "")
                                                 != str(intent.get("intent_id") or ""))):
                                        return None
                                    candidate_asset = str(_field(
                                        candidate_state, "asset_id", "assetId", "token_id", "tokenId",
                                        default="",
                                    ) or "")
                                    candidate_market = str(_field(
                                        candidate_state, "market", "condition_id", "conditionId",
                                        default="",
                                    ) or "").lower()
                                    candidate_side = _event_status(
                                        _field(candidate_state, "side", default="")
                                    ).upper()
                                    try:
                                        candidate_size = Decimal(str(_field(
                                            candidate_state, "original_size", "originalSize", "size",
                                            default="",
                                        )))
                                        candidate_price = Decimal(str(_field(
                                            candidate_state, "price", default="",
                                        )))
                                    except (InvalidOperation, TypeError, ValueError):
                                        return None
                                    candidate_epoch = _epoch_seconds(_field(
                                        candidate_state, "created_at", "createdAt", "timestamp",
                                        default=None,
                                    ))
                                    if (candidate_asset != asset_id
                                            or candidate_side != side
                                            or candidate_market != condition_id.lower()
                                            or abs(candidate_size - expected_size) > Decimal("0.0001")
                                            or (expected_limit is not None
                                                and abs(candidate_price - expected_limit) > Decimal("0.000001"))
                                            or (candidate_epoch is not None
                                                and abs(candidate_epoch - intent_epoch) > 180.0)):
                                        return None
                                    return candidate_id, candidate_state

                                inspections = await asyncio.gather(
                                    *(inspect_candidate(candidate_id) for candidate_id in candidates),
                                    return_exceptions=True,
                                )
                                matching = [
                                    item for item in inspections
                                    if isinstance(item, tuple) and len(item) == 2
                                ]
                                if len(matching) == 1:
                                    order_id, order_state = matching[0]
                                    self.store.attach_live_order_intent_order_id(
                                        intent_id=str(intent["intent_id"]),
                                        order_id=order_id,
                                        event_type="LIVE_RESTART_TRADE_ORDER_RECOVERED",
                                        details={
                                            "lookup_source": "REST_ACCOUNT_TRADES_AND_ORDER_IDENTITY",
                                            "candidate_count": len(candidates),
                                        },
                                    )
                                    logger.info(
                                        "LIVE_PERSISTED_ORDER_ID_RECOVERED source=REST_ACCOUNT_TRADES order_id=%s",
                                        order_id[:12],
                                    )
                                elif len(matching) > 1:
                                    logger.warning(
                                        "LIVE_PERSISTED_ORDER_ID_RECOVERY_AMBIGUOUS intent_id=%s match_count=%d",
                                        str(intent.get("intent_id", ""))[:16], len(matching),
                                    )
                                elif candidates and any(isinstance(item, BaseException) for item in inspections):
                                    logger.warning(
                                        "LIVE_PERSISTED_ORDER_ID_RECOVERY_INCOMPLETE intent_id=%s candidate_count=%d",
                                        str(intent.get("intent_id", ""))[:16], len(candidates),
                                    )

                    if not order_id:
                        continue
                    if order_state is None:
                        await asyncio.wait_for(self._get_order_state(order_id), timeout=9.5)
                    rows = await asyncio.wait_for(
                        self._fetch_account_trade_rows(order_id, asset_id, condition_id),
                        timeout=9.5,
                    )
                    for tid, qty, price, status, matched_at in rows.values():
                        self._remember_user_trade(order_id, tid, qty, price, status, "REST", matched_at)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "LIVE_PERSISTED_ORDER_RECOVERY_RECONCILIATION_FAILED order_id=%s error_type=%s",
                        order_id[:12], type(exc).__name__,
                    )

    async def _run_user_stream(self) -> None:
        from polymarket.streams import UserSpec
        retry = 1.0
        while self.client is not None:
            try:
                subscription = await self.client.subscribe(UserSpec())
                async with subscription as events:
                    self._user_stream_connected = True
                    retry = 1.0
                    logger.info("LIVE_USER_WS_CONNECTED markets=all")
                    self._schedule_user_stream_reconciliation()
                    async for event in events:
                        try:
                            await self._record_user_event(event)
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            logger.warning("LIVE_USER_WS_EVENT_IGNORED error_type=%s", type(exc).__name__)
                if self.client is not None:
                    raise ConnectionError("Polymarket User WebSocket stream ended")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._user_stream_connected = False
                logger.warning("LIVE_USER_WS_DISCONNECTED error_type=%s retry_seconds=%.1f", type(exc).__name__, retry)
                await asyncio.sleep(retry)
                retry = min(self._USER_STREAM_RECONNECT_MAX_SECONDS, retry * 2.0)
            finally:
                self._user_stream_connected = False

    async def _wait_gtc_fill_or_timeout(self, order_id: str,
                                        requested_qty: float, seconds: float) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        started = loop.time()
        deadline = loop.time() + max(0.0, float(seconds))

        def result(trigger: str) -> dict[str, Any]:
            completed = loop.time()
            return {
                "wait_trigger": trigger,
                "wait_elapsed_ms": round((completed - started) * 1000.0, 3),
                "wait_deadline_lateness_ms": round(max(0.0, completed - deadline) * 1000.0, 3),
                "wait_seconds": max(0.0, float(seconds)),
            }

        while True:
            self._user_state_changed.clear()
            state = self._user_order_states.get(order_id, {})
            status = _event_status(state.get("user_ws_status", ""))
            try:
                matched = Decimal(str(state.get("user_ws_size_matched", "-1")))
            except (InvalidOperation, TypeError, ValueError):
                matched = Decimal("-1")
            ws_trade_qty = sum((
                item["size"]
                for item in self._user_trade_rows.get(order_id, {}).values()
                if str(item.get("source") or "").upper().endswith("USER_WS")
                and str(item.get("status", "")).upper() != "FAILED"
            ), Decimal("0"))
            if (status in {"matched", "filled"}
                    or matched >= Decimal(str(requested_qty)) - Decimal("0.0001")
                    or ws_trade_qty > 0):
                return result("user_ws_update")
            remaining = deadline - loop.time()
            if remaining <= 0:
                return result("deadline")
            try:
                await asyncio.wait_for(self._user_state_changed.wait(), remaining)
            except asyncio.TimeoutError:
                return result("deadline")

    def schedule_gtc_cancel_deadline(
        self, order_id: str, deadline_epoch: float,
    ) -> concurrent.futures.Future[dict[str, Any]]:
        worker = self._gtc_cancel_worker
        if worker is None:
            raise RuntimeError("independent GTC cancel worker is unavailable")
        key = str(order_id)
        retry_round = self._gtc_cancel_retry_round(key)
        future = worker.schedule_cancel(key, deadline_epoch, retry_round=retry_round)
        self._gtc_cancel_futures[key] = future
        return future

    def request_gtc_cancel_now(
        self, order_id: str,
    ) -> concurrent.futures.Future[dict[str, Any]]:
        key = str(order_id)
        existing = self._gtc_cancel_futures.get(key)
        if existing is not None and existing.done() and not existing.cancelled():
            try:
                if (existing.exception() is None
                        and (not isinstance(existing.result(), dict)
                             or existing.result().get("outcome") != "retry_scheduled")):
                    return existing
            except concurrent.futures.CancelledError:
                pass
        worker = self._gtc_cancel_worker
        if worker is None:
            raise RuntimeError("independent GTC cancel worker is unavailable")
        future = worker.cancel_now(key, retry_round=self._gtc_cancel_retry_round(key))
        self._gtc_cancel_futures[key] = future
        return future

    def _gtc_cancel_retry_round(self, order_id: str) -> int:
        future = self._gtc_cancel_futures.get(order_id)
        if future is None or not future.done() or future.cancelled():
            return 0
        try:
            result = future.result()
        except Exception:
            return 0
        if not isinstance(result, dict) or result.get("outcome") != "retry_scheduled":
            return 0
        try:
            return max(0, int(result.get("retry_round", 0)))
        except (TypeError, ValueError):
            return 0

    async def forget_gtc_cancel(self, order_id: str) -> None:
        key = str(order_id)
        worker = self._gtc_cancel_worker
        if worker is not None:
            try:
                disarm = worker.disarm(key)
                await asyncio.wait_for(
                    asyncio.shield(asyncio.wrap_future(disarm)), timeout=1.0,
                )
            except Exception as exc:
                logger.warning("LIVE_GTC_CANCEL_DEADLINE_DISARM_FAILED error_type=%s",
                               type(exc).__name__)
        self._gtc_cancel_futures.pop(key, None)

    def has_gtc_cancel(self, order_id: str) -> bool:
        future = self._gtc_cancel_futures.get(str(order_id))
        if future is None:
            return False
        if not future.done():
            return True
        if future.cancelled():
            return False
        try:
            if future.exception() is not None:
                return False
            result = future.result()
            if isinstance(result, dict) and result.get("outcome") == "retry_scheduled":
                return time.time() < float(result.get("next_retry_epoch") or 0.0)
            return True
        except concurrent.futures.CancelledError:
            return False

    def _install_http_timing_hooks(self) -> None:
        """Attach lightweight hooks to the SDK's existing HTTP/2 clients."""
        if self.client is None:
            return
        context = getattr(self.client, "_ctx", None)
        if context is None:
            logger.warning("LIVE_ORDER_HTTP_TIMING_HOOKS_UNAVAILABLE reason=sdk_context_missing")
            return
        for service_name in ("clob", "secure_clob"):
            transport = getattr(context, service_name, None)
            http_client = getattr(transport, "_client", None)
            if http_client is None or id(http_client) in self._timing_hook_clients:
                continue
            hooks = getattr(http_client, "event_hooks", None)
            if not isinstance(hooks, dict):
                logger.warning(
                    "LIVE_ORDER_HTTP_TIMING_HOOKS_UNAVAILABLE service=%s reason=event_hooks_missing",
                    service_name,
                )
                continue

            async def on_request(request: Any, *, _service: str = service_name) -> None:
                self._capture_http_request(_service, request)

            async def on_response(response: Any, *, _service: str = service_name) -> None:
                self._capture_http_response(_service, response)

            hooks.setdefault("request", []).append(on_request)
            hooks.setdefault("response", []).append(on_response)
            self._timing_hook_clients.add(id(http_client))
        logger.info(
            "LIVE_ORDER_HTTP_TIMING_HOOKS_READY hooked_clients=%d",
            len(self._timing_hook_clients),
        )

    async def _keep_order_http_connection_alive(self) -> None:
        """Keep both SDK CLOB HTTP/2 transports warm for book reads and order posts."""
        while self.client is not None:
            context = getattr(self.client, "_ctx", None)
            for service_name in ("clob", "secure_clob"):
                try:
                    transport = getattr(context, service_name, None)
                    get_json = getattr(transport, "get_json", None)
                    if not callable(get_json):
                        raise RuntimeError(f"SDK {service_name} transport has no get_json method")
                    await get_json("/time")
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    now = time.monotonic()
                    if (
                        now - self._last_keepalive_warning_monotonic
                        >= self._HTTP_KEEPALIVE_WARNING_INTERVAL_SECONDS
                    ):
                        logger.warning(
                            "LIVE_ORDER_HTTP_KEEPALIVE_FAILED service=%s error_type=%s",
                            service_name,
                            type(exc).__name__,
                        )
                        self._last_keepalive_warning_monotonic = now
            await asyncio.sleep(self._HTTP_KEEPALIVE_INTERVAL_SECONDS)

    @staticmethod
    def _prepared_buy_order_key(
        asset_id: str,
        size: str,
        price: Decimal | str,
    ) -> tuple[str, str, str]:
        return (str(asset_id), size, format(Decimal(str(price)), "f"))

    async def prepare_sell_order_pool(
        self,
        market: Market,
        *,
        asset_id: str,
        shares: float,
        limit_price: Decimal | str,
        tick_size: Decimal | str,
    ) -> dict[str, Any]:
        """Pre-sign a one-use SELL FAK for this exact position size and floor price."""
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        self._prune_expired_prepared_sell_orders()
        size = f"{shares:.6f}"
        price = Decimal(str(limit_price))
        tick = Decimal(str(tick_size))
        if not price.is_finite() or not Decimal("0") < price < Decimal("1"):
            raise ValueError("SELL FAK limit price must be between 0 and 1")
        if not tick.is_finite() or tick <= 0 or tick >= 1 or price % tick != 0:
            raise ValueError("SELL FAK limit price must conform to the current tick size")
        verified = self._get_verified_market(market.condition_id)
        if verified is None or str(asset_id) not in verified[0] | verified[1]:
            raise ValueError("market condition and outcome asset must be account-verified before presigning")
        key = self._prepared_sell_order_key(asset_id, size, price, tick)
        if key in self._prepared_sell_orders:
            return {"status": "already_ready", "prepared_orders": 0, "tick_size": format(tick, "f")}
        if market.end_ns <= time.time_ns():
            return {"status": "market_expired", "prepared_orders": 0, "tick_size": format(tick, "f")}

        started_ns = time.perf_counter_ns()
        trace_token = _ACTIVE_ORDER_TRACE.set(None)
        try:
            if self._rust_order_gateway is not None:
                signed_order = await self._rust_order_gateway.prepare_limit(
                    asset_id=str(asset_id), side="SELL", price=format(price, "f"),
                    size=size, order_type="FAK", tick_size=format(tick, "f"),
                    post_only=False, expires_epoch=market.end_ns / 1_000_000_000.0,
                )
            else:
                signed_order = await self.client.create_limit_order(
                    asset_id=str(asset_id), side="SELL", price=format(price, "f"),
                    size=size, post_only=False,
                )
            self._prepared_sell_orders[key] = (
                signed_order if isinstance(signed_order, PreparedRustOrder)
                else replace(signed_order, order_type="FAK"), market.end_ns,
            )
            return {
                "status": "ready", "prepared_orders": 1,
                "tick_size": format(tick, "f"),
                "prepare_elapsed_ms": (time.perf_counter_ns() - started_ns) / 1_000_000.0,
            }
        finally:
            _ACTIVE_ORDER_TRACE.reset(trace_token)

    @staticmethod
    def _prepared_sell_order_key(
        asset_id: str, size: str, price: Decimal | str, tick_size: Decimal | str,
    ) -> tuple[str, str, str, str]:
        return (
            str(asset_id), size, format(Decimal(str(price)), "f"),
            format(Decimal(str(tick_size)), "f"),
        )

    def _take_prepared_sell_order(
        self, asset_id: str, size: str, price: Decimal, tick_size: Decimal | str | None,
    ) -> Any | None:
        if tick_size is None:
            return None
        key = self._prepared_sell_order_key(asset_id, size, price, tick_size)
        cached = self._prepared_sell_orders.pop(key, None)
        if cached is None:
            return None
        order, expires_ns = cached
        if expires_ns <= time.time_ns():
            return None
        return order

    def _prune_expired_prepared_sell_orders(self) -> None:
        now_ns = time.time_ns()
        for key, (_, expires_ns) in list(self._prepared_sell_orders.items()):
            if expires_ns <= now_ns:
                self._prepared_sell_orders.pop(key, None)

    async def prepare_buy_order_pool(
        self,
        market: Market,
        *,
        shares: float,
        tick_size: Decimal | str,
        offset_ticks: int = 3,
    ) -> dict[str, Any]:
        """Configure quote-driven signing; no market-wide price grid is pre-signed."""
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        self._prune_expired_prepared_buy_orders()
        size = f"{shares:.6f}"
        tick = Decimal(str(tick_size))
        if not tick.is_finite() or tick <= 0 or tick >= 1:
            raise ValueError("market tick size must be between 0 and 1")
        if offset_ticks < 1:
            raise ValueError("offset_ticks must be at least one")
        pool_key = (
            market.condition_id.lower(), size, format(tick, "f"), str(offset_ticks)
        )
        verified = self._get_verified_market(market.condition_id)
        if (
            verified is None
            or str(market.up_asset_id) not in verified[0]
            or str(market.down_asset_id) not in verified[1]
        ):
            raise ValueError("market condition and outcome assets must be account-verified before presigning")
        self._prepared_buy_pool_specs[pool_key] = (market, size, tick, offset_ticks)
        self._prepared_buy_pool_ready.add(pool_key)
        return {
            "status": "quote_driven",
            "prepared_orders": 0,
            "candidate_orders": "only current UP/DOWN best-ask-derived prices",
            "handle_ttl_seconds": self._EXACT_BUY_PRESIGN_TTL_SECONDS,
            "tick_size": format(tick, "f"),
            "offset_ticks": offset_ticks,
        }

    async def prepare_exact_buy_order(
        self, *, market: Market, asset_id: str, shares: float,
        best_ask: float, tick_size: Decimal | str, offset_ticks: int,
    ) -> dict[str, Any]:
        """Sign only the exact current quote-derived GTC candidate, with a short local TTL."""
        if not self._is_connected() or market.end_ns <= time.time_ns():
            return {"status": "unavailable"}
        tick, ask = Decimal(str(tick_size)), Decimal(str(best_ask))
        if (
            not math.isfinite(float(shares)) or shares <= 0 or offset_ticks < 1
            or not tick.is_finite() or tick <= 0
            or not ask.is_finite() or ask <= 0
        ):
            return {"status": "invalid_quote"}
        ask_level = (ask / tick).to_integral_value(rounding=ROUND_UP)
        price = tick * (ask_level + int(offset_ticks))
        if price >= Decimal("1"):
            return {"status": "price_out_of_range"}
        size = f"{shares:.6f}"
        price_text = format(price, "f")
        key = self._prepared_buy_order_key(asset_id, size, price)
        now_ns = time.time_ns()
        self._prune_expired_prepared_buy_orders()
        cached = self._prepared_buy_orders.get(key)
        if cached is not None and cached[1] > now_ns:
            return {"status": "already_ready", "price": price_text}
        if key in self._prepared_buy_refills_inflight:
            return {"status": "already_preparing", "price": price_text}
        if len(self._prepared_buy_refills_inflight) >= 4:
            return {"status": "signing_capacity_busy"}
        self._prepared_buy_refills_inflight.add(key)
        started_ns = time.perf_counter_ns()
        try:
            ttl = self._EXACT_BUY_PRESIGN_TTL_SECONDS
            if self._rust_order_gateway is not None:
                signed_order = await self._rust_order_gateway.prepare_limit(
                    asset_id=str(asset_id), side="BUY", price=price_text,
                    size=size, order_type="GTC", tick_size=format(tick, "f"),
                    post_only=False, expires_epoch=market.end_ns / 1_000_000_000.0,
                    handle_ttl_seconds=ttl,
                )
            else:
                assert self.client is not None
                signed_order = await self.client.create_limit_order(
                    asset_id=str(asset_id), side="BUY", price=price_text,
                    size=size, post_only=False,
                )
            expires_ns = min(market.end_ns, now_ns + int(ttl * 1_000_000_000))
            self._prepared_buy_orders[key] = (
                signed_order, expires_ns,
                (market.condition_id or "", size, format(tick, "f"), str(offset_ticks)),
            )
            while len(self._prepared_buy_orders) > self._MAX_EXACT_BUY_PRESIGNED_ORDERS:
                self._prepared_buy_orders.pop(next(iter(self._prepared_buy_orders)))
            return {
                "status": "ready", "price": price_text,
                "handle_ttl_seconds": ttl,
                "prepare_elapsed_ms": (time.perf_counter_ns() - started_ns) / 1_000_000.0,
            }
        finally:
            self._prepared_buy_refills_inflight.discard(key)

    def _prune_expired_prepared_buy_orders(self) -> None:
        now_ns = time.time_ns()
        for key, (_, expires_ns, _) in list(self._prepared_buy_orders.items()):
            if expires_ns <= now_ns:
                self._prepared_buy_orders.pop(key, None)
        expired_pools = {
            key
            for key, (market, _, _, _) in self._prepared_buy_pool_specs.items()
            if market.end_ns <= now_ns
        }
        for key in expired_pools:
            self._prepared_buy_pool_specs.pop(key, None)
            self._prepared_buy_pool_ready.discard(key)
        self._prune_expired_prepared_sell_orders()

    def verified_tick_size(self, condition_id: str) -> Decimal | None:
        verified = self._get_verified_market(condition_id)
        return None if verified is None else verified[2]

    def _get_verified_market(
        self, condition_id: str,
    ) -> tuple[set[str], set[str], Decimal] | None:
        key = str(condition_id).lower()
        verified = self._verified_markets.get(key)
        if verified is not None:
            self._verified_markets.move_to_end(key)
        return verified

    @staticmethod
    def _capture_http_request(service: str, request: Any) -> None:
        trace = _ACTIVE_ORDER_TRACE.get()
        if trace is None:
            return
        method = str(getattr(request, "method", "")).upper()
        path = str(getattr(getattr(request, "url", None), "path", ""))
        if method == "POST" and path.rstrip("/") == "/order" and trace.get("phase") == "order":
            attempt: dict[str, Any] = {
                "service": service,
                "request_started_ns": time.time_ns(),
                "_started_perf_ns": time.perf_counter_ns(),
            }
            trace.setdefault("post_http_attempts", []).append(attempt)
            request.extensions[_ORDER_HTTP_ATTEMPT_EXTENSION] = attempt
            try:
                event_times: dict[str, int] = {}
                attempt["_httpcore_event_times"] = event_times

                async def on_httpcore_trace(event_name: str, _info: Any) -> None:
                    try:
                        name = str(event_name)
                        if name.startswith(_HTTPCORE_TRACE_EVENT_PREFIXES):
                            event_times[name] = time.perf_counter_ns()
                    except Exception:
                        # Diagnostics must never interrupt order submission.
                        return

                if "trace" not in request.extensions:
                    request.extensions["trace"] = on_httpcore_trace
            except Exception:
                # Diagnostics must never interrupt order submission.
                pass
            PolymarketLiveExecutor._export_order_timing(trace)
            return

        if method == "GET" and path.rstrip("/") == "/book" and trace.get("phase") == "order":
            attempt = {
                "service": service,
                "path": path,
                "request_started_ns": time.time_ns(),
                "_started_perf_ns": time.perf_counter_ns(),
            }
            trace.setdefault("market_book_http_attempts", []).append(attempt)
            request.extensions[_MARKET_BOOK_HTTP_ATTEMPT_EXTENSION] = attempt
            PolymarketLiveExecutor._export_order_timing(trace)
            return

        if method == "GET" and (
            path.startswith("/markets-by-token/") or path.startswith("/clob-markets/")
        ):
            attempt = {
                "service": service,
                "path": path,
                "request_started_ns": time.time_ns(),
                "_started_perf_ns": time.perf_counter_ns(),
            }
            trace.setdefault("metadata_http_attempts", []).append(attempt)
            request.extensions[_METADATA_HTTP_ATTEMPT_EXTENSION] = attempt

    @staticmethod
    def _capture_http_response(service: str, response: Any) -> None:
        request = getattr(response, "request", None)
        if request is None:
            return
        trace = _ACTIVE_ORDER_TRACE.get()
        if trace is None:
            return
        now_perf_ns = time.perf_counter_ns()
        now_ns = time.time_ns()
        attempt = request.extensions.get(_ORDER_HTTP_ATTEMPT_EXTENSION)
        if isinstance(attempt, dict):
            attempt.update(
                {
                    "service": service,
                    "response_received_ns": now_ns,
                    "elapsed_ms": (now_perf_ns - attempt["_started_perf_ns"]) / 1_000_000.0,
                    "status_code": getattr(response, "status_code", None),
                    "http_version": getattr(response, "http_version", None),
                }
            )
            PolymarketLiveExecutor._attach_httpcore_timing(attempt)
            trace["post_response_perf_ns"] = now_perf_ns
            PolymarketLiveExecutor._export_order_timing(trace)
            return
        attempt = request.extensions.get(_MARKET_BOOK_HTTP_ATTEMPT_EXTENSION)
        if isinstance(attempt, dict):
            attempt.update(
                {
                    "service": service,
                    "path": str(getattr(getattr(request, "url", None), "path", "")),
                    "response_received_ns": now_ns,
                    "elapsed_ms": (now_perf_ns - attempt["_started_perf_ns"]) / 1_000_000.0,
                    "status_code": getattr(response, "status_code", None),
                    "http_version": getattr(response, "http_version", None),
                }
            )
            PolymarketLiveExecutor._export_order_timing(trace)
            return
        attempt = request.extensions.get(_METADATA_HTTP_ATTEMPT_EXTENSION)
        if isinstance(attempt, dict):
            attempt.update(
                {
                    "service": service,
                    "response_received_ns": now_ns,
                    "elapsed_ms": (now_perf_ns - attempt["_started_perf_ns"]) / 1_000_000.0,
                    "status_code": getattr(response, "status_code", None),
                }
            )
            PolymarketLiveExecutor._export_metadata_timing(trace)

    @staticmethod
    def _attach_httpcore_timing(attempt: dict[str, Any]) -> None:
        event_times = attempt.get("_httpcore_event_times")
        if not isinstance(event_times, dict) or not event_times:
            return

        def duration_ms(stage: str) -> float | None:
            started = event_times.get(f"{stage}.started")
            finished = event_times.get(f"{stage}.complete")
            if finished is None:
                finished = event_times.get(f"{stage}.failed")
            if not isinstance(started, int) or not isinstance(finished, int):
                return None
            return round((finished - started) / 1_000_000.0, 3)

        def span_ms(start_event: str, end_event: str) -> float | None:
            started = event_times.get(start_event)
            finished = event_times.get(end_event)
            if not isinstance(started, int) or not isinstance(finished, int):
                return None
            return round((finished - started) / 1_000_000.0, 3)

        protocol = (
            "http2" if any(name.startswith("http2.") for name in event_times)
            else "http11" if any(name.startswith("http11.") for name in event_times)
            else None
        )
        metrics: dict[str, Any] = {
            "tcp_connect_ms": duration_ms("connection.connect_tcp"),
            "tls_handshake_ms": duration_ms("connection.start_tls"),
            "http_protocol_trace": protocol,
            "connection_setup_observed": any(
                name in event_times
                for name in (
                    "connection.connect_tcp.started",
                    "connection.start_tls.started",
                )
            ),
        }
        if protocol is not None:
            send_headers = f"{protocol}.send_request_headers"
            send_body = f"{protocol}.send_request_body"
            receive_headers = f"{protocol}.receive_response_headers"
            metrics.update(
                {
                    "http2_connection_init_ms": duration_ms("http2.send_connection_init") if protocol == "http2" else None,
                    "http_send_headers_ms": duration_ms(send_headers),
                    "http_send_body_ms": duration_ms(send_body),
                    "http_send_total_ms": span_ms(
                        f"{send_headers}.started", f"{send_body}.complete"
                    ),
                    "http_receive_response_headers_ms": duration_ms(receive_headers),
                    "http_body_complete_to_response_headers_ms": span_ms(
                        f"{send_body}.complete", f"{receive_headers}.complete"
                    ),
                }
            )
        first_event_ns = min(event_times.values())
        request_started_ns = attempt.get("_started_perf_ns")
        if isinstance(request_started_ns, int):
            metrics["request_hook_to_httpcore_ms"] = round(
                (first_event_ns - request_started_ns) / 1_000_000.0, 3
            )
        metrics["trace_event_count"] = len(event_times)
        attempt["httpcore_timing_ms"] = metrics

    @staticmethod
    def _export_metadata_timing(trace: dict[str, Any]) -> None:
        target = trace.get("export_target")
        if not isinstance(target, dict):
            return
        attempts = trace.get("metadata_http_attempts", [])
        target["metadata_http_requests"] = [
            {
                key: attempt[key]
                for key in ("service", "path", "request_started_ns", "response_received_ns", "elapsed_ms", "status_code")
                if key in attempt
            }
            for attempt in attempts
        ]

    @staticmethod
    def _finish_incomplete_http_attempts(trace: dict[str, Any]) -> None:
        now_perf_ns = time.perf_counter_ns()
        for key in ("post_http_attempts", "metadata_http_attempts", "market_book_http_attempts"):
            for attempt in trace.get(key, []):
                if "elapsed_ms" not in attempt:
                    attempt["elapsed_ms"] = (
                        now_perf_ns - attempt["_started_perf_ns"]
                    ) / 1_000_000.0
                if key == "post_http_attempts":
                    PolymarketLiveExecutor._attach_httpcore_timing(attempt)

    @staticmethod
    def _export_order_timing(trace: dict[str, Any]) -> None:
        target = trace.get("export_target")
        if not isinstance(target, dict):
            return
        attempts = trace.get("post_http_attempts", [])
        market_book_attempts = trace.get("market_book_http_attempts", [])
        completed = [attempt for attempt in attempts if "response_received_ns" in attempt]
        measured = [attempt for attempt in attempts if "elapsed_ms" in attempt]
        completed_market_books = [
            attempt for attempt in market_book_attempts if "response_received_ns" in attempt
        ]
        last_response = completed[-1] if completed else {}
        target.update(
            {
                "order_create_ms": trace.get("order_create_ms"),
                "order_prepare_source": trace.get("order_prepare_source"),
                "signed_event_persist_ms": target.get("signed_event_persist_ms"),
                "sdk_post_order_call_ms": trace.get("sdk_post_order_call_ms"),
                "post_http_attempt_count": len(attempts),
                "post_http_response_count": len(completed),
                "post_http_attempts": [
                    {
                        key: attempt[key]
                        for key in (
                            "request_started_ns",
                            "response_received_ns",
                            "elapsed_ms",
                            "status_code",
                            "http_version",
                            "httpcore_timing_ms",
                        )
                        if key in attempt
                    }
                    for attempt in attempts
                ],
                "post_http_total_ms": (
                    sum(float(item["elapsed_ms"]) for item in completed)
                    if completed
                    else None
                ),
                "post_http_first_ms": (
                    float(attempts[0]["elapsed_ms"])
                    if attempts and "response_received_ns" in attempts[0]
                    else None
                ),
                "post_http_wait_ms": sum(float(item["elapsed_ms"]) for item in measured),
                "market_book_http_request_count": len(market_book_attempts),
                "market_book_http_requests": [
                    {
                        key: attempt[key]
                        for key in (
                            "service", "path", "request_started_ns", "response_received_ns",
                            "elapsed_ms", "status_code", "http_version",
                        )
                        if key in attempt
                    }
                    for attempt in market_book_attempts
                ],
                "market_book_http_total_ms": (
                    sum(float(item["elapsed_ms"]) for item in completed_market_books)
                    if completed_market_books
                    else None
                ),
                "post_http_status_code": last_response.get("status_code"),
                "post_http_version": last_response.get("http_version"),
                "post_request_started_ns": attempts[0].get("request_started_ns") if attempts else None,
                "post_response_received_ns": last_response.get("response_received_ns"),
            }
        )
        first_request_ns = target.get("post_request_started_ns")
        trigger_ns = target.get("trigger_ns")
        intent_ns = target.get("intent_ns")
        if first_request_ns is not None and trigger_ns is not None:
            target["trigger_to_post_start_ms"] = (first_request_ns - trigger_ns) / 1_000_000.0
        if first_request_ns is not None and intent_ns is not None:
            target["intent_to_post_start_ms"] = (first_request_ns - intent_ns) / 1_000_000.0
        target["metadata_http_total_ms"] = sum(
            float(attempt.get("elapsed_ms", 0.0))
            for attempt in trace.get("metadata_http_attempts", [])
        )

    async def close(self) -> None:
        cancel_worker, self._gtc_cancel_worker = self._gtc_cancel_worker, None
        if cancel_worker is not None:
            try:
                for order_id, future in list(self._gtc_cancel_futures.items()):
                    if not future.done() or future.cancelled():
                        continue
                    try:
                        result = future.result()
                    except Exception:
                        continue
                    if isinstance(result, dict) and result.get("outcome") == "retry_scheduled":
                        cancel_worker.schedule_cancel(
                            order_id, time.time(),
                            retry_round=self._gtc_cancel_retry_round(order_id),
                        )
                await cancel_worker.close()
            except Exception as exc:
                logger.warning("LIVE_GTC_CANCEL_WORKER_CLOSE_FAILED error_type=%s",
                               type(exc).__name__)
        user_task = self._user_stream_task
        self._user_stream_task = None
        if user_task is not None:
            user_task.cancel()
            await asyncio.gather(user_task, return_exceptions=True)
        self._user_stream_connected = False
        keepalive_task = self._http_keepalive_task
        self._http_keepalive_task = None
        if keepalive_task is not None:
            keepalive_task.cancel()
            await asyncio.gather(keepalive_task, return_exceptions=True)
        background_tasks = list(self._background_tasks)
        for task in background_tasks:
            task.cancel()
        if background_tasks:
            await asyncio.gather(*background_tasks, return_exceptions=True)
        self._background_tasks.clear()
        self._prepared_buy_orders.clear()
        self._prepared_buy_pool_specs.clear()
        self._prepared_buy_pool_ready.clear()
        self._prepared_buy_refills_inflight.clear()
        self._prepared_sell_orders.clear()
        rust_gateway, self._rust_order_gateway = self._rust_order_gateway, None
        if rust_gateway is not None:
            try:
                await rust_gateway.close()
            except Exception as exc:
                logger.warning("RUST_CLOB_GATEWAY_CLOSE_FAILED error_type=%s", type(exc).__name__)
        context = self._client_context
        self.client = None
        self._client_context = None
        if context is not None:
            exit_method = getattr(context, "__aexit__", None)
            if exit_method is not None:
                await exit_method(None, None, None)

    def _take_prepared_buy_order(
        self,
        asset_id: str,
        size: str,
        price: Decimal,
    ) -> Any | None:
        key = self._prepared_buy_order_key(asset_id, size, price)
        cached = self._prepared_buy_orders.pop(key, None)
        if cached is None:
            return None
        order, expires_ns, pool_key = cached
        if expires_ns <= time.time_ns():
            return None
        return order

    @staticmethod
    def _outcome_ids(outcome: Any) -> set[str]:
        values = {
            _field(outcome, "position_id", "positionId"),
            _field(outcome, "token_id", "tokenId"),
        }
        return {str(value) for value in values if value is not None}

    async def get_collateral_balance(self) -> Decimal:
        """Read the authenticated CLOB collateral balance, converted from 6-decimal base units."""
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        if self._rust_order_gateway is not None:
            result = await self._rust_order_gateway.get_balance_allowance()
        else:
            assert self.client is not None
            result = await self.client.get_balance_allowance(asset_type="COLLATERAL")
        raw_balance = _field(result, "balance")
        if isinstance(raw_balance, bool) or raw_balance is None:
            raise ValueError("Polymarket collateral balance response is missing")
        try:
            base_units = Decimal(str(raw_balance))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError("Polymarket collateral balance is invalid") from exc
        if (
            not base_units.is_finite()
            or base_units < 0
            or base_units != base_units.to_integral_value()
        ):
            raise ValueError("Polymarket collateral balance is invalid")
        return base_units / Decimal("1000000")

    async def verify_market(self, market: Market) -> Decimal:
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        condition_key = market.condition_id.lower()
        cached = self._get_verified_market(condition_key)
        if cached is not None:
            if str(market.up_asset_id) in cached[0] and str(market.down_asset_id) in cached[1]:
                return cached[2]
            self._verified_markets.pop(condition_key, None)

        if self._rust_order_gateway is not None:
            sdk_market = await self._rust_order_gateway.get_market(str(market.condition_id))
            if str(_field(sdk_market, "condition_id", default="") or "").lower() != market.condition_id.lower():
                raise ValueError("authenticated CLOB market condition does not match requested condition")
            token_rows = _field(sdk_market, "tokens", default=()) or ()
            up_ids = set()
            down_ids = set()
            for token in token_rows:
                token_id = str(_field(token, "token_id", "tokenId", default="") or "")
                outcome = str(_field(token, "outcome", default="") or "").strip().casefold()
                if outcome in {"up", "yes"}:
                    up_ids.add(token_id)
                elif outcome in {"down", "no"}:
                    down_ids.add(token_id)
            if str(market.up_asset_id) not in up_ids or str(market.down_asset_id) not in down_ids:
                raise ValueError("Gamma and authenticated CLOB outcome tokens disagree")
            yes_ids, no_ids = up_ids, down_ids
            raw_tick_size = _field(sdk_market, "minimum_tick_size", "minimumTickSize")
        else:
            assert self.client is not None
            markets = [
                item
                async for item in self.client.list_markets(condition_ids=market.condition_id).iter_items()
            ]
            matches = [
                item for item in markets
                if str(_field(item, "condition_id", "conditionId", default="")).lower()
                == market.condition_id.lower()
            ]
            if len(matches) != 1:
                raise ValueError(
                    f"account market lookup returned {len(matches)} exact matches for {market.condition_id}"
                )
            sdk_market = matches[0]
            outcomes = _field(sdk_market, "outcomes")
            yes_ids = self._outcome_ids(_field(outcomes, "yes"))
            no_ids = self._outcome_ids(_field(outcomes, "no"))
            if str(market.up_asset_id) not in yes_ids or str(market.down_asset_id) not in no_ids:
                raise ValueError(
                    f"Gamma and authenticated CLOB market disagree for {market.condition_id}"
                )
            trading = _field(sdk_market, "trading")
            raw_tick_size = _field(trading, "minimum_tick_size", "minimumTickSize")
        try:
            tick_size = Decimal(str(raw_tick_size))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError("authenticated CLOB market has no valid minimum tick size") from exc
        if not tick_size.is_finite() or tick_size <= 0:
            raise ValueError("authenticated CLOB market has no valid minimum tick size")
        self._verified_markets[condition_key] = (yes_ids, no_ids, tick_size)
        self._verified_markets.move_to_end(condition_key)
        while len(self._verified_markets) > self._VERIFIED_MARKET_CACHE_LIMIT:
            self._verified_markets.popitem(last=False)
        return tick_size

    async def prewarm_order_metadata(self, market: Market) -> dict[str, Any]:
        """Populate the SDK's order metadata cache before a market can signal."""
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        verified = self._get_verified_market(market.condition_id)
        if (
            verified is None
            or str(market.up_asset_id) not in verified[0]
            or str(market.down_asset_id) not in verified[1]
        ):
            raise ValueError("market condition and outcome assets must be account-verified before prewarm")
        if self._rust_order_gateway is not None:
            return {
                "status": "rust_gateway_market_cache_ready",
                "condition_id": market.condition_id,
                "tick_size": str(verified[2]),
                "token_ids": [str(market.up_asset_id), str(market.down_asset_id)],
                "order_metadata_warmed_by_exact_quote_presigning": True,
            }
        context = getattr(self.client, "_ctx", None)
        cache = getattr(context, "order_metadata", None)
        condition_cache = getattr(cache, "_conditions", None)
        cache_condition = getattr(condition_cache, "set", None)
        resolve_market = getattr(cache, "resolve_market", None)
        if context is None or not callable(cache_condition) or not callable(resolve_market):
            raise RuntimeError("Polymarket SDK order metadata cache is unavailable")

        verified = self._get_verified_market(market.condition_id)
        if (
            verified is None
            or str(market.up_asset_id) not in verified[0]
            or str(market.down_asset_id) not in verified[1]
        ):
            raise ValueError("market condition and outcome assets must be account-verified before prewarm")

        # Gamma supplied this condition ID and verify_market confirmed that its
        # authenticated CLOB outcomes map to these exact two assets. Seed the
        # SDK's token->condition cache so its cold resolver can skip
        # /markets-by-token and fetch only the complete /clob-markets metadata.
        condition_id = market.condition_id.lower()
        cache_condition(market.up_asset_id, condition_id)
        cache_condition(market.down_asset_id, condition_id)

        trace: dict[str, Any] = {"phase": "metadata_prewarm", "metadata_http_attempts": []}
        token: Token[dict[str, Any] | None] = _ACTIVE_ORDER_TRACE.set(trace)
        started_perf_ns = time.perf_counter_ns()
        try:
            metadata = await resolve_market(context, token_id=market.up_asset_id)
        finally:
            self._finish_incomplete_http_attempts(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
        elapsed_ms = (time.perf_counter_ns() - started_perf_ns) / 1_000_000.0
        metadata_requests = [
            {
                key: attempt[key]
                for key in (
                    "service",
                    "path",
                    "request_started_ns",
                    "response_received_ns",
                    "elapsed_ms",
                    "status_code",
                )
                if key in attempt
            }
            for attempt in trace.get("metadata_http_attempts", [])
        ]
        result = {
            "cache_hit": not metadata_requests,
            "elapsed_ms": elapsed_ms,
            "metadata_http_requests": metadata_requests,
            "tick_size": str(_field(metadata, "tick_size", "minimum_tick_size", "minimumTickSize", default="unknown")),
        }
        logger.info(
            "LIVE_ORDER_METADATA_PREWARMED market=%s elapsed_ms=%.3f metadata_http_requests=%d",
            market.slug,
            elapsed_ms,
            len(result["metadata_http_requests"]),
        )
        return result

    async def buy_gtc_limit(
        self,
        *,
        asset_id: str,
        condition_id: str,
        requested_qty: float,
        limit_price: Decimal | str | float,
        tick_size: Decimal | str,
        on_order_signed: Callable[[dict[str, Any]], None] | None = None,
        timing_context: dict[str, Any] | None = None,
    ) -> tuple[bool, str | None, dict[str, Any]]:
        """Post a pre-signed or locally signed BUY GTC limit order."""
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        price = Decimal(str(limit_price))
        tick = Decimal(str(tick_size))
        size_text = f"{requested_qty:.6f}"
        if (
            not price.is_finite() or not Decimal("0") < price < 1
            or not tick.is_finite() or tick <= 0 or tick >= 1 or price % tick != 0
            or requested_qty <= 0
        ):
            raise ValueError("BUY GTC price, tick size, and share quantity must be valid")
        trace: dict[str, Any] = {
            "phase": "order",
            "post_http_attempts": [],
            "metadata_http_attempts": [],
            "market_book_http_attempts": [],
            "export_target": timing_context,
        }
        token = _ACTIVE_ORDER_TRACE.set(trace)
        started_ns = time.perf_counter_ns()
        try:
            signed_order = self._take_prepared_buy_order(asset_id, size_text, price)
            if signed_order is not None:
                source = (
                    "rust_pre_signed_gtc_buy_pool"
                    if isinstance(signed_order, PreparedRustOrder)
                    else "pre_signed_gtc_buy_pool"
                )
            else:
                if self._rust_order_gateway is not None:
                    signed_order = await self._rust_order_gateway.prepare_limit(
                        asset_id=asset_id, side="BUY", price=format(price, "f"),
                        size=size_text, order_type="GTC", tick_size=format(tick, "f"),
                        post_only=False,
                    )
                    source = "rust_on_demand_gtc_limit_sign"
                else:
                    signed_order = await self.client.create_limit_order(
                        asset_id=asset_id,
                        side="BUY",
                        price=format(price, "f"),
                        size=size_text,
                        post_only=False,
                    )
                    source = "on_demand_gtc_limit_sign"
            is_rust_order = isinstance(signed_order, PreparedRustOrder)
            signed_order_type = (
                "GTC" if is_rust_order
                else str(_field(signed_order, "order_type", default="")).upper()
            )
            signed_post_only = (
                False if is_rust_order
                else bool(_field(signed_order, "post_only", default=False))
            )
            if signed_order_type != "GTC" or signed_post_only:
                raise ValueError("prepared BUY order must be GTC with post_only=False")
            trace["order_prepare_source"] = source
            if is_rust_order and timing_context is not None:
                timing_context["order_engine"] = "rust"
            signed_details = (
                dict(signed_order.signed_details) if is_rust_order
                else _signed_order_diagnostics(signed_order, "BUY")
            )
            signed_details.update({
                "sdk_order_type": signed_order_type,
                "sdk_post_only": signed_post_only,
                "sdk_limit_price": format(price, "f"),
                "sdk_requested_share_qty": size_text,
                "sdk_order_prepare_source": source,
                "sdk_tick_size": format(tick, "f"),
            })
            if on_order_signed is not None:
                on_order_signed(signed_details)
        except asyncio.CancelledError:
            trace["order_create_ms"] = (time.perf_counter_ns() - started_ns) / 1_000_000.0
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            raise
        except Exception as exc:
            trace["order_create_ms"] = (time.perf_counter_ns() - started_ns) / 1_000_000.0
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            details = _request_rejection_diagnostics(exc)
            details.update({
                "sdk_order_stage": "create_limit_order",
                "sdk_limit_price": format(price, "f"),
                "sdk_requested_share_qty": size_text,
                "outcome_unknown": False,
                "error_type": type(exc).__name__,
                "error_message": _safe_diagnostic_text(exc),
                "live_order_timing": dict(timing_context or {}),
            })
            logger.error("LIVE_CLOB_GTC_BUY_PREPARATION_FAILED error_type=%s", type(exc).__name__)
            return False, None, details

        trace["order_create_ms"] = (time.perf_counter_ns() - started_ns) / 1_000_000.0
        self._export_order_timing(trace)
        if timing_context is not None:
            timing_context["order_prepare_source"] = source
        try:
            post_started_ns = time.perf_counter_ns()
            response = await self._post_order_with_timeout(signed_order)
            trace["sdk_post_order_call_ms"] = (
                time.perf_counter_ns() - post_started_ns
            ) / 1_000_000.0
            self._export_order_timing(trace)
            self._record_rust_post_timing(response, trace, timing_context)
        except asyncio.CancelledError:
            if "post_started_ns" in locals():
                trace["sdk_post_order_call_ms"] = (
                    time.perf_counter_ns() - post_started_ns
                ) / 1_000_000.0
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            raise
        except Exception as exc:
            if "post_started_ns" in locals():
                trace["sdk_post_order_call_ms"] = (
                    time.perf_counter_ns() - post_started_ns
                ) / 1_000_000.0
            self._record_rust_post_failure(exc, timing_context)
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            details = _request_rejection_diagnostics(exc)
            details.update(signed_details)
            definitive_rejection = _is_definitive_client_rejection(exc)
            details.update({
                "sdk_order_stage": "post_order",
                "outcome_unknown": not definitive_rejection,
                "live_order_timing": dict(timing_context or {}),
            })
            if definitive_rejection:
                details["sdk_rejection_kind"] = _post_rejection_kind(
                    details.get("sdk_error_message"), details.get("sdk_status"),
                )
                logger.warning(
                    "LIVE_CLOB_GTC_BUY_REJECTED status=%s; no order was accepted",
                    details.get("sdk_status"),
                )
                return False, None, details
            raise LiveOrderUnknown(
                f"BUY GTC POST outcome is unknown ({type(exc).__name__})",
                diagnostic_fields=details,
            ) from exc

        order_id = _field(response, "order_id", "orderID", "orderId", "id") or None
        status = _event_status(_field(response, "status", default="unknown")) or "unknown"
        success = _field(response, "ok", "success")
        message = _field(response, "message", "error_msg", "errorMsg", "error")
        accepted = success is True or (success is None and order_id is not None)
        post_fill = _post_fill(response, "BUY", requested_qty, self.fee_rate) if accepted else None
        returned_trade_ids = [
            str(item) for item in (_field(response, "trade_ids", "tradeIDs", "tradeIds", default=()) or ())
        ]
        details = {
            "order_id": None if order_id is None else str(order_id),
            "order_status": status,
            "trade_ids": returned_trade_ids,
            "matched_without_trade_ids": status in {"matched", "filled"} and not returned_trade_ids,
            **_post_amount_diagnostics(response),
            "user_ws_connected_at_response": self._user_stream_connected,
            "rejection_code": _field(response, "code"),
            "rejection_message": _safe_diagnostic_text(message) if message else None,
            "post_fill": None if post_fill is None else {
                "filled": post_fill.filled_qty, "notional": post_fill.notional,
                "fee": post_fill.fee, "epoch": post_fill.filled_at_epoch,
            },
            "outcome_unknown": False,
            **signed_details,
            "live_order_timing": dict(timing_context or {}),
        }
        if accepted and order_id is not None and (
            post_fill is None or post_fill.filled_qty < requested_qty
        ):
            oid = str(order_id)
            self._tracked_gtc_orders[oid] = {
                "asset_id": str(asset_id), "condition_id": str(condition_id),
                "requested_qty": Decimal(size_text),
            }
            self._tracked_gtc_orders.move_to_end(oid)
        _ACTIVE_ORDER_TRACE.reset(token)
        if not accepted and success is False and not order_id:
            details["sdk_rejection_kind"] = _post_rejection_kind(message)
            return False, None, details
        if not accepted or order_id is None:
            details["outcome_unknown"] = True
            raise LiveOrderUnknown(
                "accepted BUY GTC response omitted its order ID",
                diagnostic_fields=details,
            )
        return True, str(order_id), details

    async def cancel_and_reconcile_gtc_buy(
        self, *, order_id: str, asset_id: str, condition_id: str,
        requested_qty: float, wait_seconds: float,
        post_order_status: str | None = None,
        post_fill: dict[str, Any] | None = None,
        progress_callback: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> tuple[Fill | None, dict[str, Any]]:
        """Use User WS for timely state and REST trades to reconcile every GTC fill."""
        if not self._is_connected():
            raise LiveOrderUnknown("Polymarket account is not connected during GTC reconciliation")

        def report(step: str, outcome: str, **details: Any) -> None:
            if progress_callback is None:
                return
            try:
                progress_callback(step, outcome, details)
            except Exception as exc:
                logger.warning("LIVE_GTC_PROGRESS_CALLBACK_FAILED step=%s error_type=%s",
                               step, type(exc).__name__)

        async def timed_call(step: str, attempt: int, call: Callable[[], Any]) -> Any:
            report(step, "started", attempt=attempt,
                   timeout_seconds=self._GTC_REST_CALL_TIMEOUT_SECONDS)
            started = time.monotonic()
            task: asyncio.Future[Any] | None = None

            def consume_late_result(done_task: asyncio.Future[Any]) -> None:
                if done_task.cancelled():
                    return
                try:
                    done_task.exception()
                except Exception:
                    pass

            try:
                operation = call()
                if not inspect.isawaitable(operation):
                    result = operation
                else:
                    task = asyncio.ensure_future(operation)
                    done, _ = await asyncio.wait(
                        {task}, timeout=self._GTC_REST_CALL_TIMEOUT_SECONDS,
                    )
                    if not done:
                        task.cancel()
                        task.add_done_callback(consume_late_result)
                        raise asyncio.TimeoutError(
                            f"{step} exceeded {self._GTC_REST_CALL_TIMEOUT_SECONDS:.1f}s"
                        )
                    result = task.result()
            except asyncio.CancelledError:
                if task is not None and not task.done():
                    task.cancel()
                    task.add_done_callback(consume_late_result)
                report(step, "cancelled", attempt=attempt,
                       elapsed_ms=round((time.monotonic() - started) * 1000.0, 3))
                raise
            except asyncio.TimeoutError as exc:
                report(step, "timeout", attempt=attempt,
                       elapsed_ms=round((time.monotonic() - started) * 1000.0, 3),
                       error=_safe_diagnostic_text(exc))
                raise
            except Exception as exc:
                report(step, "error", attempt=attempt,
                       elapsed_ms=round((time.monotonic() - started) * 1000.0, 3),
                       error_type=type(exc).__name__,
                       error=_safe_diagnostic_text(exc))
                raise
            report(step, "completed", attempt=attempt,
                   elapsed_ms=round((time.monotonic() - started) * 1000.0, 3))
            return result

        context = self._tracked_gtc_orders.setdefault(order_id, {})
        context.update({"asset_id": asset_id, "condition_id": condition_id,
                        "requested_qty": Decimal(str(requested_qty))})
        post_status = _event_status(
            post_order_status or context.get("post_order_status", "") or ""
        )
        context["post_order_status"] = post_status
        # The POST acknowledgement's matched state is retained as a hint only.
        # Do not turn it into a User WebSocket event or use it as fill evidence.
        report("user_ws_wait", "started", wait_seconds=wait_seconds)
        wait_details = await self._wait_gtc_fill_or_timeout(order_id, requested_qty, wait_seconds)
        ws = dict(self._user_order_states.get(order_id, {}))
        ws_status = _event_status(ws.get("user_ws_status", ""))
        try:
            ws_qty = Decimal(str(ws.get("user_ws_size_matched")))
            if not ws_qty.is_finite() or ws_qty < 0:
                ws_qty = Decimal("-1")
        except (InvalidOperation, TypeError, ValueError):
            ws_qty = Decimal("-1")
        ws_trade_qty = sum((
            item["size"]
            for item in self._user_trade_rows.get(order_id, {}).values()
            if str(item.get("source") or "").upper().endswith("USER_WS")
            and str(item.get("status", "")).upper() != "FAILED"
        ), Decimal("0"))
        ws_trade_count = sum(
            1 for item in self._user_trade_rows.get(order_id, {}).values()
            if str(item.get("source") or "").upper().endswith("USER_WS")
        )
        report("user_ws_wait", "completed", **wait_details,
               order_status=ws_status or None,
               size_matched=ws.get("user_ws_size_matched"),
               ws_source="USER_WS" if ws_status or ws.get("user_ws_size_matched") is not None or ws_trade_count else None,
               ws_trade_count=ws_trade_count,
               ws_trade_matched_qty=format(ws_trade_qty, "f"),
               post_order_status=post_status or None)
        full_seen = (
            ws_status in {"matched", "filled"}
            or ws_qty >= Decimal(str(requested_qty)) - Decimal("0.0001")
        )
        post_qty = Decimal(str((post_fill or {}).get("filled", 0)))
        matched_hint = full_seen if not post_qty else post_qty >= Decimal(str(requested_qty))
        cancellation_confirmed = False
        cancel_error = None
        not_canceled: Any = {}
        if not matched_hint:
            try:
                if ws_trade_qty > 0:
                    # A partial User WS fill ends the wait early; cancel the remainder
                    # immediately on the isolated cancellation loop.
                    self.request_gtc_cancel_now(order_id)
                cancel_future = self._gtc_cancel_futures.get(order_id)
                cancel_call: Callable[[], Any]
                if cancel_future is not None:
                    cancel_call = lambda: asyncio.shield(asyncio.wrap_future(cancel_future))
                else:
                    cancel_call = lambda: self._cancel_live_order(order_id)
                response = await timed_call(
                    "cancel_order", 1, cancel_call,
                )
                canceled = _field(response, "canceled", default=()) or ()
                not_canceled = _field(response, "not_canceled", "notCanceled", default={}) or {}
                cancellation_confirmed = order_id in {str(x) for x in canceled}
                report("cancel_order", "observed", attempt=1,
                       cancellation_confirmed=cancellation_confirmed,
                       canceled_order_count=len(canceled),
                       not_canceled_count=len(not_canceled),
                       cancel_worker_outcome=(response.get("outcome") if isinstance(response, dict) else None),
                       cancel_deadline_epoch=(response.get("deadline_epoch") if isinstance(response, dict) else None),
                       cancel_started_epoch=(response.get("cancel_started_epoch") if isinstance(response, dict) else None),
                       cancel_completed_epoch=(response.get("cancel_completed_epoch") if isinstance(response, dict) else None),
                       cancel_worker_elapsed_ms=(response.get("elapsed_ms") if isinstance(response, dict) else None),
                       cancel_worker_attempt=(response.get("attempt") if isinstance(response, dict) else None),
                       cancel_worker_retry_delay_seconds=(response.get("retry_delay_seconds") if isinstance(response, dict) else None),
                       cancel_worker_next_retry_epoch=(response.get("next_retry_epoch") if isinstance(response, dict) else None),
                       cancel_worker_last_outcome=(response.get("last_response_outcome") if isinstance(response, dict) else None))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                cancel_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"

        order_state = None
        order_error = None
        terminal = {"canceled", "cancelled", "matched", "filled", "expired"}
        for attempt in (range(1, 4) if not matched_hint else ()):
            try:
                order_state = await timed_call(
                    "get_order", attempt,
                    lambda: self._get_order_state(order_id),
                )
                order_error = None
                observed_status = _event_status(_field(order_state, "status", default=""))
                report("get_order", "observed", attempt=attempt,
                       order_status=observed_status or None,
                       size_matched=_field(order_state, "size_matched", "sizeMatched"))
                if observed_status in terminal:
                    break
                if attempt < 3:
                    response = await timed_call(
                        "cancel_order", attempt + 1,
                        lambda: self._cancel_live_order(order_id),
                    )
                    canceled = _field(response, "canceled", default=()) or ()
                    this_cancel_confirmed = order_id in {str(x) for x in canceled}
                    cancellation_confirmed = cancellation_confirmed or this_cancel_confirmed
                    not_canceled = _field(response, "not_canceled", "notCanceled", default={}) or {}
                    report("cancel_order", "observed", attempt=attempt + 1,
                           cancellation_confirmed=this_cancel_confirmed,
                           canceled_order_count=len(canceled),
                           not_canceled_count=len(not_canceled))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                order_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"
            if attempt < 3:
                await asyncio.sleep(0.15 * attempt)

        rest_status = _event_status(_field(order_state, "status", default="")) if order_state is not None else ""
        raw_rest_qty = _field(order_state, "size_matched", "sizeMatched") if order_state is not None else None
        try:
            rest_qty = Decimal(str(raw_rest_qty))
            if not rest_qty.is_finite() or rest_qty < 0:
                rest_qty = Decimal("-1")
        except (InvalidOperation, TypeError, ValueError):
            rest_qty = Decimal("-1")

        # Always query account trades, including when get_order parsing failed.
        rows: dict[str, tuple[str, Decimal, Decimal, str, float | None]] = {}
        rest_rows_found = False
        trade_error = None
        delays = (0.15, 0.25, 0.4, 0.65, 1.0, 1.0)
        for attempt in range(1, len(delays) + 2):
            if self._is_connected():
                try:
                    current = await timed_call(
                        "account_trades", attempt,
                        lambda: self._fetch_account_trade_rows(
                            order_id, asset_id, condition_id,
                        ),
                    )
                    rest_rows_found = rest_rows_found or bool(current)
                    rows.update(current)
                    for tid, qty, price, status, matched_at in current.values():
                        self._remember_user_trade(
                            order_id, tid, qty, price, status, "REST", matched_at,
                        )
                    report(
                        "account_trades", "observed", attempt=attempt,
                        row_count=len(current),
                        matched_qty=format(sum((row[1] for row in current.values()), Decimal("0")), "f"),
                        statuses=sorted({row[3] or "UNKNOWN" for row in current.values()}),
                    )
                    trade_error = None
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    trade_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"
            rows.update(self._cached_user_trades(order_id))
            total = sum((row[1] for row in rows.values()), Decimal("0"))
            confirmed_total = sum(
                (row[1] for row in rows.values() if row[3] in {"MINED", "CONFIRMED"}),
                Decimal("0"),
            )
            current_ws = dict(self._user_order_states.get(order_id, {}))
            try:
                current_ws_qty = Decimal(str(current_ws.get("user_ws_size_matched")))
                if not current_ws_qty.is_finite() or current_ws_qty < 0:
                    current_ws_qty = Decimal("-1")
            except (InvalidOperation, TypeError, ValueError):
                current_ws_qty = Decimal("-1")
            hint_values = [q for q in (rest_qty, current_ws_qty) if q >= 0]
            hint = max(hint_values) if hint_values else None
            fully_confirmed_from_trades = (
                total >= Decimal(str(requested_qty)) - Decimal("0.0001")
                and confirmed_total >= Decimal(str(requested_qty)) - Decimal("0.0001")
            )
            if fully_confirmed_from_trades or (
                total > 0 and (hint is None or abs(total - hint) <= Decimal("0.0001"))
            ):
                break
            if attempt <= len(delays):
                self._user_state_changed.clear()
                try:
                    await asyncio.wait_for(self._user_state_changed.wait(), delays[attempt - 1])
                except asyncio.TimeoutError:
                    pass

        total = sum((row[1] for row in rows.values()), Decimal("0"))
        latest_ws = dict(self._user_order_states.get(order_id, {}))
        latest_ws_status = _event_status(latest_ws.get("user_ws_status", ""))
        status = (
            latest_ws_status if latest_ws_status in terminal
            else rest_status if rest_status in terminal
            else post_status if post_status in terminal and not post_qty
            else ""
        )
        confirmed_trade_qty = sum(
            (row[1] for row in rows.values() if row[3] in {"MINED", "CONFIRMED"}),
            Decimal("0"),
        )
        inferred_terminal_from_trades = (
            total >= Decimal(str(requested_qty)) - Decimal("0.0001")
            and confirmed_trade_qty >= Decimal(str(requested_qty)) - Decimal("0.0001")
        )
        if not status and inferred_terminal_from_trades:
            status = "matched"
        if not status and cancellation_confirmed:
            status = "canceled"
        if (rest_status and rest_status not in terminal
                and not inferred_terminal_from_trades and not cancellation_confirmed):
            status = ""
        if status and post_qty and not cancellation_confirmed and status not in {
            "canceled", "cancelled", "expired"
        } and total < Decimal(str(requested_qty)):
            status = ""
        if not status:
            raise LiveOrderUnknown(
                f"BUY GTC order did not reach a confirmed terminal state order_id={order_id}",
                diagnostic_fields={
                    "order_id": order_id, "rest_order_status": rest_status or None,
                    "user_ws_order_status": latest_ws_status or None,
                    "rest_size_matched": raw_rest_qty,
                    "user_ws_size_matched": latest_ws.get("user_ws_size_matched"),
                    "post_order_status": post_status or None,
                    "cancel_error": cancel_error, "order_query_error": order_error,
                    "trade_query_error": trade_error, "trade_size_matched": format(total, "f"),
                    "cancellation_confirmed": cancellation_confirmed, "not_canceled": not_canceled,
                },
            )
        if post_fill and total <= post_qty + Decimal("0.000001"):
            value = float(post_fill["notional"])
            qty = float(post_qty)
            return Fill(
                requested_qty=requested_qty, filled_qty=qty, notional=value,
                fee=float(post_fill["fee"]), vwap=value / qty, levels=(),
                filled_at_epoch=post_fill["epoch"],
            ), {"order_id": order_id, "order_status": status, "fill_source": "POST_RESPONSE",
                "fallback_trade_quantity": str(total),
                "fallback_trade_notional": str(sum((row[1] * row[2] for row in rows.values()), Decimal(0))),
                "cancellation_confirmed": cancellation_confirmed,
                "cancel_error": cancel_error, "order_query_error": order_error,
                "trade_query_error": trade_error}
        hints = [q for q in (rest_qty, ws_qty) if q >= 0]
        if inferred_terminal_from_trades or cancellation_confirmed:
            hints.append(total)
        matched = max(hints) if hints else total
        if matched > Decimal(str(requested_qty)) + Decimal("0.0001"):
            raise LiveOrderUnknown("BUY GTC returned an invalid matched quantity", diagnostic_fields={"order_id": order_id})
        if matched <= Decimal("0.000001") and total <= Decimal("0.000001"):
            if status in {"matched", "filled"}:
                raise LiveOrderUnknown(
                    f"BUY GTC order is matched but fill details are not available order_id={order_id}",
                    diagnostic_fields={"order_id": order_id, "order_status": status,
                                       "trade_query_error": trade_error, "trade_ids_empty": True},
                )
            self._tracked_gtc_orders.pop(order_id, None)
            return None, {"order_id": order_id, "order_status": status,
                          "size_matched": format(matched, "f"),
                          "remaining_canceled": max(0.0, requested_qty - float(matched)),
                          "cancel_error": cancel_error, "order_query_error": order_error,
                          "trade_query_error": trade_error,
                          "cancellation_confirmed": cancellation_confirmed,
                          "user_ws_used": bool(latest_ws_status or latest_ws.get("user_ws_size_matched") is not None
                                               or any(str(item.get("source") or "").upper().endswith("USER_WS")
                                                      for item in self._user_trade_rows.get(order_id, {}).values())),
                          "trade_ids_empty": True}
        if abs(total - matched) > Decimal("0.0001"):
            raise LiveOrderUnknown(
                f"BUY GTC fills did not reconcile to order size_matched order_id={order_id}",
                diagnostic_fields={"order_id": order_id, "order_status": status,
                                   "order_size_matched": format(matched, "f"),
                                   "trade_size_matched": format(total, "f"),
                                   "trade_query_error": trade_error},
            )
        notional = sum((qty * px for _, qty, px, _, _ in rows.values()), Decimal("0"))
        fill_epoch_values = [row[4] for row in rows.values() if row[4] is not None]
        filled = float(total)
        value = float(notional)
        vwap = value / filled
        if not (math.isfinite(vwap) and 0 < vwap < 1):
            raise LiveOrderUnknown("BUY GTC fills returned an invalid VWAP", diagnostic_fields={"order_id": order_id, "vwap": vwap})
        fill = Fill(
            requested_qty=requested_qty, filled_qty=filled, notional=value,
            fee=filled * self.fee_rate * vwap * (1.0 - vwap), vwap=vwap,
            levels=tuple({"price": float(px), "available_size": float(qty), "filled_size": float(qty)}
                         for _, qty, px, _, _ in rows.values()),
            # The hold timer for a position starts at its first partial fill.
            filled_at_epoch=min(fill_epoch_values) if fill_epoch_values else None,
        )
        self._tracked_gtc_orders.pop(order_id, None)
        return fill, {"order_id": order_id, "order_status": status,
                      "size_matched": format(matched, "f"), "trade_count": len(rows),
                      "trade_notional": format(notional, "f"),
                      "remaining_canceled": max(0.0, requested_qty - filled),
                      "cancel_error": cancel_error, "order_query_error": order_error,
                      "trade_query_error": trade_error,
                      "cancellation_confirmed": cancellation_confirmed,
                      "user_ws_used": bool(latest_ws_status or latest_ws.get("user_ws_size_matched") is not None
                                           or any(str(item.get("source") or "").upper().endswith("USER_WS")
                                                  for item in self._user_trade_rows.get(order_id, {}).values())),
                      "order_status_inferred_from_confirmed_trades": inferred_terminal_from_trades,
                      "fill_source": "REST_ACCOUNT_TRADES" if rest_rows_found else "USER_WS_CONFIRMED_TRADE"}

    async def reconcile_fak_order(
        self, *, order_id: str, asset_id: str, condition_id: str,
        side: str, requested_qty: float,
        progress_callback: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> tuple[Fill | None, dict[str, Any]]:
        """Reconcile an ambiguous FAK from its terminal order and account trades.

        An empty trade page alone is never treated as a zero fill. A zero result
        requires an explicitly terminal, zero-matched order; positive fills must
        agree with the order's matched-size hint or be confirmed by trade state.
        """
        if not self._is_connected():
            raise LiveOrderUnknown(
                "Polymarket account is not connected during FAK reconciliation",
                diagnostic_fields={"order_id": order_id},
            )

        def report(step: str, outcome: str, **fields: Any) -> None:
            if progress_callback is None:
                return
            try:
                progress_callback(step, outcome, fields)
            except Exception as exc:
                logger.warning("LIVE_FAK_PROGRESS_CALLBACK_FAILED step=%s error_type=%s",
                               step, type(exc).__name__)

        async def bounded(step: str, call: Callable[[], Any]) -> Any:
            started = time.monotonic()
            report(step, "started", timeout_seconds=self._GTC_REST_CALL_TIMEOUT_SECONDS)
            task: asyncio.Future[Any] | None = None
            try:
                operation = call()
                if not inspect.isawaitable(operation):
                    result = operation
                else:
                    task = asyncio.ensure_future(operation)
                    done, _ = await asyncio.wait(
                        {task}, timeout=self._GTC_REST_CALL_TIMEOUT_SECONDS,
                    )
                    if not done:
                        task.cancel()
                        task.add_done_callback(
                            lambda item: None if item.cancelled() else item.exception()
                        )
                        raise asyncio.TimeoutError(f"{step} exceeded the REST timeout")
                    result = task.result()
            except asyncio.CancelledError:
                if task is not None and not task.done():
                    task.cancel()
                report(step, "cancelled",
                       elapsed_ms=round((time.monotonic() - started) * 1000.0, 3))
                raise
            except Exception as exc:
                report(step, "error", error_type=type(exc).__name__,
                       error=_safe_diagnostic_text(exc),
                       elapsed_ms=round((time.monotonic() - started) * 1000.0, 3))
                raise
            report(step, "completed",
                   elapsed_ms=round((time.monotonic() - started) * 1000.0, 3))
            return result

        order_state = None
        order_error = None
        try:
            order_state = await bounded(
                "get_order", lambda: self._get_order_state(order_id),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            order_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"

        rest_status = _event_status(_field(order_state, "status", default=""))
        if rest_status in {"live", "open", "unmatched", "delayed"}:
            try:
                await bounded("cancel_order", lambda: self._cancel_live_order(order_id))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                order_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"
            else:
                try:
                    order_state = await bounded(
                        "get_order_after_cancel",
                        lambda: self._get_order_state(order_id),
                    )
                    rest_status = _event_status(_field(order_state, "status", default=""))
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    order_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"

        trade_error = None
        try:
            rows = await bounded(
                "account_trades",
                lambda: self._fetch_account_trade_rows(order_id, asset_id, condition_id),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            rows = {}
            trade_error = f"{type(exc).__name__}: {_safe_diagnostic_text(exc)}"
        for trade_id, qty, price, status, matched_at in rows.values():
            self._remember_user_trade(
                order_id, trade_id, qty, price, status, "REST", matched_at,
            )
        cached_trades = self._cached_user_trades(order_id)
        cached_trades.update(rows)
        rows = cached_trades

        ws = dict(self._user_order_states.get(order_id, {}))
        rest_status = _event_status(_field(order_state, "status", default=""))
        ws_status = _event_status(ws.get("user_ws_status", ""))
        terminal_statuses = {"matched", "filled", "canceled", "cancelled", "expired"}
        status = (
            rest_status if rest_status in terminal_statuses
            else ws_status if ws_status in terminal_statuses
            else rest_status or ws_status
        )
        raw_rest_qty = _field(order_state, "size_matched", "sizeMatched")
        qty_hints: list[Decimal] = []
        for raw in (raw_rest_qty, ws.get("user_ws_size_matched")):
            try:
                value = Decimal(str(raw))
                if value.is_finite() and value >= 0:
                    qty_hints.append(value)
            except (InvalidOperation, TypeError, ValueError):
                pass
        matched_hint = max(qty_hints) if qty_hints else None
        total = sum((row[1] for row in rows.values()), Decimal("0"))
        trade_statuses = {str(row[3]).upper() for row in rows.values()}
        details = {
            "order_id": order_id, "order_status": status or None,
            "rest_order_status": rest_status or None,
            "user_ws_order_status": ws_status or None,
            "size_matched": None if matched_hint is None else format(matched_hint, "f"),
            "trade_count": len(rows), "trade_size_matched": format(total, "f"),
            "trade_ids": sorted(rows),
            "trade_statuses": sorted(trade_statuses),
            "order_query_error": order_error, "trade_query_error": trade_error,
        }
        terminal_zero = (
            status in {"canceled", "cancelled", "expired"}
            and (matched_hint is None or matched_hint <= Decimal("0.000001"))
            and total <= Decimal("0.000001")
            and trade_error is None
        )
        if terminal_zero:
            return None, {**details, "confirmed_zero_fill": True}

        if total > Decimal("0.000001"):
            quantity_agrees = (
                matched_hint is not None
                and abs(total - matched_hint) <= Decimal("0.0001")
            )
            trades_final = bool(trade_statuses) and trade_statuses.issubset(
                {"MINED", "CONFIRMED"}
            )
            order_terminal = status in {"matched", "filled", "canceled", "cancelled", "expired"}
            if quantity_agrees or trades_final or order_terminal:
                if total > Decimal(str(requested_qty)) + Decimal("0.0001"):
                    raise LiveOrderUnknown(
                        "FAK account trades exceed the requested quantity",
                        diagnostic_fields=details,
                    )
                notional = sum((qty * px for _, qty, px, _, _ in rows.values()), Decimal("0"))
                fill_epoch_values = [row[4] for row in rows.values() if row[4] is not None]
                filled = float(total)
                value = float(notional)
                vwap = value / filled
                if not (math.isfinite(vwap) and 0 < vwap < 1):
                    raise LiveOrderUnknown(
                        "FAK account trades returned an invalid VWAP",
                        diagnostic_fields={**details, "vwap": vwap},
                    )
                fee = filled * self.fee_rate * vwap * (1.0 - vwap)
                fill = Fill(
                    requested_qty=requested_qty, filled_qty=filled,
                    notional=value, fee=fee, vwap=vwap,
                    levels=tuple(
                        {"price": float(px), "available_size": float(qty), "filled_size": float(qty)}
                        for _, qty, px, _, _ in rows.values()
                    ),
                    filled_at_epoch=min(fill_epoch_values) if fill_epoch_values else None,
                )
                return fill, {**details, "confirmed_zero_fill": False,
                              "fill_source": "REST_ACCOUNT_TRADES"}

        raise LiveOrderUnknown(
            f"FAK order is still awaiting authoritative reconciliation order_id={order_id}",
            diagnostic_fields=details,
        )

    async def buy_fak(
        self,
        *,
        asset_id: str,
        requested_qty: float,
        market_amount_usdc: Decimal | str | float,
        max_price: Decimal | str | float,
        tick_size: Decimal | str,
        on_order_signed: Callable[[dict[str, Any]], None] | None = None,
        timing_context: dict[str, Any] | None = None,
    ) -> tuple[bool, Fill | None, dict[str, Any]]:
        return await self._place_fak(
            side="BUY",
            asset_id=asset_id,
            requested_qty=requested_qty,
            market_amount_usdc=market_amount_usdc,
            max_price=max_price,
            tick_size=tick_size,
            on_order_signed=on_order_signed,
            timing_context=timing_context,
        )

    async def sell_fak(
        self,
        *,
        asset_id: str,
        requested_qty: float,
        limit_price: str = "0.01",
        tick_size: Decimal | str | None = None,
        on_order_signed: Callable[[dict[str, Any]], None] | None = None,
        timing_context: dict[str, Any] | None = None,
    ) -> tuple[bool, Fill | None, dict[str, Any]]:
        return await self._place_fak(
            side="SELL",
            asset_id=asset_id,
            requested_qty=requested_qty,
            shares=requested_qty,
            limit_price=limit_price,
            tick_size=tick_size,
            on_order_signed=on_order_signed,
            timing_context=timing_context,
        )

    async def _place_fak(
        self,
        *,
        side: str,
        asset_id: str,
        requested_qty: float,
        shares: float | None = None,
        market_amount_usdc: Decimal | str | float | None = None,
        max_price: Decimal | str | float | None = None,
        limit_price: Decimal | str | float | None = None,
        tick_size: Decimal | str | None = None,
        on_order_signed: Callable[[dict[str, Any]], None] | None = None,
        timing_context: dict[str, Any] | None = None,
    ) -> tuple[bool, Fill | None, dict[str, Any]]:
        if not self._is_connected():
            raise RuntimeError("Polymarket account is not connected")
        is_buy = side.upper() == "BUY"
        market_amount_decimal: Decimal | None = None
        max_price_decimal: Decimal | None = None
        limit_price_decimal: Decimal | None = None
        if is_buy:
            if market_amount_usdc is None:
                raise ValueError("market_amount_usdc is required for BUY market FAK orders")
            market_amount_decimal = Decimal(str(market_amount_usdc))
            if not market_amount_decimal.is_finite() or market_amount_decimal <= 0:
                raise ValueError("BUY market FAK amount must be a positive USDC amount")
            if max_price is None:
                raise ValueError("max_price is required for BUY market FAK orders")
            max_price_decimal = Decimal(str(max_price))
            if not max_price_decimal.is_finite() or not Decimal("0") < max_price_decimal < 1:
                raise ValueError("BUY max_price must be between 0 and 1")
            if tick_size is not None:
                tick_decimal = Decimal(str(tick_size))
                if tick_decimal <= 0 or tick_decimal >= 1 or max_price_decimal % tick_decimal != 0:
                    raise ValueError("BUY max_price must conform to the current tick size")
        else:
            if shares is None or limit_price is None:
                raise ValueError("shares and limit_price are required for SELL FAK orders")
            limit_price_decimal = Decimal(str(limit_price))
            if not limit_price_decimal.is_finite() or not Decimal("0") < limit_price_decimal < Decimal("1"):
                raise ValueError("FAK limit price must be between 0 and 1")
        trace: dict[str, Any] = {
            "phase": "order",
            "post_http_attempts": [],
            "metadata_http_attempts": [],
            "market_book_http_attempts": [],
            "export_target": timing_context,
        }
        token: Token[dict[str, Any] | None] = _ACTIVE_ORDER_TRACE.set(trace)
        order_create_started_ns = time.perf_counter_ns()
        try:
            if is_buy:
                size_text = f"{requested_qty:.6f}"
                assert max_price_decimal is not None
                # The Rust path currently signs this path only as a limit FAK;
                if self._rust_order_gateway is not None:
                    fak_order = await self._rust_order_gateway.prepare_market_buy(
                        asset_id=asset_id,
                        amount_usdc=format(market_amount_decimal, "f"),
                        max_price=format(max_price_decimal, "f"),
                        tick_size=None if tick_size is None else str(tick_size),
                    )
                    order_prepare_source = "rust_protected_market_order_signed_on_demand"
                else:
                    # Do not reuse the BUY GTC pool for a FAK request.
                    fak_order = await self.client.create_market_order(
                        asset_id=asset_id,
                        side="BUY",
                        amount=format(market_amount_decimal, "f"),
                        max_price=format(max_price_decimal, "f"),
                        order_type="FAK",
                    )
                    order_prepare_source = "protected_market_order_signed_on_demand"
            else:
                size_text = f"{shares:.6f}"
                fak_order = self._take_prepared_sell_order(
                    asset_id, size_text, limit_price_decimal,
                    None if tick_size is None else Decimal(str(tick_size)),
                )
                if fak_order is not None:
                    order_prepare_source = (
                        "rust_pre_signed_sell_fak_pool"
                        if isinstance(fak_order, PreparedRustOrder)
                        else "pre_signed_pool"
                    )
                else:
                    if self._rust_order_gateway is not None:
                        fak_order = await self._rust_order_gateway.prepare_limit(
                            asset_id=asset_id, side="SELL",
                            price=format(limit_price_decimal, "f"), size=size_text,
                            order_type="FAK",
                            tick_size=None if tick_size is None else str(tick_size),
                            post_only=False,
                        )
                        order_prepare_source = "rust_on_demand_sell_fak_sign"
                    else:
                        signed_order = await self.client.create_limit_order(
                            asset_id=asset_id,
                            side="SELL",
                            price=format(limit_price_decimal, "f"),
                            size=size_text,
                            post_only=False,
                        )
                        fak_order = replace(signed_order, order_type="FAK")
                        order_prepare_source = "on_demand_sign"
            trace["order_prepare_source"] = order_prepare_source
            if timing_context is not None:
                timing_context["order_prepare_source"] = order_prepare_source
        except asyncio.CancelledError:
            trace["order_create_ms"] = (time.perf_counter_ns() - order_create_started_ns) / 1_000_000.0
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            self._export_metadata_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            raise
        except Exception as exc:
            trace["order_create_ms"] = (time.perf_counter_ns() - order_create_started_ns) / 1_000_000.0
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            self._export_metadata_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            diagnostics = _request_rejection_diagnostics(exc)
            diagnostics.update(
                {
                    "sdk_order_stage": "create_market_order" if is_buy else "create_limit_order",
                    "sdk_market_amount_usdc": (
                        format(market_amount_decimal, "f") if is_buy else None
                    ),
                    "sdk_explicit_max_price": (
                        format(max_price_decimal, "f") if is_buy else None
                    ),
                    "sdk_limit_price": (
                        None if is_buy else format(limit_price_decimal, "f")
                    ),
                    "sdk_error_type": type(exc).__name__,
                    "sdk_error_message": _safe_diagnostic_text(exc),
                    "outcome_unknown": False,
                    "live_order_timing": dict(timing_context or {}),
                }
            )
            logger.error(
                "LIVE_CLOB_ORDER_PREPARATION_FAILED side=%s error_type=%s",
                side,
                type(exc).__name__,
            )
            return False, None, diagnostics
        trace["order_create_ms"] = (time.perf_counter_ns() - order_create_started_ns) / 1_000_000.0
        self._export_order_timing(trace)
        self._export_metadata_timing(trace)

        is_rust_order = isinstance(fak_order, PreparedRustOrder)
        signed_post_only = (
            False if is_rust_order
            else bool(_field(fak_order, "post_only", default=False))
        )
        signed_details = (
            dict(fak_order.signed_details) if is_rust_order
            else _signed_order_diagnostics(fak_order, side)
        )
        signed_details.update(
            {
                "sdk_order_type": "FAK",
                "sdk_post_only": signed_post_only,
                "sdk_explicit_max_price": (
                    format(max_price_decimal, "f") if is_buy else None
                ),
                "sdk_limit_price": None if is_buy else format(limit_price_decimal, "f"),
                "sdk_market_amount_usdc": (
                    format(market_amount_decimal, "f") if is_buy else None
                ),
                "sdk_market_price_source": (
                    "explicit_max_price_no_fresh_book" if is_buy else None
                ),
                "sdk_order_prepare_source": trace.get("order_prepare_source", "on_demand_sign"),
            }
        )
        if is_rust_order and timing_context is not None:
            timing_context["order_engine"] = "rust"
        if signed_details.get("sdk_signed_share_qty") is not None:
            signed_details["sdk_requested_share_qty"] = format(
                Decimal(f"{requested_qty:.6f}"), "f"
            )
            signed_details["sdk_share_qty_rounding_delta"] = format(
                Decimal(f"{requested_qty:.6f}")
                - Decimal(str(signed_details["sdk_signed_share_qty"])),
                "f",
            )
        if on_order_signed is not None:
            signed_event_started_ns = time.perf_counter_ns()
            try:
                on_order_signed(signed_details)
            except BaseException:
                _ACTIVE_ORDER_TRACE.reset(token)
                raise
            if timing_context is not None:
                timing_context["signed_event_persist_ms"] = (
                    time.perf_counter_ns() - signed_event_started_ns
                ) / 1_000_000.0
                self._export_order_timing(trace)
        try:
            post_order_started_ns = time.perf_counter_ns()
            response = await self._post_order_with_timeout(fak_order)
            trace["sdk_post_order_call_ms"] = (
                time.perf_counter_ns() - post_order_started_ns
            ) / 1_000_000.0
            self._export_order_timing(trace)
            self._record_rust_post_timing(response, trace, timing_context)
        except asyncio.CancelledError:
            if "post_order_started_ns" in locals():
                trace["sdk_post_order_call_ms"] = (
                    time.perf_counter_ns() - post_order_started_ns
                ) / 1_000_000.0
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            self._export_metadata_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            raise
        except Exception as exc:
            if "post_order_started_ns" in locals():
                trace["sdk_post_order_call_ms"] = (
                    time.perf_counter_ns() - post_order_started_ns
                ) / 1_000_000.0
            self._record_rust_post_failure(exc, timing_context)
            self._finish_incomplete_http_attempts(trace)
            self._export_order_timing(trace)
            self._export_metadata_timing(trace)
            _ACTIVE_ORDER_TRACE.reset(token)
            diagnostics = _request_rejection_diagnostics(exc)
            diagnostics.update(signed_details)
            diagnostics["live_order_timing"] = dict(timing_context or {})
            if side.upper() == "SELL" and _is_explicit_balance_allowance_rejection(exc):
                diagnostics["sdk_rejection_kind"] = "insufficient_balance_or_allowance"
                diagnostics["outcome_unknown"] = False
                logger.warning(
                    "LIVE_CLOB_SELL_BALANCE_ALLOWANCE_REJECTED status=%s; sell will retry",
                    diagnostics.get("sdk_status"),
                )
                raise LiveBalanceAllowanceRejected(
                    "SELL FAK was explicitly rejected because balance or allowance was unavailable",
                    diagnostic_fields=diagnostics,
                ) from exc
            if _is_explicit_fak_no_fill(exc):
                diagnostics["sdk_rejection_kind"] = "fak_not_filled"
                diagnostics["outcome_unknown"] = False
                logger.warning(
                    "LIVE_CLOB_FAK_NO_FILL side=%s status=%s sdk_order_price=%s sdk_error_message=%s",
                    side,
                    diagnostics.get("sdk_status"),
                    diagnostics.get("sdk_order_price"),
                    diagnostics.get("sdk_error_message"),
                )
                raise LiveFakNoFill(
                    f"{side} FAK was explicitly rejected without a match",
                    diagnostic_fields=diagnostics,
                ) from exc
            if _is_definitive_client_rejection(exc):
                diagnostics["sdk_rejection_kind"] = "explicit_client_rejection"
                diagnostics["outcome_unknown"] = False
                raise LiveFakNoFill(
                    f"{side} FAK was explicitly rejected without an accepted order",
                    diagnostic_fields=diagnostics,
                ) from exc
            if hasattr(exc, "status"):
                logger.error(
                    "LIVE_CLOB_REQUEST_REJECTED side=%s status=%s code=%s restriction=%s retry_after=%s sdk_order_price=%s",
                    side,
                    diagnostics.get("sdk_status"),
                    diagnostics.get("sdk_code"),
                    diagnostics.get("sdk_restriction"),
                    diagnostics.get("sdk_retry_after"),
                    diagnostics.get("sdk_order_price"),
                )
            raise LiveOrderUnknown(
                f"{side} FAK request outcome is unknown ({type(exc).__name__})",
                diagnostic_fields=diagnostics,
            ) from exc

        success = _field(response, "ok", "success")
        order_id = _field(response, "order_id", "orderID", "orderId") or None
        accepted = success is True or (success is None and order_id is not None)
        status = _event_status(_field(response, "status", default="unknown"))
        details = {
            "order_id": str(order_id) if order_id is not None else None,
            "order_status": status,
            **_post_amount_diagnostics(response),
            "trade_ids": [
                str(item)
                for item in (_field(response, "trade_ids", "tradeIDs", "tradeIds", default=()) or ())
            ],
            "transactions_hashes": [
                str(item)
                for item in (
                    _field(response, "transactions_hashes", "transactionsHashes", default=()) or ()
                )
            ],
            "rejection_code": _field(response, "code"),
            "rejection_message": _safe_diagnostic_text(
                _field(response, "message", "error_msg", "errorMsg", "error") or ""
            ),
            "fee_accounting": "paper_fee_formula_applied_to_live_vwap",
            **signed_details,
        }
        self._export_order_timing(trace)
        self._export_metadata_timing(trace)
        details["live_order_timing"] = dict(timing_context or {})
        _ACTIVE_ORDER_TRACE.reset(token)
        if not accepted:
            if success is not False or order_id:
                raise LiveOrderUnknown(
                    f"{side} FAK POST returned an ambiguous acknowledgement",
                    diagnostic_fields=details,
                )
            details["sdk_rejection_kind"] = _post_rejection_kind(details["rejection_message"])
            if side.upper() == "SELL" and _is_explicit_balance_allowance_rejection_response(response):
                details["sdk_rejection_kind"] = "insufficient_balance_or_allowance"
                details["outcome_unknown"] = False
                logger.warning("LIVE_CLOB_SELL_BALANCE_ALLOWANCE_REJECTED response; sell will retry")
                raise LiveBalanceAllowanceRejected(
                    "SELL FAK was explicitly rejected because balance or allowance was unavailable",
                    diagnostic_fields=details,
                )
            if _is_explicit_fak_no_fill_response(response):
                details["sdk_rejection_kind"] = "fak_not_filled"
                details["outcome_unknown"] = False
                logger.warning(
                    "LIVE_CLOB_FAK_NO_FILL side=%s status=%s code=%s sdk_order_price=%s sdk_error_message=%s",
                    side,
                    details.get("sdk_status"),
                    details.get("rejection_code"),
                    details.get("sdk_order_price"),
                    _safe_diagnostic_text(details.get("rejection_message", "")),
                )
                raise LiveFakNoFill(
                    f"{side} FAK was explicitly rejected without a match",
                    diagnostic_fields=details,
                )
            return False, None, details
        if status in {"", "delayed", "live", "unmatched", "unknown", "none"}:
            raise LiveOrderUnknown(
                f"accepted {side} FAK has unresolved status={status} order_id={order_id}",
                diagnostic_fields=details,
            )

        fill = _post_fill(response, side, requested_qty, self.fee_rate)
        if fill is None or order_id is None:
            raise LiveOrderUnknown(
                f"accepted {side} FAK POST omitted valid matched amounts or order ID",
                diagnostic_fields=details,
            )
        details["fill_source"] = "POST_RESPONSE"
        return True, fill, details
