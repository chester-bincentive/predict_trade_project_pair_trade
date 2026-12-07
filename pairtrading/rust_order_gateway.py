from __future__ import annotations

import asyncio
import itertools
import json
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)


class RustOrderGatewayError(RuntimeError):
    """A failure returned by the persistent Rust CLOB process."""

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        kind: str = "unknown",
        code: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.kind = kind
        self.code = code
        self.details = dict(details or {})


@dataclass(frozen=True)
class PreparedRustOrder:
    handle: str
    signed_details: dict[str, Any]


def _gateway_binary() -> Path:
    configured = os.environ.get("PAIR_RUST_ORDER_GATEWAY_BIN", "").strip()
    if configured:
        path = Path(configured).expanduser()
        if not path.is_absolute():
            path = Path(__file__).resolve().parents[1] / path
        return path

    project_root = Path(__file__).resolve().parents[1]
    executable = "pair_order_gateway.exe" if sys.platform == "win32" else "pair_order_gateway"
    release = project_root / "rust_order_gateway" / "target" / "release" / executable
    debug = project_root / "rust_order_gateway" / "target" / "debug" / executable
    return release if release.is_file() else debug


class RustOrderGateway:
    """Long-lived JSON-lines bridge to the official Rust CLOB SDK.

    Request framing is serialized only while writing to the subprocess pipe. Each CLOB
    request has its own response future and Rust executes requests concurrently.
    """

    def __init__(
        self,
        *,
        private_key: str,
        wallet: str | None,
        wallet_type: str,
    ) -> None:
        self._private_key = private_key
        self._wallet = wallet
        self._wallet_type = wallet_type
        self._connected_wallet: str | None = None
        self._connected_wallet_type: str | None = None
        self._process: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._keepalive_task: asyncio.Task[None] | None = None
        self._event_tasks: set[asyncio.Task[Any]] = set()
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._ids = itertools.count(1)
        self._write_lock = asyncio.Lock()
        self._event_handler: Callable[[dict[str, Any]], Any] | None = None

    def set_event_handler(self, handler: Callable[[dict[str, Any]], Any] | None) -> None:
        self._event_handler = handler

    @property
    def connected_wallet(self) -> str | None:
        return self._connected_wallet

    @property
    def connected_wallet_type(self) -> str | None:
        return self._connected_wallet_type

    async def start(self) -> None:
        if self._process is not None:
            return
        binary = _gateway_binary()
        if not binary.is_file():
            raise FileNotFoundError(
                "Rust order gateway binary is missing; build rust_order_gateway or set "
                "PAIR_RUST_ORDER_GATEWAY_BIN"
            )
        child_env = dict(os.environ)
        child_env["POLYMARKET_PRIVATE_KEY"] = self._private_key
        child_env["PAIR_POLYMARKET_WALLET_TYPE"] = self._wallet_type
        if self._wallet:
            child_env["POLYMARKET_WALLET_ADDRESS"] = self._wallet
        process = await asyncio.create_subprocess_exec(
            str(binary),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=child_env,
        )
        child_env["POLYMARKET_PRIVATE_KEY"] = ""
        self._private_key = ""
        self._process = process
        self._reader_task = asyncio.create_task(
            self._read_responses(), name="rust-order-gateway-responses",
        )
        self._stderr_task = asyncio.create_task(
            self._read_stderr(), name="rust-order-gateway-stderr",
        )
        try:
            hello = await self._request("hello")
            rust_wallet = str(hello.get("wallet", ""))
            rust_type = str(hello.get("wallet_type", ""))
            if self._wallet and rust_wallet.casefold() != self._wallet.casefold():
                raise RuntimeError("Rust signer wallet does not match POLYMARKET_WALLET_ADDRESS")
            if rust_type.casefold() != self._wallet_type.casefold():
                raise RuntimeError("Rust signer wallet type does not match PAIR_POLYMARKET_WALLET_TYPE")
            self._connected_wallet = rust_wallet
            self._connected_wallet_type = rust_type
            logger.info("RUST_CLOB_GATEWAY_CONNECTED wallet_type=%s", rust_type)
            self._keepalive_task = asyncio.create_task(
                self._keepalive_loop(), name="rust-order-gateway-keepalive",
            )
        except BaseException:
            await self.close()
            raise

    async def prepare_limit(
        self,
        *,
        asset_id: str,
        side: str,
        price: str,
        size: str,
        order_type: str,
        tick_size: str | None = None,
        post_only: bool = False,
        expires_epoch: float | None = None,
        handle_ttl_seconds: float | None = None,
    ) -> PreparedRustOrder:
        request: dict[str, Any] = {
            "token_id": str(asset_id),
            "side": str(side).upper(),
            "price": str(price),
            "size": str(size),
            "order_type": str(order_type).upper(),
            "post_only": bool(post_only),
        }
        if tick_size is not None:
            request["tick_size"] = str(tick_size)
        if expires_epoch is not None:
            request["expires_epoch"] = float(expires_epoch)
        if handle_ttl_seconds is not None:
            request["handle_ttl_seconds"] = float(handle_ttl_seconds)
        result = await self._request("prepare_limit", **request)
        handle = str(result.get("handle", ""))
        if not handle:
            raise RustOrderGatewayError("Rust gateway prepared an order without a handle")
        signed = result.get("signed_details")
        return PreparedRustOrder(
            handle=handle,
            signed_details=dict(signed) if isinstance(signed, dict) else {},
        )

    async def prepare_market_buy(
        self,
        *,
        asset_id: str,
        amount_usdc: str,
        max_price: str,
        tick_size: str | None = None,
        handle_ttl_seconds: float = 2.0,
    ) -> PreparedRustOrder:
        request: dict[str, Any] = {
            "token_id": str(asset_id),
            "amount_usdc": str(amount_usdc),
            "max_price": str(max_price),
        }
        if tick_size is not None:
            request["tick_size"] = str(tick_size)
        request["handle_ttl_seconds"] = float(handle_ttl_seconds)
        result = await self._request("prepare_market_buy", **request)
        handle = str(result.get("handle", ""))
        if not handle:
            raise RustOrderGatewayError("Rust gateway prepared a market order without a handle")
        signed = result.get("signed_details")
        return PreparedRustOrder(
            handle=handle,
            signed_details=dict(signed) if isinstance(signed, dict) else {},
        )

    async def post_prepared(self, prepared: PreparedRustOrder | str) -> dict[str, Any]:
        handle = prepared.handle if isinstance(prepared, PreparedRustOrder) else str(prepared)
        return await self._request("post_prepared", handle=handle)

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        return await self._request("cancel_order", order_id=str(order_id))

    async def get_order(self, order_id: str) -> dict[str, Any]:
        return await self._request("get_order", order_id=str(order_id))

    async def list_open_orders(
        self, *, condition_id: str | None = None, order_id: str | None = None,
        asset_id: str | None = None,
    ) -> list[dict[str, Any]]:
        request: dict[str, Any] = {}
        if condition_id:
            request["condition_id"] = str(condition_id)
        if order_id:
            request["order_id"] = str(order_id)
        if asset_id:
            request["asset_id"] = str(asset_id)
        result = await self._request("list_open_orders", **request)
        rows = result.get("orders")
        return [dict(row) for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []

    async def list_account_trades(self, *, condition_id: str) -> list[dict[str, Any]]:
        result = await self._request("list_account_trades", condition_id=str(condition_id))
        rows = result.get("trades")
        return [dict(row) for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []

    async def get_balance_allowance(self) -> dict[str, Any]:
        return await self._request("get_balance_allowance")

    async def get_market(self, condition_id: str) -> dict[str, Any]:
        return await self._request("get_market", condition_id=str(condition_id))

    async def keepalive(self) -> dict[str, Any]:
        return await self._request("keepalive")

    async def _keepalive_loop(self) -> None:
        while self._process is not None:
            await asyncio.sleep(20.0)
            try:
                await self.keepalive()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("RUST_CLOB_GATEWAY_KEEPALIVE_FAILED error_type=%s", type(exc).__name__)

    async def _request(self, operation: str, **payload: Any) -> dict[str, Any]:
        process = self._process
        if process is None or process.stdin is None:
            raise RuntimeError("Rust order gateway is not running")
        request_id = next(self._ids)
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        message = json.dumps({"id": request_id, "op": operation, **payload}, separators=(",", ":"))
        try:
            async with self._write_lock:
                process.stdin.write(message.encode("utf-8") + b"\n")
                await process.stdin.drain()
            timeout_seconds = {
                "hello": 10.0, "keepalive": 5.0,
                "post_prepared": 10.0, "cancel_order": 6.0,
                "prepare_limit": 10.0, "prepare_market_buy": 10.0,
                "get_order": 9.0, "list_open_orders": 9.0,
                "list_account_trades": 9.0, "get_balance_allowance": 9.0,
                "get_market": 9.0,
            }.get(operation, 5.0)
            response = await asyncio.wait_for(future, timeout=timeout_seconds)
        except asyncio.TimeoutError as exc:
            raise RustOrderGatewayError(
                f"Rust gateway {operation} response exceeded {timeout_seconds:.1f}s",
                kind="Timeout",
            ) from exc
        finally:
            self._pending.pop(request_id, None)
        if not response.get("ok"):
            details = response.get("error")
            if not isinstance(details, dict):
                details = {}
            raw_status = details.get("status")
            try:
                status = int(raw_status) if raw_status is not None else None
            except (TypeError, ValueError, OverflowError):
                status = None
            raise RustOrderGatewayError(
                str(details.get("message") or "Rust CLOB request failed"),
                status=status,
                kind=str(details.get("kind") or "unknown"),
                code=str(details.get("code")) if details.get("code") is not None else None,
                details=details,
            )
        result = response.get("result")
        if not isinstance(result, dict):
            raise RustOrderGatewayError("Rust gateway returned a malformed response")
        return result

    def _dispatch_event(self, message: dict[str, Any]) -> None:
        handler = self._event_handler
        if handler is None:
            return
        try:
            result = handler(message)
            if hasattr(result, "__await__"):
                task = asyncio.create_task(result)
                self._event_tasks.add(task)
                task.add_done_callback(self._event_task_done)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("RUST_CLOB_GATEWAY_EVENT_HANDLER_FAILED error_type=%s", type(exc).__name__)

    def _event_task_done(self, task: asyncio.Task[Any]) -> None:
        self._event_tasks.discard(task)
        if task.cancelled():
            return
        try:
            error = task.exception()
        except asyncio.CancelledError:
            return
        if error is not None:
            logger.error(
                "RUST_CLOB_GATEWAY_EVENT_HANDLER_FAILED error_type=%s",
                type(error).__name__,
            )

    async def _read_responses(self) -> None:
        process = self._process
        if process is None or process.stdout is None:
            return
        try:
            while line := await process.stdout.readline():
                try:
                    response = json.loads(line)
                except (UnicodeDecodeError, json.JSONDecodeError):
                    logger.error("RUST_CLOB_GATEWAY_PROTOCOL_ERROR invalid_json=true")
                    continue
                if not isinstance(response, dict):
                    continue
                if response.get("type") == "event":
                    self._dispatch_event(response)
                    continue
                if response.get("type") == "stream_status":
                    logger.info(
                        "RUST_CLOB_GATEWAY_STREAM stream=%s state=%s",
                        response.get("stream"), response.get("state"),
                    )
                    self._dispatch_event(response)
                    continue
                try:
                    request_id = int(response.get("id"))
                except (TypeError, ValueError, OverflowError):
                    continue
                future = self._pending.get(request_id)
                if future is not None and not future.done():
                    future.set_result(response)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("RUST_CLOB_GATEWAY_READER_FAILED error_type=%s", type(exc).__name__)
        finally:
            for future in tuple(self._pending.values()):
                if not future.done():
                    future.set_exception(RuntimeError("Rust order gateway closed its response stream"))

    async def _read_stderr(self) -> None:
        process = self._process
        if process is None or process.stderr is None:
            return
        try:
            while line := await process.stderr.readline():
                message = line.decode("utf-8", errors="replace").strip()
                if message:
                    logger.info("RUST_CLOB_GATEWAY %s", message[:700])
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("RUST_CLOB_GATEWAY_STDERR_FAILED error_type=%s", type(exc).__name__)

    async def close(self) -> None:
        keepalive_task, self._keepalive_task = self._keepalive_task, None
        if keepalive_task is not None and not keepalive_task.done():
            keepalive_task.cancel()
            await asyncio.gather(keepalive_task, return_exceptions=True)
        process, self._process = self._process, None
        if process is None:
            return
        if process.stdin is not None:
            process.stdin.close()
        try:
            await asyncio.wait_for(process.wait(), timeout=15.0)
        except asyncio.TimeoutError:
            process.terminate()
            try:
                await asyncio.wait_for(process.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                process.kill()
                await process.wait()
        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        tasks = [task for task in (self._reader_task, self._stderr_task) if task is not None]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._event_tasks:
            pending_events = set(self._event_tasks)
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending_events, return_exceptions=True), timeout=2.0,
                )
            except asyncio.TimeoutError:
                for task in pending_events:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*pending_events, return_exceptions=True)
            self._event_tasks.clear()
        self._reader_task = None
        self._stderr_task = None
        self._private_key = ""

