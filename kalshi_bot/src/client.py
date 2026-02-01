"""
client.py
---------
Async Kalshi REST + WebSocket wrapper.

Only officially documented endpoints are used; unknown ones are wrapped
with `TODO: Verify Endpoint` comments for later confirmation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from aiohttp import ClientSession, ClientTimeout, WSMsgType
from dotenv import load_dotenv

logger = logging.getLogger(__name__)


class KalshiAuthError(RuntimeError):
    """Raised when auth fails."""


class KalshiClient:
    """
    Thin async wrapper around Kalshi's REST and WebSocket interfaces.
    """

    def __init__(self, api_base: str, ws_url: str, *, session: Optional[ClientSession] = None) -> None:
        load_dotenv()
        self.api_key: str = os.getenv("KALSHI_API_KEY", "")
        self.api_secret: str = os.getenv("KALSHI_API_SECRET", "")
        if not self.api_key or not self.api_secret:
            raise KalshiAuthError("Missing KALSHI_API_KEY or KALSHI_API_SECRET in environment.")

        self.api_base = api_base.rstrip("/")
        self.ws_url = ws_url
        self._session_external = session is not None
        self._session = session  # may be None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._ws_lock = asyncio.Lock()

    # --------------------------------------------------------------------- #
    # Helpers
    # --------------------------------------------------------------------- #
    async def _ensure_session(self) -> ClientSession:
        if self._session is None:
            timeout = ClientTimeout(total=30)
            self._session = ClientSession(timeout=timeout)
        return self._session

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def _headers(self) -> Dict[str, str]:
        return {
            "Content-Type": "application/json",
            "Kalshi-API-Key": self.api_key,
            "Kalshi-API-Secret": self.api_secret,
        }

    # --------------------------------------------------------------------- #
    # REST
    # --------------------------------------------------------------------- #
    async def _request(
        self,
        method: str,
        endpoint: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        url = f"{self.api_base}{endpoint}"
        session = await self._ensure_session()
        async with session.request(
            method.upper(),
            url,
            headers=self._headers(),
            params=params,
            json=json_payload,
        ) as resp:
            if resp.status >= 400:
                body = await resp.text()
                logger.error("HTTP %s %s failed (%s): %s", method.upper(), endpoint, resp.status, body)
                raise RuntimeError(f"Kalshi API error {resp.status}")
            return await resp.json()

    # Markets ---------------------------------------------------------- #
    async def get_markets(self) -> List[Dict[str, Any]]:
        """Return list of markets with metadata."""
        data = await self._request("GET", "/v1/markets")  # TODO: Verify Endpoint
        markets: List[Dict[str, Any]] = data.get("markets", [])
        logger.debug("Fetched %d markets", len(markets))
        return markets

    # Order-book ------------------------------------------------------- #
    async def get_orderbook(self, ticker: str) -> Dict[str, Any]:
        """Return full order-book for given ticker."""
        data = await self._request("GET", f"/v1/orderbooks/{ticker}")  # TODO: Verify Endpoint
        return data

    # Balance ---------------------------------------------------------- #
    async def get_balance(self) -> Optional[float]:
        try:
            data = await self._request("GET", "/v1/balance")  # TODO: Verify Endpoint
            return float(data.get("available_balance", 0.0))
        except Exception as exc:
            logger.warning("Balance query failed: %s", exc)
            return None

    # Orders ----------------------------------------------------------- #
    async def place_order(
        self,
        ticker: str,
        side: str,
        price: int,
        size: int,
        *,
        post_only: bool = True,
    ) -> Dict[str, Any]:
        """
        Place a limit order.

        Args:
            side: "YES" or "NO"
            price: integer 0-99
            size: contract qty
        """
        assert 0 <= price <= 99, "price must be between 0 and 99"
        payload = {
            "ticker": ticker,
            "side": side.upper(),
            "price": price,
            "quantity": size,
            "post_only": post_only,
            "client_order_id": f"{ticker}-{side}-{self._now_iso()}",
        }
        data = await self._request("POST", "/v1/orders", json_payload=payload)  # TODO: Verify Endpoint
        logger.info("Placed order %s", data.get("order_id"))
        return data

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        return await self._request("DELETE", f"/v1/orders/{order_id}")

    # Positions -------------------------------------------------------- #
    async def close_position(self, ticker: str) -> None:
        """
        Market close by sending opposing order sized to position.
        """
        # TODO: Verify Kalshi positions endpoint
        try:
            data = await self._request("GET", f"/v1/positions/{ticker}")
            yes_pos = data.get("yes_size", 0)
            no_pos = data.get("no_size", 0)
            net = yes_pos - no_pos
        except Exception as exc:
            logger.warning("Unable to fetch position for %s: %s", ticker, exc)
            return

        side = "NO" if net > 0 else "YES"
        qty = abs(net)
        if qty == 0:
            return
        price = 1  # aggressively close
        await self.place_order(ticker, side, price, qty, post_only=False)

    # --------------------------------------------------------------------- #
    # WebSocket (order-book stream)
    # --------------------------------------------------------------------- #
    @asynccontextmanager
    async def orderbook_ws(self, ticker: str):
        """
        Async generator yielding order-book snapshots for `ticker`.
        """
        await self._ws_lock.acquire()
        try:
            if self._ws is None or self._ws.closed:
                session = await self._ensure_session()
                self._ws = await session.ws_connect(self.ws_url)
                # TODO: Verify WS auth handshake if any
            # Subscribe
            subscribe_msg = json.dumps({"type": "subscribe", "ticker": ticker})
            await self._ws.send_str(subscribe_msg)

            try:
                yield self._ws
            finally:
                # Unsubscribe
                unsub_msg = json.dumps({"type": "unsubscribe", "ticker": ticker})
                await self._ws.send_str(unsub_msg)
        finally:
            self._ws_lock.release()

    # --------------------------------------------------------------------- #
    # Cleanup
    # --------------------------------------------------------------------- #
    async def close(self) -> None:
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._session and not self._session_external:
            await self._session.close()
