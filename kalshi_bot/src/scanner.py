"""
scanner.py
----------
Market-discovery + order-book quality filters.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Tuple

from .client import KalshiClient

logger = logging.getLogger(__name__)


def _minutes_until(close_time_iso: str) -> int:
    close_dt = datetime.fromisoformat(close_time_iso).astimezone(timezone.utc)
    return int((close_dt - datetime.now(timezone.utc)).total_seconds() / 60)


def _implied_ask(best_bid_no: int) -> int:
    """
    Implied ask for YES = 100 - best_bid_no
    """
    return 100 - best_bid_no


def depth_score(levels: List[Tuple[int, int]], *, depth_window: int) -> int:
    """
    Sum liquidity within `depth_window` cents of top-of-book.
    Args:
        levels: list of (price, size) tuples, sorted best-to-worse.
    """
    if not levels:
        return 0
    top_price = levels[0][0]
    window_limit = top_price - depth_window
    total = sum(size for price, size in levels if price >= window_limit)
    return total


async def scan_markets(client: KalshiClient, config: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Full SCAN step (Step 1). Returns markets that pass time filters.
    """
    markets = await client.get_markets()
    whitelisted = config.get("ticker_whitelist") or []
    min_mins = config["time_to_close_min"]
    max_mins = config["time_to_close_max"]
    filtered: List[Dict[str, Any]] = []

    for m in markets:
        try:
            if m.get("status") != "active":
                continue
            if whitelisted and m["ticker"] not in whitelisted:
                continue
            mins_left = _minutes_until(m["close_time"])
            if mins_left < min_mins or mins_left > max_mins:
                continue
            filtered.append(m)
        except Exception as exc:
            logger.debug("Market skip error %s: %s", m.get("ticker"), exc)

    logger.info("SCAN: %d / %d markets pass time filters", len(filtered), len(markets))
    return filtered


async def evaluate_orderbook(
    client: KalshiClient,
    ticker: str,
    config: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """
    Step 2 – depth & spread filters on an individual ticker.
    Returns dict with computed metrics or None if rejected.
    """
    try:
        ob = await client.get_orderbook(ticker)
    except Exception as exc:
        logger.warning("Order-book fetch failed for %s: %s", ticker, exc)
        return None

    best_yes = int(ob["yes"]["bids"][0]["price"]) if ob["yes"]["bids"] else None  # type: ignore
    best_no_bid = int(ob["no"]["bids"][0]["price"]) if ob["no"]["bids"] else None  # type: ignore
    if best_yes is None or best_no_bid is None:
        return None

    implied_ask = _implied_ask(best_no_bid)
    spread = implied_ask - best_yes
    max_spread = config["max_spread"]
    if spread > max_spread:
        logger.debug("%s rejected: spread %s > %s", ticker, spread, max_spread)
        return None

    depth_window = config["depth_window_cents"]
    yes_levels = [(int(lvl["price"]), int(lvl["size"])) for lvl in ob["yes"]["bids"]]  # type: ignore
    depth = depth_score(yes_levels, depth_window=depth_window)
    min_depth = config["min_depth"]
    if depth < min_depth:
        logger.debug("%s rejected: depth %s < %s", ticker, depth, min_depth)
        return None

    return {
        "ticker": ticker,
        "best_yes_bid": best_yes,
        "implied_ask": implied_ask,
        "spread": spread,
        "depth": depth,
    }
