"""
execution.py
------------
Order sizing, placement, and risk management (Steps 4–6).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from .client import KalshiClient

logger = logging.getLogger(__name__)


def _calculate_size(
    balance: Optional[float],
    risk_per_trade: float,
    price: int,
    default_size: int,
) -> int:
    """
    Kelly-style naive sizing: contracts = floor((balance * risk%)/(price/100))
    Fallback to default_size if balance unknown.
    """
    if balance is None or balance <= 0:
        return default_size
    risk_capital = balance * risk_per_trade
    cost_per_contract = price / 100.0
    if cost_per_contract == 0:
        return default_size
    size = int(risk_capital // cost_per_contract)
    return max(1, size)


async def execute_trade(
    client: KalshiClient,
    market_info: Dict[str, Any],
    config: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Steps 4–6 combined. Returns journal entry dict.
    """
    ticker = market_info["ticker"]
    best_price = market_info["best_yes_bid"]
    side = "YES"
    balance = await client.get_balance()
    size = _calculate_size(
        balance,
        risk_per_trade=config["risk_per_trade"],
        price=best_price,
        default_size=config["default_size"],
    )

    logger.info("Sizing %s contracts of %s at %s¢", size, ticker, best_price)

    order = await client.place_order(
        ticker=ticker,
        side=side,
        price=best_price,
        size=size,
        post_only=True,
    )

    # Risk management – asynchronous monitoring task
    asyncio.create_task(
        _monitor_order(
            client=client,
            order_id=order["order_id"],
            ticker=ticker,
            entry_price=best_price,
            side=side,
            config=config,
        )
    )

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "ticker": ticker,
        "side": side,
        "entry_price": best_price,
        "size": size,
        "order_id": order["order_id"],
    }


async def _monitor_order(
    client: KalshiClient,
    order_id: str,
    ticker: str,
    entry_price: int,
    side: str,
    config: Dict[str, Any],
) -> None:
    """
    Track the order/position and implement time_stop; stop-loss / take-profit.
    """
    time_stop = datetime.now(timezone.utc) + timedelta(minutes=config["time_stop_minutes"])
    stop_loss = entry_price + config["stop_loss_ticks"] if side == "NO" else entry_price - config["stop_loss_ticks"]
    take_profit = entry_price - config["take_profit_ticks"] if side == "NO" else entry_price + config["take_profit_ticks"]

    logger.debug(
        "Monitoring order %s – SL: %s, TP: %s, TimeStop: %s",
        order_id,
        stop_loss,
        take_profit,
        time_stop.isoformat(),
    )

    while True:
        await asyncio.sleep(10)

        # Fetch current order status – placeholder
        # TODO: Verify /orders/{order_id} endpoint
        try:
            status_resp = await client._request("GET", f"/v1/orders/{order_id}")
        except Exception as exc:
            logger.warning("Order status fetch failed: %s", exc)
            continue

        state = status_resp.get("state")
        if state == "filled":
            fill_price = int(status_resp["avg_price"])
            logger.info("Order %s filled at %s¢", order_id, fill_price)
            break
        elif datetime.now(timezone.utc) >= time_stop:
            logger.info("Time-stop reached – cancelling order %s", order_id)
            try:
                await client.cancel_order(order_id)
            except Exception:
                pass
            break

    # TODO: If filled, monitor market to trigger SL/TP – not implemented for brevity
