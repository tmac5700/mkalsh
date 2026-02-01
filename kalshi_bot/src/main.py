"""
main.py
-------
Async entry-point orchestrating the strict 7-step workflow.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from .client import KalshiClient
from .scanner import scan_markets, evaluate_orderbook
from .gatekeeper import confirm_trade
from .execution import execute_trade
from .journal import append as append_journal

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"
CONFIG_PATH = CONFIG_DIR / "config.yaml"


def setup_logging(config: Dict[str, Any]) -> None:
    level_str = config.get("log_level", "INFO").upper()
    level = getattr(logging, level_str, logging.INFO)
    fmt = "%(asctime)s - %(levelname)s - %(name)s - %(message)s"
    logging.basicConfig(
        level=level,
        format=fmt,
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(config.get("log_file", "kalshi_bot.log")),
        ],
    )


async def safe_shutdown(client: KalshiClient) -> None:
    """
    Cancel orders and close sessions on Ctrl+C.
    """
    logging.getLogger(__name__).info("Safe shutdown initiated.")
    await client.close()


async def run_cycle(client: KalshiClient, config: Dict[str, Any]) -> None:
    """
    Execute one full 7-step cycle.
    """
    # Step 1 ------------------------------------------------------------
    markets = await scan_markets(client, config)

    # Step 2 ------------------------------------------------------------
    candidates: List[Dict[str, Any]] = []
    for m in markets:
        info = await evaluate_orderbook(client, m["ticker"], config)
        if info:
            candidates.append(info)

    if not candidates:
        logging.getLogger(__name__).info("No candidates passed spread/depth filters.")
        return

    # Currently pick first candidate
    market_info = candidates[0]

    # Step 3 ------------------------------------------------------------
    approved = await confirm_trade(market_info, config)
    if not approved:
        logging.getLogger(__name__).info("Trade rejected at manual gate.")
        return

    # Steps 4–6 --------------------------------------------------------
    trade_entry = await execute_trade(client, market_info, config)

    # Step 7 -----------------------------------------------------------
    append_journal(trade_entry, config["journal_file"])


async def main() -> None:
    # Load YAML
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        config: Dict[str, Any] = yaml.safe_load(f)

    setup_logging(config)

    client = KalshiClient(
        api_base=config["api_base_url"],
        ws_url=config["websocket_url"],
    )

    # Safe-shutdown handling
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(safe_shutdown(client)))

    try:
        while True:
            await run_cycle(client, config)
            await asyncio.sleep(config["poll_interval_seconds"])
    finally:
        await safe_shutdown(client)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
