"""
gatekeeper.py
-------------
Manual confirmation layer (Step 3).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)


async def confirm_trade(market_info: Dict[str, Any], config: Dict[str, Any]) -> bool:
    """
    Blocks until manual approval via console, unless config.manual_approval is False.
    """
    if not config.get("manual_approval", True):
        logger.info("Manual gate disabled – auto-approve trade.")
        return True

    ticker = market_info["ticker"]
    spread = market_info["spread"]
    depth = market_info["depth"]
    prompt = (
        f"\n=== MANUAL APPROVAL REQUIRED ===\n"
        f"Ticker      : {ticker}\n"
        f"Spread (¢)  : {spread}\n"
        f"Depth       : {depth}\n"
        f"Approve? [y/N] "
    )
    loop = asyncio.get_event_loop()
    response = await loop.run_in_executor(None, input, prompt)
    decision = response.strip().lower() in {"y", "yes"}
    logger.info("Manual approval for %s: %s", ticker, decision)
    return decision
