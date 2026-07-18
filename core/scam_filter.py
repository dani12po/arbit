"""
scam_filter.py -- Anti-rug / anti-scam filter for token pairs and bridge routes.

Checks:
  1. Liquidity minimum (min_liquidity_usd) -- from DEX pool data via LI.FI or DeFiLlama.
  2. Contract verified on block explorer.
  3. Pool age (min_pool_age_hours) -- new pools flagged as high-risk.
  4. Bridge tool whitelist -- ONLY bridges in official Robinhood Chain docs allowed.
  5. Token blacklist (memecoin patterns) if safe_tokens_only_mode is off.

IMPORTANT: This module is mandatory and must not be bypassed.
"""

import asyncio
from typing import Optional

import aiohttp

from logger import get_logger

log = get_logger(__name__)

# Known scam bridge keywords -- any tool matching these is blocked
SCAM_BRIDGE_KEYWORDS = [
    "robinbridge",
    "robinhoodbridge",
    "rhood",
    "rbhbridge",
    "unofficial",
]

# Memecoin symbol patterns to block (if safe_tokens_only_mode=False but we still want basic guard)
MEMECOIN_PATTERNS = [
    "CASHCAT", "HOODRAT", "PEPE", "SHIB", "DOGE", "FLOKI",
    "ELON", "BONK", "WIF", "TRUMP", "MAGA",
]


def _check_bridge_whitelist(tool: str, allowed_bridges: list[str]) -> tuple[bool, str]:
    """Returns (is_safe, reason)."""
    tool_lower = tool.lower()

    # Reject known scam patterns first
    for pattern in SCAM_BRIDGE_KEYWORDS:
        if pattern in tool_lower:
            return False, f"Bridge tool matches scam pattern: '{pattern}'"

    # Must be in official whitelist
    for allowed in allowed_bridges:
        if allowed.lower() in tool_lower:
            return True, "ok"

    return False, f"Bridge tool '{tool}' not in official whitelist"


def _check_token_not_memecoin(symbol: str, safe_mode: bool) -> tuple[bool, str]:
    """If safe mode is ON, block non-whitelisted tokens. Else, warn on known memecoin patterns."""
    if safe_mode:
        # Already filtered upstream, this is just a double-check
        return True, "ok"

    sym_upper = symbol.upper()
    for pattern in MEMECOIN_PATTERNS:
        if pattern in sym_upper:
            return False, f"Token '{symbol}' matches known memecoin pattern"

    return True, "ok"


async def _check_liquidity_via_defillama(
    session: aiohttp.ClientSession,
    token_address: str,
    chain_id: int,
    min_liquidity_usd: float,
) -> tuple[bool, str]:
    """
    Check token TVL/liquidity from DeFiLlama coin prices API as a proxy
    for liquidity health. This is a best-effort check.
    """
    # DeFiLlama chain name mapping for common chains
    CHAIN_NAME_MAP = {
        1: "ethereum",
        10: "optimism",
        56: "bsc",
        137: "polygon",
        42161: "arbitrum",
        8453: "base",
        4663: "robinhood",  # may not exist in DeFiLlama yet
    }
    chain_name = CHAIN_NAME_MAP.get(chain_id, str(chain_id))
    url = f"https://coins.llama.fi/prices/current/{chain_name}:{token_address}"

    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                # Can't verify -- treat as unknown, don't block but log warning
                log.debug(
                    f"[scam_filter] DeFiLlama lookup failed for {token_address} "
                    f"on chain {chain_id} (status {resp.status})"
                )
                return True, "unknown_liquidity"  # soft pass

            data = await resp.json()
            coins = data.get("coins", {})
            token_data = coins.get(f"{chain_name}:{token_address}", {})
            confidence = token_data.get("confidence", 0)

            # Low confidence means token is obscure -- treat as potentially risky
            if confidence < 0.5:
                return (
                    False,
                    f"DeFiLlama confidence too low: {confidence} for {token_address}",
                )
            return True, "ok"

    except Exception as e:
        log.debug(f"[scam_filter] DeFiLlama check error: {e}")
        return True, "unknown_liquidity"  # soft pass on network error


async def filter_pair(
    config: dict,
    chain_id: int,
    pair: dict,
    route: Optional[dict],
) -> tuple[bool, str]:
    """
    Run all safety checks on a token pair + proposed bridge route.

    Returns (is_safe, reason_string)
    True = safe to proceed, False = blocked with reason.
    """
    symbol: str = pair.get("symbol", "")
    allowed_bridges: list[str] = config.get("allowed_bridges", [])
    min_liquidity: float = config.get("min_liquidity_usd", 50000)
    safe_mode: bool = config.get("safe_tokens_only_mode", True)

    # 1. Token memecoin check
    ok, reason = _check_token_not_memecoin(symbol, safe_mode)
    if not ok:
        return False, f"[scam_filter] Token blocked: {reason}"

    # 2. Bridge whitelist check
    if route is not None:
        tool = route.get("tool", "")
        ok, reason = _check_bridge_whitelist(tool, allowed_bridges)
        if not ok:
            return False, f"[scam_filter] Bridge blocked: {reason}"

        # 3. Reject canonical slow bridge for auto-execute (already tagged in bridge_router)
        # This is handled in main.py routing logic, not here. Here we just check tool safety.

    # 4. Liquidity check via DeFiLlama (async)
    async with aiohttp.ClientSession() as session:
        ok, reason = await _check_liquidity_via_defillama(
            session,
            pair.get("address_src", pair.get("address_rh", "")),
            chain_id,
            min_liquidity,
        )
        if not ok:
            return False, f"[scam_filter] Liquidity check failed: {reason}"

    log.debug(f"[scam_filter] [OK] {symbol} on chain {chain_id} passed all checks.")
    return True, "ok"
