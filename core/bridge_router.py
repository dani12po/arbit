"""
bridge_router.py -- Find best bridge route between source chain and Robinhood Chain.
Uses lifi_client for rate-limit-aware requests.

Bridge speed tiers:
  instant  : Relay, Across           (seconds)   -> auto-execute
  minutes  : LiFi/0x, LayerZero, CCIP (minutes)  -> auto-execute (higher threshold)
  slow     : Canonical Arbitrum      (7 days)    -> rebalancing only
"""

import asyncio
from typing import Optional

from logger import get_logger
from core.lifi_client import lifi_post, is_rate_limited_for

log = get_logger(__name__)

INSTANT_MAX_SEC = 120
MINUTES_MAX_SEC = 600

_TOOL_TIERS: list[tuple[list[str], str, str]] = [
    (["relay", "relaydepository", "relaybridge"],  "instant", "Relay"),
    (["across"],                                    "instant", "Across"),
    (["glacis"],                                    "instant", "Glacis"),
    (["lifi", "li.fi", "jumper", "0x", "zerox", "fly", "lifiintents"],
                                                    "minutes", "LiFi/0x"),
    (["stargate", "layerz", "layerzero", "oft"],    "minutes", "LayerZero/Stargate"),
    (["ccip", "chainlink"],                         "minutes", "Chainlink CCIP"),
    (["canonical", "arbitrum_bridge", "arbitrum"],  "slow",    "Canonical Arbitrum"),
]

SCAM_BRIDGE_KEYWORDS = ["robinbridge", "robinhoodbridge", "rbhbridge", "unofficial"]


def _classify_tool(tool: str) -> tuple[str, str]:
    tl = tool.lower()
    for patterns, tier, display in _TOOL_TIERS:
        if any(p in tl for p in patterns):
            return tier, display
    return "minutes", tool


def _is_allowed_bridge(tool: str, allowed_bridges: list[str]) -> bool:
    tl = tool.lower()
    if any(s in tl for s in SCAM_BRIDGE_KEYWORDS):
        return False
    for allowed in allowed_bridges:
        al = allowed.lower().replace("_", "")
        tl_clean = tl.replace("_", "")
        # Match exact, prefix, atau substring
        if al in tl_clean or tl_clean.startswith(al[:5]):
            return True
    return False


async def get_best_route(
    config: dict,
    chain_id: int,
    pair: dict,
    from_amount_raw: int,
    direction: str = "src_to_rh",
) -> Optional[dict]:
    """
    Find best bridge route for a token pair.
    Returns route dict with tier, tool, net_received_usd, etc.
    Returns None if rate limited or no routes found.
    """
    if is_rate_limited_for(config):
        return None

    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]
    allowed_bridges: list[str] = config.get("allowed_bridges", [])

    if direction == "src_to_rh":
        from_chain, to_chain = chain_id, robinhood_chain_id
        from_token, to_token = pair["address_src"], pair["address_rh"]
    else:
        from_chain, to_chain = robinhood_chain_id, chain_id
        from_token, to_token = pair["address_rh"], pair["address_src"]

    payload = {
        "fromChainId": from_chain,
        "toChainId": to_chain,
        "fromTokenAddress": from_token,
        "toTokenAddress": to_token,
        "fromAmount": str(from_amount_raw),
        "options": {"slippage": 0.005, "order": "FASTEST", "maxPriceImpact": 0.1},
    }

    data = await lifi_post(config, "/advanced/routes", payload, timeout=20)
    if not data:
        return None

    routes = []
    for route in data.get("routes", []):
        steps = route.get("steps", [])
        tool = steps[0].get("tool", "") if steps else ""

        if not _is_allowed_bridge(tool, allowed_bridges):
            continue

        tier, display = _classify_tool(tool)
        reported_duration = route.get("executionDuration", 99999)

        if tier == "slow":
            duration = 999999
        elif tier == "instant":
            duration = min(reported_duration, INSTANT_MAX_SEC)
        else:
            duration = reported_duration if reported_duration < 99999 else MINUTES_MAX_SEC

        to_usd = float(route.get("toAmountUSD", 0) or 0)
        from_usd = float(route.get("fromAmountUSD", 0) or 0)
        gas_usd = float(route.get("gasCostUSD", 0) or 0)
        fee_usd = sum(
            float(f.get("amountUSD", 0) or 0)
            for step in steps
            for f in step.get("estimate", {}).get("feeCosts", [])
        )

        routes.append({
            "source": "lifi",
            "tool": tool,
            "tool_display": display,
            "tier": tier,
            "from_amount_usd": from_usd,
            "to_amount_usd": to_usd,
            "gas_cost_usd": gas_usd,
            "bridge_fee_usd": fee_usd,
            "net_received_usd": to_usd - gas_usd - fee_usd,
            "execution_duration_sec": duration,
            "category": "slow" if tier == "slow" else "instant",
            "is_canonical_slow": tier == "slow",
            "fetched_at": __import__("time").time(),
            "raw_route": route,
        })

    if not routes:
        return None

    instant = sorted([r for r in routes if r["tier"] == "instant"],
                     key=lambda x: x["net_received_usd"], reverse=True)
    minutes = sorted([r for r in routes if r["tier"] == "minutes"],
                     key=lambda x: x["net_received_usd"], reverse=True)
    slow = sorted([r for r in routes if r["tier"] == "slow"],
                  key=lambda x: x["net_received_usd"], reverse=True)

    if instant:
        best = instant[0]
        log.debug(f"[bridge_router] [FAST] Instant route for {pair.get('symbol')}: "
                  f"{best['tool_display']} | net={best['net_received_usd']:.2f} | ~{best['execution_duration_sec']}s")
        return best
    if minutes:
        best = minutes[0]
        best["requires_minutes_threshold"] = True
        log.debug(f"[bridge_router] [TIME] Minutes route for {pair.get('symbol')}: "
                  f"{best['tool_display']} | net={best['net_received_usd']:.2f}")
        return best
    if slow:
        best = slow[0]
        log.debug(f"[bridge_router] [SLOW] Canonical route for {pair.get('symbol')}: "
                  f"{best['tool_display']}")
        return best

    return None

