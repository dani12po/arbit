"""
fee_calculator.py -- Compute net profit for an arbitrage opportunity.

Includes sanity checks to reject quotes with impossible spreads
(e.g. from mismatched token prices across chains).
"""

from logger import get_logger

log = get_logger(__name__)

# Maximum realistic spread for any legitimate arbitrage
# Anything above this is almost certainly a bad/mismatched quote
MAX_REALISTIC_SPREAD_PCT = 50.0   # 50% max — even 5% would be exceptional
MAX_REALISTIC_NET_PROFIT = 500.0  # $500 max — way above what $2 modal can earn


def calculate_net_profit(
    config: dict,
    chain_id: int,
    symbol: str,
    quote_src_to_rh: dict,
    trade_size_usd: float,
) -> dict:
    """
    Calculate net profit for a cross-chain trade.
    Returns dict with 'meets_threshold': False if quote looks invalid.
    """
    ETHEREUM_CHAIN_ID = 1

    if chain_id == ETHEREUM_CHAIN_ID:
        min_profit = config.get("min_profit_threshold_usd_via_ethereum", 0.50)
        threshold_reason = "ethereum_gas"
    elif quote_src_to_rh.get("requires_minutes_threshold") or \
            quote_src_to_rh.get("tier") == "minutes":
        min_profit = config.get("min_profit_threshold_usd_bridge_minutes", 0.10)
        threshold_reason = "minutes_bridge"
    else:
        min_profit = config.get("min_profit_threshold_usd", 0.05)
        threshold_reason = "instant_bridge"

    from_usd: float = float(quote_src_to_rh.get("from_amount_usd") or 0.0)
    to_usd: float   = float(quote_src_to_rh.get("to_amount_usd")   or 0.0)
    gas_usd: float  = float(quote_src_to_rh.get("gas_cost_usd")    or 0.0)
    bridge_fee_usd  = float(quote_src_to_rh.get("bridge_fee_usd")  or 0.0)

    # ── Sanity checks ────────────────────────────────────────────────────
    if from_usd <= 0:
        log.debug(f"[fee_calc] {symbol} chain {chain_id}: from_amount_usd=0, skip")
        return _zero_result(chain_id, symbol, trade_size_usd, min_profit, threshold_reason,
                            quote_src_to_rh, reason="zero_from_amount")

    if to_usd > from_usd * (1 + MAX_REALISTIC_SPREAD_PCT / 100):
        log.debug(
            f"[fee_calc] {symbol} chain {chain_id}: "
            f"Spread too large ({to_usd:.2f}/{from_usd:.2f}) — "
            f"likely mismatched token prices. Skip."
        )
        return _zero_result(chain_id, symbol, trade_size_usd, min_profit, threshold_reason,
                            quote_src_to_rh, reason="unrealistic_spread")

    if from_usd > 10_000 or to_usd > 10_000:
        log.debug(f"[fee_calc] {symbol} chain {chain_id}: amount too large (${from_usd:.0f}), skip")
        return _zero_result(chain_id, symbol, trade_size_usd, min_profit, threshold_reason,
                            quote_src_to_rh, reason="amount_too_large")

    # Validasi tambahan: to_amount tidak boleh >> trade_size_usd
    # (tanda price oracle artifact dari pool illiquid)
    # Contoh: trade $4, to_amount $4.50 wajar; to_amount $8 tidak wajar
    if to_usd > trade_size_usd * 1.6:
        log.debug(
            f"[fee_calc] {symbol} chain {chain_id}: "
            f"to_usd ${to_usd:.2f} >> trade_size ${trade_size_usd:.2f} — "
            f"likely illiquid pool price artifact. Skip."
        )
        return _zero_result(chain_id, symbol, trade_size_usd, min_profit, threshold_reason,
                            quote_src_to_rh, reason="price_artifact")

    # ── Calculate ────────────────────────────────────────────────────────
    gross_profit   = to_usd - from_usd
    slippage_buffer = from_usd * (config.get("max_slippage_pct", 0.3) / 100.0)
    net_profit     = gross_profit - gas_usd - bridge_fee_usd - slippage_buffer
    spread_pct     = (gross_profit / from_usd * 100) if from_usd > 0 else 0.0

    # 4. Final sanity: net profit cannot exceed hard cap
    if net_profit > MAX_REALISTIC_NET_PROFIT:
        log.debug(f"[fee_calc] {symbol}: net=${net_profit:.2f} exceeds cap, skip")
        return _zero_result(chain_id, symbol, trade_size_usd, min_profit, threshold_reason,
                            quote_src_to_rh, reason="profit_cap_exceeded")

    meets_threshold = net_profit >= min_profit
    tier = quote_src_to_rh.get("tier", "instant")
    tool_display = quote_src_to_rh.get("tool_display", quote_src_to_rh.get("tool", "?"))

    result = {
        "chain_id": chain_id,
        "symbol": symbol,
        "trade_size_usd": trade_size_usd,
        "from_amount_usd": from_usd,
        "to_amount_usd": to_usd,
        "gross_profit_usd": round(gross_profit, 4),
        "gas_cost_usd": round(gas_usd, 4),
        "bridge_fee_usd": round(bridge_fee_usd, 4),
        "slippage_buffer_usd": round(slippage_buffer, 4),
        "net_profit_usd": round(net_profit, 4),
        "spread_pct": round(spread_pct, 4),
        "bridge_tier": tier,
        "bridge_tool_display": tool_display,
        "min_profit_threshold_usd": min_profit,
        "threshold_reason": threshold_reason,
        "meets_threshold": meets_threshold,
        "sanity": "ok",
    }

    tier_tag = {"instant": "[FAST]", "minutes": "[TIME]", "slow": "[SLOW]"}.get(tier, "")
    if meets_threshold:
        log.info(
            f"[fee_calc] HIT {symbol} chain {chain_id}->RH {tier_tag}{tool_display}: "
            f"net=+${net_profit:.3f}  spread={spread_pct:.2f}%  "
            f"(threshold=${min_profit})"
        )
    else:
        log.debug(
            f"[fee_calc] miss {symbol} chain {chain_id}: "
            f"net=${net_profit:.3f} < ${min_profit} [{threshold_reason}]"
        )
    return result


def _zero_result(chain_id, symbol, trade_size_usd, min_profit,
                 threshold_reason, quote, reason="") -> dict:
    """Return a result that will never meet threshold."""
    return {
        "chain_id": chain_id,
        "symbol": symbol,
        "trade_size_usd": trade_size_usd,
        "from_amount_usd": 0,
        "to_amount_usd": 0,
        "gross_profit_usd": 0,
        "gas_cost_usd": 0,
        "bridge_fee_usd": 0,
        "slippage_buffer_usd": 0,
        "net_profit_usd": 0,
        "spread_pct": 0,
        "bridge_tier": quote.get("tier", "?"),
        "bridge_tool_display": quote.get("tool_display", "?"),
        "min_profit_threshold_usd": min_profit,
        "threshold_reason": threshold_reason,
        "meets_threshold": False,
        "sanity": reason,
    }
