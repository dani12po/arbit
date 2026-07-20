"""
dex_scanner.py -- Single-chain DEX arbitrage scanner.

Dua mode scan:
  [A] RPC mode (DEFAULT, direkomendasikan):
      Quote langsung dari Uniswap V3 QuoterV2 via RPC.
      TANPA LI.FI — tidak ada 429, jauh lebih cepat.
      Token list dari token_cache.py (persistent JSON, LI.FI hanya dipanggil
      sekali setiap 7 hari untuk dapat contract address).

  [B] LI.FI mode (fallback, dipakai jika chain tidak punya QuoterV2):
      Pakai lifi_get('/quote') dengan throttle ketat (1 req per 1.6s).
      Hanya untuk chain yang tidak support Uniswap V3.

Strategi:
  ETH -> token (beli di fee tier A) -> ETH (jual di fee tier B)
  Kalau ada spread harga antar fee tier -> profit.
"""

import asyncio
import time
from decimal import Decimal
from typing import Optional

from logger import get_logger
from core.lifi_client import lifi_get, is_rate_limited_for
from core.price_fetcher import get_eth_price_usd, _usd_to_token_units
from core import onchain_quoter as oq
from core import rpc_pricer

log = get_logger(__name__)

# DEX RH Chain (untuk LI.FI mode fallback)
RH_DEXES = ["fly", "rialto", "lifiIntentsDex"]

# Chain yang punya Uniswap V3 QuoterV2 → pakai RPC mode
RPC_SUPPORTED_CHAINS = set(rpc_pricer.QUOTER_V2.keys())  # {1, 8453, 42161, 10, 534352, 4663, ...}

# Native ETH placeholder
NATIVE_ETH = "0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE"

# DEX tools untuk LI.FI fallback (chain yang tidak punya QuoterV2)
CHAIN_DEXES: dict[int, list[str]] = {
    4663: ["fly", "rialto"],
    8453: ["1inch", "odos"],
    42161: ["1inch", "odos"],
}


# ── LI.FI fallback (untuk chain tanpa QuoterV2) ───────────────────────────────

async def _quote_dex(
    config: dict,
    chain_id: int,
    token_in: str,
    token_out: str,
    amount_in_raw: int,
    dex_tool: str,
) -> Optional[dict]:
    """Quote swap on a specific DEX via LI.FI (fallback only)."""
    if is_rate_limited_for(config):
        return None

    data = await lifi_get(config, "/quote", params={
        "fromChain":      chain_id,
        "toChain":        chain_id,
        "fromToken":      token_in,
        "toToken":        token_out,
        "fromAmount":     str(amount_in_raw),
        "fromAddress":    "0x0000000000000000000000000000000000000001",
        "slippage":       0.005,
        "allowExchanges": dex_tool,
    }, timeout=10)

    if not data:
        return None

    est = data.get("estimate", {})
    amount_out = int(est.get("toAmount", 0) or 0)
    out_usd  = float(est.get("toAmountUSD", 0) or 0)
    in_usd   = float(est.get("fromAmountUSD", 0) or 0)
    gas_usd  = sum(float(g.get("amountUSD", 0) or 0) for g in est.get("gasCosts", []))
    fee_usd  = sum(float(f.get("amountUSD", 0) or 0) for f in est.get("feeCosts", []))

    if amount_out == 0:
        return None

    return {
        "dex":             dex_tool,
        "amount_out_raw":  amount_out,
        "amount_out_usd":  out_usd,
        "from_amount_usd": in_usd,
        "gas_usd":         gas_usd,
        "fee_usd":         fee_usd,
        "net_out_usd":     out_usd - gas_usd - fee_usd,
        "fetched_at":      time.time(),
        "source":          "lifi",
    }


async def _scan_chain_lifi(
    config: dict,
    chain_id: int,
    chain_name: str,
    dexes: list[str],
    token_list: list[dict],
    eth_price: float,
    min_profit: float,
    max_trade_usd: float,
) -> list[dict]:
    """Scan via LI.FI — serial agar tidak flood API."""
    opportunities: list[dict] = []
    sem = asyncio.Semaphore(1)  # serial

    async def scan_token(token: dict) -> Optional[dict]:
        async with sem:
            symbol    = token.get("symbol", "")
            token_addr = token.get("address_rh") or token.get("address", "")
            decimals  = token.get("decimals", 18)

            if not token_addr or not symbol or symbol.upper() in ("WETH", "ETH"):
                return None

            eth_in_raw = _usd_to_token_units(max_trade_usd, eth_price, 18)
            if eth_in_raw <= 0:
                return None

            buy_quotes = []
            for dex in dexes:
                q = await _quote_dex(config, chain_id, NATIVE_ETH, token_addr, eth_in_raw, dex)
                if q:
                    buy_quotes.append(q)
            if not buy_quotes:
                return None

            best_buy = max(buy_quotes, key=lambda q: q.get("amount_out_raw", 0))
            token_amount_raw = best_buy["amount_out_raw"]
            if token_amount_raw <= 0:
                return None

            sell_quotes = []
            for dex in dexes:
                q = await _quote_dex(config, chain_id, token_addr, NATIVE_ETH, token_amount_raw, dex)
                if q:
                    sell_quotes.append(q)
            if not sell_quotes:
                return None

            best_sell = max(sell_quotes, key=lambda q: q.get("net_out_usd", 0))
            cost      = max_trade_usd + best_buy.get("gas_usd", 0) + best_buy.get("fee_usd", 0)
            received  = best_sell.get("net_out_usd", 0)
            net_profit = received - cost
            spread_pct = (net_profit / max_trade_usd * 100) if max_trade_usd > 0 else 0

            if net_profit < min_profit:
                return None

            log.info(
                f"[dex_scanner] HIT {symbol}@{chain_name} (lifi): "
                f"beli@{best_buy['dex']} jual@{best_sell['dex']} "
                f"spread={spread_pct:.3f}% net=+${net_profit:.5f}"
            )
            return {
                "type":             "single_chain",
                "chain_id":         chain_id,
                "chain_name":       chain_name,
                "symbol":           symbol,
                "token_address":    token_addr,
                "decimals":         decimals,
                "buy_dex":          best_buy["dex"],
                "sell_dex":         best_sell["dex"],
                "buy_quote":        best_buy,
                "sell_quote":       best_sell,
                "eth_in_raw":       eth_in_raw,
                "eth_in_usd":       max_trade_usd,
                "token_amount_raw": token_amount_raw,
                "eth_out_usd":      received,
                "spread_pct":       round(spread_pct, 4),
                "net_profit_usd":   round(net_profit, 6),
                "estimated_profit_usd": round(net_profit, 6),
                "total_gas_usd":    best_buy.get("gas_usd", 0) + best_sell.get("gas_usd", 0),
                "total_fee_usd":    best_buy.get("fee_usd", 0) + best_sell.get("fee_usd", 0),
                "trade_size_usd":   max_trade_usd,
                "fetched_at":       time.time(),
                "source":           "lifi",
            }

    results = await asyncio.gather(*[scan_token(t) for t in token_list], return_exceptions=True)
    for r in results:
        if isinstance(r, Exception):
            log.debug(f"[dex_scanner] lifi scan error: {r}")
            continue
        if r is not None:
            opportunities.append(r)
    return opportunities


# ── Main scan entry point ────────────────────────────────────────────────────

async def scan_single_chain_arb(
    config: dict,
    w3,
    token_list: list[dict],
    wallet=None,
) -> list[dict]:
    """
    Scan ETH->token->ETH round-trip.

    Routing otomatis per chain:
      - Chain punya QuoterV2 → RPC mode (cepat, tanpa rate limit LI.FI)
      - Chain tidak punya QuoterV2 → LI.FI fallback (serial, throttled)

    token_list: dari token_cache.get_rh_token_list() atau format lama.
    """
    eth_price = get_eth_price_usd()
    if eth_price <= 0:
        return []

    min_profit: float = config.get("min_profit_threshold_single_chain_usd", 0.005)
    max_trade_usd: float = config.get("max_trade_size_usd", 8)
    rh_chain_id: int = config["robinhood_chain"]["chain_id"]
    extra_chains: list[int] = config.get("single_chain_extra_chains", [])
    max_tokens: int = config.get("single_chain_max_tokens", 30)

    chain_names = {
        4663:  "Robinhood",
        8453:  "Base",
        42161: "Arbitrum",
        1:     "Ethereum",
        10:    "Optimism",
        534352:"Scroll",
    }

    # ── Robinhood Chain ───────────────────────────────────────────────────
    rh_opps: list[dict] = []

    if rh_chain_id in RPC_SUPPORTED_CHAINS and w3 is not None:
        # RPC mode untuk RH Chain
        rh_token_data = []
        for t in token_list[:max_tokens]:
            sym  = t.get("symbol", "")
            addr = t.get("address_rh") or t.get("address", "")
            dec  = t.get("decimals", 18)
            if addr and sym and sym.upper() not in ("ETH", "WETH"):
                rh_token_data.append({"symbol": sym, "address": addr, "decimals": dec})

        if rh_token_data:
            log.info(
                f"[dex_scanner] RPC scan RH Chain: {len(rh_token_data)} token "
                f"via UniV3 QuoterV2"
            )
            rh_opps = await rpc_pricer.scan_arb_rpc(
                w3, rh_chain_id, chain_names.get(rh_chain_id, "Robinhood"),
                rh_token_data, eth_price, max_trade_usd, min_profit,
            )
    else:
        # LI.FI fallback untuk RH Chain (jika QuoterV2 tidak ada)
        if not is_rate_limited_for(config):
            rh_dexes = CHAIN_DEXES.get(rh_chain_id, ["fly", "rialto"])
            rh_opps = await _scan_chain_lifi(
                config, rh_chain_id, chain_names.get(rh_chain_id, "Robinhood"),
                rh_dexes, token_list[:max_tokens], eth_price, min_profit, max_trade_usd,
            )

    # ── Extra chains (Base, Arbitrum, dll) ───────────────────────────────
    extra_opps: list[dict] = []

    # Jalankan semua extra chain PARALLEL (bukan sequential)
    # Masing-masing chain punya RPC sendiri → tidak ada bottleneck serial
    async def scan_extra_chain(cid: int) -> list[dict]:
        if cid == rh_chain_id:
            return []
        chain_name = chain_names.get(cid, str(cid))

        if cid in RPC_SUPPORTED_CHAINS and wallet is not None:
            w3_extra = wallet.get_web3(cid)
            if not w3_extra:
                log.debug(f"[dex_scanner] No RPC for chain {cid}, skip.")
                return []

            from core.token_cache import get_cached_tokens
            cached_toks = get_cached_tokens(cid)
            toks = [
                {"symbol": t["symbol"], "address": t["address"], "decimals": t["decimals"]}
                for t in cached_toks
                if t.get("symbol", "").upper() not in ("ETH", "WETH")
            ][:max_tokens]

            if not toks:
                return []

            log.info(f"[dex_scanner] RPC scan {chain_name}: {len(toks)} token")
            return await rpc_pricer.scan_arb_rpc(
                w3_extra, cid, chain_name,
                toks, eth_price, max_trade_usd, min_profit,
            )
        else:
            if is_rate_limited_for(config):
                log.debug(f"[dex_scanner] Rate limit — skip LI.FI fallback chain {cid}")
                return []

            from core.token_cache import get_cached_tokens
            cached_toks = get_cached_tokens(cid)
            if not cached_toks:
                return []

            toks = [
                {"symbol": t["symbol"], "address": t["address"], "decimals": t["decimals"]}
                for t in cached_toks[:max_tokens]
            ]
            dexes = CHAIN_DEXES.get(cid, ["1inch"])
            return await _scan_chain_lifi(
                config, cid, chain_name, dexes, toks,
                eth_price, min_profit, max_trade_usd,
            )

    # Scan semua extra chains parallel
    extra_chains_filtered = [c for c in extra_chains if c != rh_chain_id]
    if extra_chains_filtered:
        extra_results = await asyncio.gather(
            *[scan_extra_chain(cid) for cid in extra_chains_filtered],
            return_exceptions=True,
        )
        for r in extra_results:
            if isinstance(r, Exception):
                log.debug(f"[dex_scanner] Extra chain scan error: {r}")
                continue
            extra_opps.extend(r)

    # ── Cross-chain RPC scan ──────────────────────────────────────────────
    # Cek harga token yang sama di dua chain berbeda via RPC.
    # Kalau ada selisih > bridge cost → cross-chain arb opportunity.
    cc_rpc_opps: list[dict] = []
    enable_cc_rpc = config.get("enable_cross_chain_rpc", True)
    if enable_cc_rpc and wallet is not None:
        try:
            cc_rpc_opps = await rpc_pricer.scan_cross_chain_arb_rpc(
                wallet=wallet,
                config=config,
                eth_price_usd=eth_price,
                trade_size_usd=max_trade_usd,
                min_profit_usd=config.get("min_profit_threshold_usd", 0.03),
                max_pairs=config.get("cross_chain_rpc_max_pairs", 60),
            )
        except Exception as e:
            log.debug(f"[dex_scanner] Cross-chain RPC scan error: {e}")

    # ── Gabungkan dan sort ────────────────────────────────────────────────
    all_opps = rh_opps + extra_opps + cc_rpc_opps
    all_opps.sort(key=lambda x: x["net_profit_usd"], reverse=True)

    sc_count = len(rh_opps) + len(extra_opps)
    cc_count = len(cc_rpc_opps)
    if all_opps:
        top = all_opps[0]
        log.info(
            f"[dex_scanner] {len(all_opps)} peluang "
            f"(single-chain: {sc_count}, cross-chain RPC: {cc_count}). "
            f"Best: {top['symbol']}@{top.get('chain_name','')} "
            f"+${top['net_profit_usd']:.5f} [{top.get('source','?')}]"
        )
    else:
        log.info(
            f"[dex_scanner] Tidak ada peluang "
            f"(single: {sc_count}, cross-chain: {cc_count})"
        )

    return all_opps
