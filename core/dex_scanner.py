"""
dex_scanner.py -- Single-chain DEX arbitrage on Robinhood Chain.
ETH adalah modal: ETH -> token murah di DEX A -> jual di DEX B -> ETH + profit.

DEX yang tersedia di Robinhood Chain (dari LI.FI /tools):
  - fly            : Uniswap fork utama
  - rialto         : Rialto DEX
  - lifiIntentsDex : Intent-based aggregator

Uses lifi_client for rate-limit-aware requests.
"""

import asyncio
import time
from decimal import Decimal
from typing import Optional

from logger import get_logger
from core.lifi_client import lifi_get, is_rate_limited_for
from core.price_fetcher import get_eth_price_usd, _usd_to_token_units
from core import onchain_quoter as oq

log = get_logger(__name__)

# DEX yang benar-benar ada di Robinhood Chain (dari LI.FI /tools API)
RH_DEXES = ["fly", "rialto", "lifiIntentsDex"]

# DEX per chain (dari LI.FI /tools). Chain dengan banyak DEX + likuiditas dalam
# punya peluang spread lebih besar daripada Robinhood Chain (cuma 3 DEX).
CHAIN_DEXES: dict[int, list[str]] = {
    4663: ["fly", "rialto", "lifiIntentsDex"],  # Robinhood Chain
    8453: ["1inch", "odos", "kyberswap", "sushiswap", "openocean",
           "fly", "dodo", "enso"],              # Base
    42161: ["1inch", "odos", "kyberswap", "sushiswap", "openocean",
            "fly", "dodo", "enso"],             # Arbitrum
}

# Native ETH placeholder — sama di semua chain EVM di LI.FI
NATIVE_ETH = "0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE"


async def _quote_dex(
    config: dict,
    chain_id: int,
    token_in: str,
    token_out: str,
    amount_in_raw: int,
    dex_tool: str,
) -> Optional[dict]:
    """Quote swap on a specific DEX via LI.FI."""
    if is_rate_limited_for(config):
        return None

    data = await lifi_get(config, "/quote", params={
        "fromChain":     chain_id,
        "toChain":       chain_id,
        "fromToken":     token_in,
        "toToken":       token_out,
        "fromAmount":    str(amount_in_raw),
        "fromAddress":   "0x0000000000000000000000000000000000000001",
        "slippage":      0.005,
        "allowExchanges": dex_tool,
    }, timeout=10)

    if not data:
        return None

    est = data.get("estimate", {})
    amount_out = int(est.get("toAmount", 0) or 0)
    out_usd = float(est.get("toAmountUSD", 0) or 0)
    in_usd = float(est.get("fromAmountUSD", 0) or 0)
    gas_usd = sum(float(g.get("amountUSD", 0) or 0) for g in est.get("gasCosts", []))
    fee_usd = sum(float(f.get("amountUSD", 0) or 0) for f in est.get("feeCosts", []))

    if amount_out == 0:
        return None

    return {
        "dex":            dex_tool,
        "amount_out_raw": amount_out,
        "amount_out_usd": out_usd,
        "from_amount_usd": in_usd,
        "gas_usd":        gas_usd,
        "fee_usd":        fee_usd,
        "net_out_usd":    out_usd - gas_usd - fee_usd,
        "fetched_at":     time.time(),
    }


async def _scan_chain(
    config: dict,
    chain_id: int,
    chain_name: str,
    dexes: list[str],
    token_list: list[dict],
    eth_price: float,
    min_profit: float,
    max_trade_usd: float,
) -> list[dict]:
    """Scan ETH->token->ETH round-trip across `dexes` on one chain."""
    opportunities: list[dict] = []
    sem = asyncio.Semaphore(3)

    async def scan_token(token: dict) -> Optional[dict]:
        async with sem:
            symbol = token.get("symbol", "")
            # token_list bisa pakai key 'address_rh' (RH) atau 'address' (generik)
            token_addr = token.get("address_rh") or token.get("address", "")
            decimals = token.get("decimals", 18)

            if not token_addr or not symbol or symbol.upper() in ("WETH", "ETH"):
                return None

            trade_usd = max_trade_usd
            eth_in_raw = _usd_to_token_units(trade_usd, eth_price, 18)
            if eth_in_raw <= 0:
                return None

            # Leg 1: ETH -> token, coba semua DEX di chain ini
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

            # Leg 2: token -> ETH, coba semua DEX
            sell_quotes = []
            for dex in dexes:
                q = await _quote_dex(config, chain_id, token_addr, NATIVE_ETH, token_amount_raw, dex)
                if q:
                    sell_quotes.append(q)
            if not sell_quotes:
                return None

            best_sell = max(sell_quotes, key=lambda q: q.get("net_out_usd", 0))

            cost = trade_usd + best_buy.get("gas_usd", 0) + best_buy.get("fee_usd", 0)
            received = best_sell.get("net_out_usd", 0)
            net_profit = received - cost

            if net_profit < min_profit:
                return None

            spread_pct = (net_profit / trade_usd * 100) if trade_usd > 0 else 0

            log.info(
                f"[dex_scanner] HIT {symbol}@{chain_name}: "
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
                "eth_in_usd":       trade_usd,
                "token_amount_raw": token_amount_raw,
                "eth_out_usd":      received,
                "spread_pct":       round(spread_pct, 4),
                "net_profit_usd":   round(net_profit, 6),
                "estimated_profit_usd": round(net_profit, 6),
                "total_gas_usd":    best_buy.get("gas_usd", 0) + best_sell.get("gas_usd", 0),
                "total_fee_usd":    best_buy.get("fee_usd", 0) + best_sell.get("fee_usd", 0),
                "trade_size_usd":   trade_usd,
                "fetched_at":       time.time(),
            }

    results = await asyncio.gather(
        *[scan_token(t) for t in token_list], return_exceptions=True
    )
    for r in results:
        if isinstance(r, Exception):
            log.debug(f"[dex_scanner] Error: {r}")
            continue
        if r is not None:
            opportunities.append(r)
    return opportunities


async def _scan_chain_onchain(
    wallet, chain_id: int, chain_name: str, eth_price: float,
    min_profit: float, max_trade_usd: float,
) -> list[dict]:
    """
    Scan ETH->token->ETH round-trip via Uniswap V3 QuoterV2 langsung on-chain.
    TANPA LI.FI — tidak ada rate limit 429. Gas diestimasi kasar (murah di L2).
    """
    if not oq.supported(chain_id):
        return []
    w3 = wallet.get_web3(chain_id)
    if not w3:
        log.debug(f"[dex_scanner] No RPC for chain {chain_id} — skip on-chain scan")
        return []

    weth = oq.WETH[chain_id]
    eth_in_raw = _usd_to_token_units(max_trade_usd, eth_price, 18)
    if eth_in_raw <= 0:
        return []

    # Estimasi gas round-trip di L2 (2 swap). Konservatif ~$0.03.
    est_gas_usd = 0.03
    opportunities: list[dict] = []

    async def scan_token(tok: dict) -> Optional[dict]:
        sym = tok["symbol"]
        addr = tok["address"]
        dec = tok["decimals"]

        # Leg 1: WETH -> token (cari tier terbaik)
        buy = await oq.quote_best(w3, chain_id, weth, addr, eth_in_raw)
        if not buy:
            return None
        token_amt, buy_fee = buy
        if token_amt <= 0:
            return None

        # Leg 2: token -> WETH (cari tier terbaik)
        sell = await oq.quote_best(w3, chain_id, addr, weth, token_amt)
        if not sell:
            return None
        weth_back, sell_fee = sell

        # P&L dalam USD (WETH masuk vs WETH keluar)
        eth_in_usd = eth_in_raw / 1e18 * eth_price
        eth_out_usd = weth_back / 1e18 * eth_price
        net_profit = eth_out_usd - eth_in_usd - est_gas_usd
        spread_pct = (net_profit / max_trade_usd * 100) if max_trade_usd > 0 else 0

        if net_profit < min_profit:
            return None

        log.info(
            f"[dex_scanner] HIT {sym}@{chain_name} (on-chain): "
            f"tier {buy_fee/10000}%->{sell_fee/10000}% "
            f"net=+${net_profit:.5f} spread={spread_pct:.3f}%"
        )
        return {
            "type": "single_chain", "chain_id": chain_id, "chain_name": chain_name,
            "symbol": sym, "token_address": addr, "decimals": dec,
            "buy_dex": f"UniV3 {buy_fee/10000}%", "sell_dex": f"UniV3 {sell_fee/10000}%",
            "eth_in_raw": eth_in_raw, "eth_in_usd": eth_in_usd,
            "token_amount_raw": token_amt, "eth_out_usd": eth_out_usd,
            "spread_pct": round(spread_pct, 4),
            "net_profit_usd": round(net_profit, 6),
            "estimated_profit_usd": round(net_profit, 6),
            "total_gas_usd": est_gas_usd, "total_fee_usd": 0.0,
            "trade_size_usd": max_trade_usd, "fetched_at": time.time(),
            "source": "onchain",
        }

    results = await asyncio.gather(
        *[scan_token(t) for t in oq.LIQUID_TOKENS.get(chain_id, [])],
        return_exceptions=True,
    )
    for r in results:
        if isinstance(r, Exception):
            log.debug(f"[dex_scanner] on-chain error: {r}")
            continue
        if r is not None:
            opportunities.append(r)
    return opportunities


async def scan_single_chain_arb(
    config: dict,
    w3,
    token_list: list[dict],
    wallet=None,
) -> list[dict]:
    """
    Scan ETH->token->ETH round-trip di Robinhood Chain DAN chain lain
    (Base, Arbitrum) yang punya banyak DEX + likuiditas dalam.

    Jika config['use_onchain_quotes'] aktif: quote langsung dari Uniswap V3
    on-chain (via RPC) — TANPA LI.FI, tanpa rate limit 429.

    `token_list` adalah token Robinhood Chain (dipakai apa adanya untuk RH).
    Returns list peluang gabungan, urut net_profit desc.
    """
    eth_price = get_eth_price_usd()
    if eth_price <= 0:
        return []

    min_profit: float = config.get("min_profit_threshold_single_chain_usd", 0.02)
    max_trade_usd: float = config.get("max_trade_size_usd", 8)

    # ── Jalur ON-CHAIN (tanpa LI.FI) ─────────────────────────────────────
    if config.get("use_onchain_quotes", False) and wallet is not None:
        chain_names = {8453: "Base", 42161: "Arbitrum", 1: "Ethereum"}
        onchain_chains: list[int] = config.get("onchain_scan_chains", [8453, 42161])
        per_chain = await asyncio.gather(*[
            _scan_chain_onchain(
                wallet, cid, chain_names.get(cid, str(cid)),
                eth_price, min_profit, max_trade_usd,
            ) for cid in onchain_chains
        ], return_exceptions=True)
        opportunities: list[dict] = []
        for r in per_chain:
            if isinstance(r, Exception):
                log.debug(f"[dex_scanner] on-chain chain error: {r}")
                continue
            opportunities.extend(r)
        opportunities.sort(key=lambda x: x["net_profit_usd"], reverse=True)
        if opportunities:
            top = opportunities[0]
            log.info(f"[dex_scanner] {len(opportunities)} on-chain opps. "
                     f"Best: {top['symbol']}@{top.get('chain_name','')} +${top['net_profit_usd']:.5f}")
        return opportunities

    # ── Jalur LI.FI (lama) ───────────────────────────────────────────────
    if is_rate_limited_for(config):
        log.debug("[dex_scanner] Skipping — rate limited")
        return []

    rh_chain_id: int = config["robinhood_chain"]["chain_id"]

    # Chain yang di-scan: Robinhood + yang diaktifkan di config (default Base+Arb)
    extra_chains: list[int] = config.get("single_chain_extra_chains", [8453, 42161])
    max_tokens_per_chain: int = config.get("single_chain_max_tokens", 20)

    chain_names = {4663: "Robinhood", 8453: "Base", 42161: "Arbitrum", 1: "Ethereum"}

    async def tokens_for(chain_id: int) -> list[dict]:
        if chain_id == rh_chain_id:
            return token_list[:max_tokens_per_chain]
        # Ambil token likuid dari LI.FI untuk chain lain
        from core.token_scanner import _fetch_lifi_tokens_for_chain
        toks = await _fetch_lifi_tokens_for_chain(config, chain_id)
        out = []
        for t in toks:
            addr = t.get("address", "")
            price = float(t.get("priceUSD", 0) or 0)
            if addr and t.get("symbol") and price > 0 and addr.lower() not in (
                "0x0000000000000000000000000000000000000000",
                "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            ):
                out.append({
                    "symbol": t["symbol"], "address": addr,
                    "decimals": int(t.get("decimals", 18)),
                })
            if len(out) >= max_tokens_per_chain:
                break
        return out

    scan_chain_ids = [rh_chain_id] + [c for c in extra_chains if c != rh_chain_id]

    async def scan_one(cid: int) -> list[dict]:
        dexes = CHAIN_DEXES.get(cid, RH_DEXES)
        toks = await tokens_for(cid)
        if not toks:
            return []
        return await _scan_chain(
            config, cid, chain_names.get(cid, str(cid)),
            dexes, toks, eth_price, min_profit, max_trade_usd,
        )

    per_chain = await asyncio.gather(
        *[scan_one(cid) for cid in scan_chain_ids], return_exceptions=True
    )

    opportunities: list[dict] = []
    for r in per_chain:
        if isinstance(r, Exception):
            log.debug(f"[dex_scanner] Chain scan error: {r}")
            continue
        opportunities.extend(r)

    opportunities.sort(key=lambda x: x["net_profit_usd"], reverse=True)
    if opportunities:
        log.info(f"[dex_scanner] {len(opportunities)} single-chain opps. "
                 f"Best: {opportunities[0]['symbol']}@{opportunities[0].get('chain_name','')} "
                 f"+${opportunities[0]['net_profit_usd']:.5f}")
    return opportunities

