"""
rpc_pricer.py -- Harga token real-time via RPC on-chain, TANPA LI.FI.

Dua mode scan:

  [A] Single-chain scan (scan_arb_rpc):
      ETH -> token -> ETH di chain yang sama.
      Profit dari spread harga antar fee-tier Uniswap V3.

  [B] Cross-chain price comparison (scan_cross_chain_arb_rpc):
      Cek harga token yang SAMA di dua chain berbeda via RPC.
      Kalau harga di chain A < harga di chain B lebih dari bridge cost
      → beli di chain A, bridge ke chain B, jual → profit.

      Setiap chain di-query secara parallel via RPC masing-masing.
      Tidak ada LI.FI /quote sama sekali untuk pricing.
      LI.FI hanya dipakai untuk eksekusi bridge (bukan pricing).

Rate: RPC call jauh lebih cepat dan tidak ada rate limit ketat.
Cache harga: valid 15 detik (RAM only, bukan dari file LI.FI).
"""

import asyncio
import time
from decimal import Decimal
from typing import Optional

from web3 import Web3

from logger import get_logger

log = get_logger(__name__)

# ── Konfigurasi chain ─────────────────────────────────────────────────────────

# Uniswap V3 QuoterV2 (resmi Uniswap Labs)
QUOTER_V2: dict[int, str] = {
    1:     "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
    8453:  "0x3d4e44Eb1374240CE5F1B871ab261CD16335B76a",
    42161: "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
    10:    "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
    534352: "0x03a520b32C04BF3bEEf7BEb72E919cf822Ed34f1",  # Scroll
    4663:  "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",  # Robinhood Chain (Orbit L2)
}

# WETH per chain (token referensi harga — semua dihitung dalam WETH dulu lalu ke USD)
WETH: dict[int, str] = {
    1:     "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
    8453:  "0x4200000000000000000000000000000000000006",
    42161: "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",
    10:    "0x4200000000000000000000000000000000000006",
    534352: "0x5300000000000000000000000000000000000004",
    4663:  "0x0Bd7D308f8E1639FAb988df18A8011f41EAcAD73",  # WETH Robinhood Chain
}

# Fee tier Uniswap V3 yang di-scan (terurut dari paling umum ke jarang)
# Stop saat ketemu tier pertama yang punya pool — tidak perlu scan semua 4 tier
# kecuali untuk cross-chain comparison yang butuh harga paling akurat
FEE_TIERS       = [500, 3000, 100, 10000]   # semua tier — untuk pricing akurat
FEE_TIERS_FAST  = [500, 3000]               # hanya 2 tier paling umum — untuk single-chain scan cepat

# Ukuran quote untuk estimasi harga
PRICE_QUOTE_ETH = 0.001   # dalam ETH

# TTL cache harga: diperpanjang ke 30 detik agar siklus berikutnya tidak re-query
# semua token. Spread single-chain di UniV3 biasanya stabil kecuali ada event besar.
PRICE_TTL_SEC = 30.0

# ── Price cache in-memory ─────────────────────────────────────────────────────
# Key: "chain_id:token_address_lower"
# Value: {"price_usd": float, "updated_at": float, "source": str}
_price_cache: dict[str, dict] = {}

# ── ABI minimal ──────────────────────────────────────────────────────────────

_QUOTER_ABI = [{
    "inputs": [{"components": [
        {"name": "tokenIn",          "type": "address"},
        {"name": "tokenOut",         "type": "address"},
        {"name": "amountIn",         "type": "uint256"},
        {"name": "fee",              "type": "uint24"},
        {"name": "sqrtPriceLimitX96","type": "uint160"},
    ], "name": "params", "type": "tuple"}],
    "name": "quoteExactInputSingle",
    "outputs": [
        {"name": "amountOut",                 "type": "uint256"},
        {"name": "sqrtPriceX96After",         "type": "uint160"},
        {"name": "initializedTicksCrossed",   "type": "uint32"},
        {"name": "gasEstimate",               "type": "uint256"},
    ],
    "stateMutability": "nonpayable",
    "type": "function",
}]

# ERC-20 decimals (untuk normalize)
_ERC20_DECIMALS_ABI = [{
    "name": "decimals", "type": "function",
    "inputs": [], "outputs": [{"name": "", "type": "uint8"}],
    "stateMutability": "view",
}]

# Uniswap V2 style router (getAmountsOut) — sebagai fallback kalau V3 tidak ada
_UNIV2_ROUTER_ABI = [{
    "name": "getAmountsOut",
    "type": "function",
    "inputs": [
        {"name": "amountIn",  "type": "uint256"},
        {"name": "path",      "type": "address[]"},
    ],
    "outputs": [{"name": "amounts", "type": "uint256[]"}],
    "stateMutability": "view",
}]

# Kontrak cache per chain
_quoter_contracts: dict[int, object] = {}


# ── Helpers ──────────────────────────────────────────────────────────────────

def _get_quoter(w3: Web3, chain_id: int):
    """Lazy-init QuoterV2 contract."""
    if chain_id not in _quoter_contracts:
        addr = QUOTER_V2.get(chain_id)
        if not addr:
            return None
        _quoter_contracts[chain_id] = w3.eth.contract(
            address=Web3.to_checksum_address(addr),
            abi=_QUOTER_ABI,
        )
    return _quoter_contracts[chain_id]


def _cache_key(chain_id: int, token_address: str) -> str:
    return f"{chain_id}:{token_address.lower()}"


def get_cached_price(chain_id: int, token_address: str) -> Optional[float]:
    """Return cached price if still fresh, else None."""
    key = _cache_key(chain_id, token_address)
    entry = _price_cache.get(key)
    if entry and (time.time() - entry["updated_at"]) < PRICE_TTL_SEC:
        return entry["price_usd"]
    return None


def set_cached_price(chain_id: int, token_address: str, price_usd: float, source: str = "rpc") -> None:
    key = _cache_key(chain_id, token_address)
    _price_cache[key] = {
        "price_usd":  price_usd,
        "updated_at": time.time(),
        "source":     source,
    }


def get_all_cached_prices(chain_id: int) -> dict[str, float]:
    """Return semua harga yang valid (belum expired) untuk chain_id."""
    prefix = f"{chain_id}:"
    now = time.time()
    return {
        k[len(prefix):]: v["price_usd"]
        for k, v in _price_cache.items()
        if k.startswith(prefix) and (now - v["updated_at"]) < PRICE_TTL_SEC
    }


# ── Core quote via QuoterV2 ──────────────────────────────────────────────────

def _quote_v3_sync(
    w3: Web3,
    chain_id: int,
    token_in: str,
    token_out: str,
    amount_in: int,
    fee: int,
) -> Optional[tuple[int, int]]:
    """
    Panggil quoteExactInputSingle synchronously.
    Return (amountOut, initializedTicksCrossed) atau None jika pool tidak ada.
    initializedTicksCrossed == 0 berarti pool sangat illiquid (harga palsu).
    """
    try:
        q = _get_quoter(w3, chain_id)
        if q is None:
            return None
        r = q.functions.quoteExactInputSingle((
            Web3.to_checksum_address(token_in),
            Web3.to_checksum_address(token_out),
            amount_in, fee, 0,
        )).call()
        amount_out     = int(r[0])
        ticks_crossed  = int(r[2])  # initializedTicksCrossed
        if amount_out <= 0:
            return None
        return (amount_out, ticks_crossed)
    except Exception:
        return None


async def _quote_v3_best(
    w3: Web3,
    chain_id: int,
    token_in: str,
    token_out: str,
    amount_in: int,
    fast: bool = False,
    min_ticks: int = 1,   # minimum ticks crossed — 0 berarti pool kosong/illiquid
) -> Optional[tuple[int, int]]:
    """
    Cari amountOut terbaik lintas fee-tier.
    fast=True : FEE_TIERS_FAST (2 tier), stop saat ketemu yang ada pool.
    fast=False: semua 4 tier parallel, ambil yang terbaik.
    min_ticks : filter pool illiquid (initializedTicksCrossed < min_ticks diabaikan).
    Return (best_amount_out, best_fee_tier) atau None.
    """
    loop = asyncio.get_event_loop()
    tiers = FEE_TIERS_FAST if fast else FEE_TIERS

    if fast:
        for fee in tiers:
            res = await loop.run_in_executor(
                None, _quote_v3_sync, w3, chain_id, token_in, token_out, amount_in, fee
            )
            if res:
                amount_out, ticks = res
                if ticks >= min_ticks:
                    return (amount_out, fee)
        return None
    else:
        async def one_tier(fee: int) -> Optional[tuple[int, int]]:
            res = await loop.run_in_executor(
                None, _quote_v3_sync, w3, chain_id, token_in, token_out, amount_in, fee
            )
            if not res:
                return None
            amount_out, ticks = res
            if ticks < min_ticks:
                return None  # pool illiquid, abaikan
            return (amount_out, fee)

        results = await asyncio.gather(*[one_tier(f) for f in tiers], return_exceptions=True)
        valid = [r for r in results if r and not isinstance(r, Exception)]
        if not valid:
            return None
        return max(valid, key=lambda x: x[0])


# ── Price derivation ─────────────────────────────────────────────────────────

async def get_token_price_usd(
    w3: Web3,
    chain_id: int,
    token_address: str,
    token_decimals: int,
    eth_price_usd: float,
) -> Optional[float]:
    """
    Dapatkan harga token dalam USD via on-chain quote.

    Metode: Quote berapa WETH yang didapat dari menjual `PRICE_QUOTE_ETH` ETH
    untuk beli token ini, lalu kebalikkan untuk dapat harga token dalam ETH,
    lalu kalikan dengan eth_price_usd.

    Return harga USD per 1 token, atau None jika tidak ada pool.
    """
    # Cek cache dulu
    cached = get_cached_price(chain_id, token_address)
    if cached is not None:
        return cached

    if not w3 or chain_id not in QUOTER_V2:
        return None

    weth = WETH.get(chain_id)
    if not weth:
        return None

    # Amount in: PRICE_QUOTE_ETH dalam wei
    amount_in_wei = int(PRICE_QUOTE_ETH * 1e18)

    # Quote: WETH -> token
    result = await _quote_v3_best(w3, chain_id, weth, token_address, amount_in_wei)
    if not result:
        return None

    token_out, _ = result
    if token_out <= 0:
        return None

    # Harga: (ETH_in / token_out) * eth_price_usd
    # ETH_in = PRICE_QUOTE_ETH
    # token_out harus dinormalisasi ke 1 token unit
    token_out_normalized = token_out / (10 ** token_decimals)
    if token_out_normalized <= 0:
        return None

    price_usd = (PRICE_QUOTE_ETH / token_out_normalized) * eth_price_usd

    set_cached_price(chain_id, token_address, price_usd, "rpc_v3")
    return price_usd


async def get_swap_quote_rpc(
    w3: Web3,
    chain_id: int,
    token_in_address: str,
    token_in_decimals: int,
    token_out_address: str,
    token_out_decimals: int,
    amount_in_raw: int,
    eth_price_usd: float,
) -> Optional[dict]:
    """
    Dapatkan quote swap via QuoterV2 on-chain.

    Ini pengganti _quote_dex() dari dex_scanner — tapi via RPC, bukan LI.FI.

    Return dict: {
        amount_out_raw, amount_out_usd, from_amount_usd,
        fee_tier, gas_usd, net_out_usd, source
    }
    """
    if not w3 or chain_id not in QUOTER_V2:
        return None

    # Ganti native ETH placeholder ke WETH untuk quote
    NATIVE = "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
    weth = WETH.get(chain_id, "")

    actual_in  = weth if token_in_address.lower() == NATIVE else token_in_address
    actual_out = weth if token_out_address.lower() == NATIVE else token_out_address

    if not actual_in or not actual_out:
        return None
    if actual_in.lower() == actual_out.lower():
        return None

    result = await _quote_v3_best(w3, chain_id, actual_in, actual_out, amount_in_raw)
    if not result:
        return None

    amount_out_raw, fee_tier = result

    # Konversi ke USD
    in_is_eth  = token_in_address.lower() == NATIVE
    out_is_eth = token_out_address.lower() == NATIVE

    if in_is_eth:
        from_amount_usd = (amount_in_raw / 1e18) * eth_price_usd
    else:
        # Ambil harga token_in dari cache (harusnya sudah ada)
        p = get_cached_price(chain_id, token_in_address)
        from_amount_usd = (amount_in_raw / (10 ** token_in_decimals)) * p if p else 0

    if out_is_eth:
        amount_out_usd = (amount_out_raw / 1e18) * eth_price_usd
    else:
        p = get_cached_price(chain_id, token_out_address)
        amount_out_usd = (amount_out_raw / (10 ** token_out_decimals)) * p if p else 0

    # Gas estimate untuk L2: sangat murah (~$0.001 per swap)
    # L1 mainnet: lebih mahal (~$1–5)
    est_gas_usd = 0.005 if chain_id != 1 else 1.5

    return {
        "amount_out_raw":  amount_out_raw,
        "amount_out_usd":  amount_out_usd,
        "from_amount_usd": from_amount_usd,
        "fee_tier":        fee_tier,
        "gas_usd":         est_gas_usd,
        "fee_usd":         0.0,       # V3 fee sudah termasuk dalam spread
        "net_out_usd":     amount_out_usd - est_gas_usd,
        "source":          "rpc_v3",
        "dex":             f"UniV3_{fee_tier}",
    }


# ── Batch pricing ────────────────────────────────────────────────────────────

async def batch_price_tokens(
    w3: Web3,
    chain_id: int,
    tokens: list[dict],
    eth_price_usd: float,
    max_concurrent: int = 5,
) -> dict[str, float]:
    """
    Harga semua token secara parallel via RPC (dibatasi max_concurrent).
    Return dict: {token_address_lower: price_usd}

    Jauh lebih cepat dari LI.FI karena:
    - Tidak ada HTTP latency ke server eksternal
    - RPC local/Alchemy jauh lebih cepat
    - Tidak ada rate limit per-request
    """
    sem = asyncio.Semaphore(max_concurrent)

    async def price_one(tok: dict) -> tuple[str, Optional[float]]:
        addr = tok.get("address", "")
        dec  = tok.get("decimals", 18)
        if not addr:
            return addr, None
        async with sem:
            p = await get_token_price_usd(w3, chain_id, addr, dec, eth_price_usd)
            return addr.lower(), p

    tasks = [price_one(t) for t in tokens]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    prices: dict[str, float] = {}
    for r in results:
        if isinstance(r, Exception):
            continue
        addr, price = r
        if price and price > 0:
            prices[addr] = price

    log.info(
        f"[rpc_pricer] Batch price chain {chain_id}: "
        f"{len(prices)}/{len(tokens)} token berhasil di-price via RPC."
    )
    return prices


async def scan_arb_rpc(
    w3: Web3,
    chain_id: int,
    chain_name: str,
    tokens: list[dict],
    eth_price_usd: float,
    trade_size_usd: float,
    min_profit_usd: float,
) -> list[dict]:
    """
    Scan arbitrage ETH->token->ETH via RPC on-chain (Uniswap V3).

    Optimasi:
    - Pakai FEE_TIERS_FAST (2 tier) → 2x lebih cepat dari scan 4 tier
    - Semaphore 16 → lebih banyak concurrent RPC calls
    - Skip token yang sudah di-cache dalam PRICE_TTL_SEC terakhir
      (spread tidak berubah dalam 30 detik, tidak perlu re-query)
    - Untuk arb: kalau buy_fee == sell_fee, tidak ada spread antar tier
      → scan tier kedua untuk mencari spread
    """
    if not w3 or chain_id not in QUOTER_V2:
        log.debug(f"[rpc_pricer] chain {chain_id} tidak punya QuoterV2, skip.")
        return []

    weth = WETH.get(chain_id)
    if not weth:
        return []

    from decimal import Decimal as D
    eth_in_raw = int(D(str(trade_size_usd)) / D(str(eth_price_usd)) * D("1e18"))
    if eth_in_raw <= 0:
        return []

    est_gas_usd = 0.008 if chain_id != 1 else 3.0
    opportunities = []
    sem = asyncio.Semaphore(16)  # naikkan dari 8 → 16

    async def scan_one(tok: dict):
        addr = tok.get("address", "")
        sym  = tok.get("symbol", "")
        dec  = tok.get("decimals", 18)
        if not addr or not sym:
            return

        async with sem:
            # Leg 1: WETH -> token (fast mode: 2 tier, stop saat ketemu, min_ticks=1)
            buy = await _quote_v3_best(w3, chain_id, weth, addr, eth_in_raw, fast=True, min_ticks=1)
            if not buy:
                return
            token_out_raw, buy_fee = buy
            if token_out_raw <= 0:
                return

            # Leg 2: token -> WETH, scan tier berbeda untuk deteksi spread antar-tier
            sell_tiers = [f for f in FEE_TIERS if f != buy_fee] + [buy_fee]
            sell_best = None
            for sell_fee in sell_tiers[:3]:
                res = await asyncio.get_event_loop().run_in_executor(
                    None, _quote_v3_sync, w3, chain_id, addr, weth, token_out_raw, sell_fee
                )
                if res:
                    out, ticks = res
                    if ticks >= 1 and out > 0:  # filter illiquid
                        if sell_best is None or out > sell_best[0]:
                            sell_best = (out, sell_fee)

            if not sell_best:
                return
            eth_out_raw, sell_fee = sell_best

        eth_in_usd  = trade_size_usd
        eth_out_usd = (eth_out_raw / 1e18) * eth_price_usd
        net_profit  = eth_out_usd - eth_in_usd - est_gas_usd
        spread_pct  = (net_profit / trade_size_usd * 100) if trade_size_usd > 0 else 0

        if net_profit < min_profit_usd:
            return

        log.info(
            f"[rpc_pricer] HIT {sym}@{chain_name}: "
            f"buy fee={buy_fee} sell fee={sell_fee} "
            f"spread={spread_pct:.3f}% net=+${net_profit:.5f}"
        )

        opportunities.append({
            "type":             "single_chain",
            "chain_id":         chain_id,
            "chain_name":       chain_name,
            "symbol":           sym,
            "token_address":    addr,
            "decimals":         dec,
            "buy_dex":          f"UniV3_{buy_fee}",
            "sell_dex":         f"UniV3_{sell_fee}",
            "eth_in_raw":       eth_in_raw,
            "eth_in_usd":       eth_in_usd,
            "token_amount_raw": token_out_raw,
            "eth_out_raw":      eth_out_raw,
            "eth_out_usd":      eth_out_usd,
            "spread_pct":       round(spread_pct, 4),
            "net_profit_usd":   round(net_profit, 6),
            "estimated_profit_usd": round(net_profit, 6),
            "total_gas_usd":    est_gas_usd,
            "total_fee_usd":    0.0,
            "trade_size_usd":   trade_size_usd,
            "fetched_at":       time.time(),
            "source":           "rpc_v3",
        })

    await asyncio.gather(*[scan_one(t) for t in tokens], return_exceptions=True)
    opportunities.sort(key=lambda x: x["net_profit_usd"], reverse=True)
    return opportunities


# ── Cross-chain price comparison via RPC ─────────────────────────────────────

# Bridge cost estimasi per tier (USD) — dipakai untuk filter minimum spread
# Nilai ini konservatif: kalau spread > nilai ini, kemungkinan besar profitable
BRIDGE_COST_EST: dict[str, float] = {
    "instant": 0.30,   # Relay/Across: ~$0.10–0.50
    "minutes": 1.50,   # LayerZero/CCIP: ~$0.50–3.00
    "slow":    5.00,   # Canonical bridge: mahal
}

# Chain yang punya RPC dan QuoterV2 — eligible untuk cross-chain price check
# Format: {chain_id: chain_name}
CHAIN_NAMES: dict[int, str] = {
    1:      "Ethereum",
    10:     "Optimism",
    137:    "Polygon",
    8453:   "Base",
    42161:  "Arbitrum",
    534352: "Scroll",
    4663:   "Robinhood",
}


async def _price_token_on_chain(
    w3,
    chain_id: int,
    token_address: str,
    token_decimals: int,
    trade_size_usd: float,
    eth_price_usd: float,
) -> Optional[dict]:
    """
    Dapatkan harga token di satu chain dengan trade size penuh.

    Untuk chain yang punya QuoterV2: query langsung on-chain.
    Untuk chain tanpa QuoterV2 (misal RH Chain pakai Fly/Rialto):
      fallback ke price_ref dari token cache (harga saat LI.FI fetch).
      Ini sudah cukup untuk mendeteksi selisih harga antar chain.

    Return: {price_usd_per_token, token_out_raw, eth_in_raw, buy_fee, ...}
    atau None jika tidak bisa dapat harga sama sekali.
    """
    if not w3:
        return None

    # Cek cache dulu (PRICE_TTL_SEC)
    cached = get_cached_price(chain_id, token_address)
    if cached is not None and cached > 0:
        # Ambil source asli dari cache entry
        key = _cache_key(chain_id, token_address)
        cache_entry = _price_cache.get(key, {})
        original_source = cache_entry.get("source", "cache")
        eth_in_raw = int(trade_size_usd / eth_price_usd * 1e18)
        token_out_est = int(trade_size_usd / cached * (10 ** token_decimals))
        return {
            "chain_id":             chain_id,
            "token_address":        token_address,
            "token_decimals":       token_decimals,
            "eth_in_raw":           eth_in_raw,
            "token_out_raw":        token_out_est,
            "token_out_normalized": trade_size_usd / cached,
            "price_usd_per_token":  cached,
            "buy_fee":              0,
            "eth_in_usd":           trade_size_usd,
            # Kembalikan source ASLI agar filter di check_pair bisa bekerja benar
            "source":               original_source,
        }

    weth = WETH.get(chain_id)

    # Jalur A: QuoterV2 tersedia → query on-chain langsung
    if chain_id in QUOTER_V2 and weth:
        eth_in_raw = int(trade_size_usd / eth_price_usd * 1e18)
        if eth_in_raw <= 0:
            return None

        buy_result = await _quote_v3_best(w3, chain_id, weth, token_address, eth_in_raw, min_ticks=1)
        if buy_result:
            token_out_raw, buy_fee = buy_result
            if token_out_raw > 0:
                token_out_norm = token_out_raw / (10 ** token_decimals)
                price_usd = trade_size_usd / token_out_norm if token_out_norm > 0 else 0
                if price_usd > 0:
                    set_cached_price(chain_id, token_address, price_usd, "rpc_v3_trade")
                    return {
                        "chain_id":            chain_id,
                        "token_address":       token_address,
                        "token_decimals":      token_decimals,
                        "eth_in_raw":          eth_in_raw,
                        "token_out_raw":       token_out_raw,
                        "token_out_normalized": token_out_norm,
                        "price_usd_per_token": price_usd,
                        "buy_fee":             buy_fee,
                        "eth_in_usd":          trade_size_usd,
                        "source":              "rpc_v3",
                    }

    # Jalur B: Tidak ada QuoterV2 atau pool tidak ditemukan
    # Fallback ke price_ref dari token cache (harga saat LI.FI fetch token metadata)
    from core.token_cache import get_cached_tokens
    tokens = get_cached_tokens(chain_id)
    price_ref = None
    addr_lower = token_address.lower()
    for t in tokens:
        if t.get("address", "").lower() == addr_lower:
            price_ref = float(t.get("price_ref", 0) or 0)
            break

    if price_ref and price_ref > 0:
        eth_in_raw = int(trade_size_usd / eth_price_usd * 1e18)
        token_out_est = int(trade_size_usd / price_ref * (10 ** token_decimals))
        # Simpan ke cache agar siklus berikutnya lebih cepat
        set_cached_price(chain_id, token_address, price_ref, "price_ref")
        return {
            "chain_id":            chain_id,
            "token_address":       token_address,
            "token_decimals":      token_decimals,
            "eth_in_raw":          eth_in_raw,
            "token_out_raw":       token_out_est,
            "token_out_normalized": trade_size_usd / price_ref,
            "price_usd_per_token": price_ref,
            "buy_fee":             0,
            "eth_in_usd":          trade_size_usd,
            "source":              "price_ref",
        }

    return None


async def scan_cross_chain_arb_rpc(
    wallet,
    config: dict,
    eth_price_usd: float,
    trade_size_usd: float,
    min_profit_usd: float = 0.05,
    max_pairs: int = 50,
) -> list[dict]:
    """
    Cross-chain arbitrage scanner via RPC pricing.

    Strategi yang benar untuk RH Chain (tidak punya UniV3):
      - Bandingkan harga token di DUA chain yang KEDUANYA punya UniV3
        (Base, Arbitrum, Optimism, Ethereum)
      - Kalau ada spread → modal ETH dari RH Chain di-bridge ke chain murah,
        beli token, bridge token ke chain mahal, jual
      - Atau: beli token di chain murah, bridge token ke chain mahal, jual

    RH Chain hanya sebagai sumber modal (ETH), bukan sebagai chain pricing.
    """
    from core.token_cache import build_cross_chain_pairs, get_cached_chain_ids, get_bridge_targets

    rh_chain_id = config["robinhood_chain"]["chain_id"]

    # Chains yang eligible untuk PRICING: harus punya UniV3 + RPC
    # RH Chain dikeluarkan dari pricing karena tidak punya UniV3 pool
    pricing_chains = [
        cid for cid in get_cached_chain_ids()
        if cid != rh_chain_id
        and cid in QUOTER_V2
        and cid in WETH
    ]

    if len(pricing_chains) < 2:
        log.debug("[rpc_pricer] Tidak cukup chain untuk cross-chain price comparison")
        return []

    bridge_targets = get_bridge_targets(rh_chain_id)
    opportunities: list[dict] = []
    sem = asyncio.Semaphore(10)  # lebih banyak concurrent untuk mempercepat

    # Bandingkan harga di pasangan chain (bukan RH Chain)
    # Misalnya: Base vs Arbitrum, Base vs Optimism, Arbitrum vs Optimism
    PRIORITY_CHAIN_PAIRS = [
        (8453,  42161),  # Base vs Arbitrum — paling liquid, paling reliable, cepat
        # Ethereum dikeluarkan — public RPC sangat lambat, gas tinggi
        # Optimism dikeluarkan — pool sering kasih quote tidak wajar
    ]

    async def check_chain_pair(chain_a: int, chain_b: int, pair: dict) -> Optional[dict]:
        """
        Bandingkan harga token di chain_a vs chain_b.
        Kedua chain harus punya UniV3 pool.
        Modal dari RH Chain (ETH) — bukan dari chain_a/chain_b.
        """
        sym      = pair["symbol"]
        dec      = pair["decimals"]
        addr_a   = pair.get(f"address_{chain_a}", "")
        addr_b   = pair.get(f"address_{chain_b}", "")

        if not addr_a or not addr_b:
            return None

        w3_a = wallet.get_web3(chain_a)
        w3_b = wallet.get_web3(chain_b)
        if not w3_a or not w3_b:
            return None

        async with sem:
            p_a, p_b = await asyncio.gather(
                asyncio.wait_for(
                    _price_token_on_chain(w3_a, chain_a, addr_a, dec, trade_size_usd, eth_price_usd),
                    timeout=4.0,
                ),
                asyncio.wait_for(
                    _price_token_on_chain(w3_b, chain_b, addr_b, dec, trade_size_usd, eth_price_usd),
                    timeout=4.0,
                ),
                return_exceptions=True,
            )

        if isinstance(p_a, Exception) or not p_a:
            return None
        if isinstance(p_b, Exception) or not p_b:
            return None

        # Hanya pakai hasil dari RPC live, bukan price_ref
        src_a = p_a.get("source", "")
        src_b = p_b.get("source", "")
        if "rpc" not in src_a or "rpc" not in src_b:
            return None  # butuh harga live dari kedua chain

        price_a = p_a["price_usd_per_token"]
        price_b = p_b["price_usd_per_token"]

        if price_a <= 0 or price_b <= 0:
            return None

        spread_pct = (price_b - price_a) / price_a * 100

        # HARD LIMIT: spread > 5% antara dua chain mainstream = hampir pasti
        # pool illiquid / token berbeda kontrak / harga manipulasi
        # Spread arb realistis antar liquid chain: 0.05% - 3%
        if abs(spread_pct) > 5.0:
            log.debug(
                f"[rpc_pricer] {sym}: spread {spread_pct:+.1f}% > 10% "
                f"antara {CHAIN_NAMES.get(chain_a,str(chain_a))} dan "
                f"{CHAIN_NAMES.get(chain_b,str(chain_b))} — "
                f"kemungkinan pool illiquid atau token berbeda, skip"
            )
            return None

        if abs(spread_pct) < 0.1:
            return None  # spread terlalu kecil

        # Tentukan arah: beli di chain murah, jual di chain mahal
        if spread_pct > 0:
            buy_chain  = chain_a
            sell_chain = chain_b
            buy_addr   = addr_a
            sell_addr  = addr_b
            buy_price  = price_a
            sell_price = price_b
            p_buy      = p_a
        else:
            buy_chain  = chain_b
            sell_chain = chain_a
            buy_addr   = addr_b
            sell_addr  = addr_a
            buy_price  = price_b
            sell_price = price_a
            p_buy      = p_b

        token_amount = p_buy["token_out_normalized"]
        gross        = token_amount * abs(price_b - price_a)

        # Bridge cost estimasi
        both_in_bridge = buy_chain in bridge_targets and sell_chain in bridge_targets
        bridge_tier = "instant" if both_in_bridge else "minutes"
        bridge_cost = BRIDGE_COST_EST[bridge_tier]
        # 2 bridge: ETH RH→buy_chain, lalu token buy_chain→sell_chain
        # Atau 1 bridge kalau langsung buy di buy_chain dan sell di sell_chain
        # Estimasi: 2x bridge cost
        total_bridge = bridge_cost * 2
        gas_total    = 0.01 if buy_chain != 1 and sell_chain != 1 else 3.0
        total_cost   = total_bridge + gas_total

        net = gross - total_cost

        if net < min_profit_usd:
            return None

        chain_name_a = CHAIN_NAMES.get(chain_a, str(chain_a))
        chain_name_b = CHAIN_NAMES.get(chain_b, str(chain_b))
        log.info(
            f"[rpc_pricer] CROSS-CHAIN HIT {sym}: "
            f"{chain_name_a}=${price_a:.5f} vs {chain_name_b}=${price_b:.5f} "
            f"spread={spread_pct:+.3f}% gross=${gross:.4f} cost=${total_cost:.2f} "
            f"net=+${net:.4f}"
        )

        # Pair untuk executor — gabungkan address dari kedua chain
        exec_pair = {
            "symbol":       sym,
            "decimals":     dec,
            "address_buy":  buy_addr,
            "address_sell": sell_addr,
            # Untuk bridge executor via LI.FI
            "address_rh":   pair.get("address_rh", ""),
            "address_src":  buy_addr,
        }

        return {
            "type":             "cross_chain",
            "symbol":           sym,
            "decimals":         dec,
            "chain_id":         sell_chain,   # chain tujuan jual
            "chain_name":       chain_name_b if spread_pct > 0 else chain_name_a,
            "buy_chain_id":     buy_chain,
            "sell_chain_id":    sell_chain,
            "buy_chain_name":   CHAIN_NAMES.get(buy_chain, str(buy_chain)),
            "sell_chain_name":  CHAIN_NAMES.get(sell_chain, str(sell_chain)),
            "direction":        "chain_to_chain",
            "address_buy":      buy_addr,
            "address_sell":     sell_addr,
            "price_chain_a":    round(price_a, 8),
            "price_chain_b":    round(price_b, 8),
            "price_buy_usd":    round(buy_price, 8),
            "price_sell_usd":   round(sell_price, 8),
            "price_rh_usd":     round(buy_price, 8),   # compat dengan dashboard
            "price_src_usd":    round(sell_price, 8),
            "spread_pct":       round(spread_pct, 4),
            "token_amount":     token_amount,
            "gross_profit_usd": round(gross, 6),
            "bridge_cost_usd":  total_bridge,
            "gas_cost_usd":     gas_total,
            "net_profit_usd":   round(net, 6),
            "estimated_profit_usd": round(net, 6),
            "trade_size_usd":   trade_size_usd,
            "bridge_tier":      bridge_tier,
            "eth_in_raw":       p_buy.get("eth_in_raw", 0),
            "token_out_raw":    p_buy.get("token_out_raw", 0),
            "fetched_at":       time.time(),
            "source":           "rpc_cross_chain",
            "price_source_a":   src_a,
            "price_source_b":   src_b,
            "pair":             exec_pair,
        }

    # Build token pairs untuk setiap pasangan chain
    # Gunakan cross-chain token map dari token_cache
    from core.token_cache import get_cached_tokens

    all_tasks: list = []
    for chain_a, chain_b in PRIORITY_CHAIN_PAIRS:
        if chain_a not in pricing_chains or chain_b not in pricing_chains:
            continue

        toks_a = {t["address"].lower(): t for t in get_cached_tokens(chain_a)}
        toks_b = {t["address"].lower(): t for t in get_cached_tokens(chain_b)}

        # Match token by symbol+decimals
        sym_to_a: dict[str, dict] = {}
        for t in get_cached_tokens(chain_a):
            key = f"{t['symbol'].upper()}_{t['decimals']}"
            sym_to_a[key] = t

        matched = 0
        for t_b in get_cached_tokens(chain_b):
            key = f"{t_b['symbol'].upper()}_{t_b['decimals']}"
            t_a = sym_to_a.get(key)
            if not t_a:
                continue

            # Sanity check harga referensi
            p_ref_a = float(t_a.get("price_ref", 0) or 0)
            p_ref_b = float(t_b.get("price_ref", 0) or 0)
            if p_ref_a > 0 and p_ref_b > 0:
                ratio = max(p_ref_a, p_ref_b) / min(p_ref_a, p_ref_b)
                if ratio > 5.0:
                    continue  # price_ref terlalu beda — beda token

            pair = {
                "symbol":        t_b["symbol"],
                "decimals":      t_b["decimals"],
                f"address_{chain_a}": t_a["address"],
                f"address_{chain_b}": t_b["address"],
                "address_rh":    "",
            }
            all_tasks.append((chain_a, chain_b, pair))
            matched += 1
            # Kurangi dari 60/chain-pairs ke 20 agar scan lebih cepat
            if matched >= min(20, max_pairs // max(len(PRIORITY_CHAIN_PAIRS), 1)):
                break

    if not all_tasks:
        log.debug("[rpc_pricer] Tidak ada token pair untuk cross-chain comparison")
        return []

    log.info(
        f"[rpc_pricer] Cross-chain scan: {len(all_tasks)} pairs "
        f"di {len(PRIORITY_CHAIN_PAIRS)} chain-pairs via RPC..."
    )

    results = await asyncio.gather(
        *[check_chain_pair(ca, cb, p) for ca, cb, p in all_tasks],
        return_exceptions=True,
    )

    for r in results:
        if isinstance(r, Exception) or r is None:
            continue
        opportunities.append(r)

    opportunities.sort(key=lambda x: x["net_profit_usd"], reverse=True)

    if opportunities:
        top = opportunities[0]
        log.info(
            f"[rpc_pricer] {len(opportunities)} cross-chain peluang. "
            f"Best: {top['symbol']} {top.get('buy_chain_name','?')}→{top.get('sell_chain_name','?')} "
            f"spread={top['spread_pct']:+.3f}% net=+${top['net_profit_usd']:.4f}"
        )

    return opportunities
