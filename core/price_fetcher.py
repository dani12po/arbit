"""
price_fetcher.py -- Real-time price feed + on-chain swap quotes.

Two-layer approach:
  Layer 1 -- FAST (runs every cycle, <1s):
    ETH/USD spot price from CoinGecko + DeFiLlama as backup.
    Keeps a live price map updated in the background via asyncio task.

  Layer 2 -- DEEP (runs per candidate pair):
    LI.FI /quote for actual executable swap amounts including DEX routing,
    gas, and bridge fees for the real trade size.

Capital tracking:
  - Tracks ETH balance on Robinhood Chain in real USD using live ETH price.
  - Exposes get_eth_price_usd() and get_capital_usd() for capital-aware checks.
"""

import asyncio
import json
import time
from decimal import Decimal
from typing import Optional

import aiohttp

from logger import get_logger

log = get_logger(__name__)

# -- Live price state ---------------------------------------------------------
_eth_price_usd: float = 0.0          # updated by background task
_eth_price_updated_at: float = 0.0   # unix timestamp of last update
# Tidak perlu lock — float assignment di CPython adalah atomic

# Per-token price cache: symbol -> {price_usd, updated_at}
_spot_cache: dict[str, dict] = {}
_SPOT_TTL_SEC = 8  # stale after 8 seconds -- aggressive for real-time

_QUOTE_AMOUNT_USD = 100  # reference size for cross-chain quotes


# -- ETH price feed -----------------------------------------------------------

async def _fetch_eth_price_coingecko(session: aiohttp.ClientSession) -> Optional[float]:
    url = "https://api.coingecko.com/api/v3/simple/price"
    params = {"ids": "ethereum", "vs_currencies": "usd"}
    try:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=5)) as r:
            r.raise_for_status()
            data = await r.json()
            return float(data["ethereum"]["usd"])
    except Exception:
        return None


async def _fetch_eth_price_defillama(session: aiohttp.ClientSession) -> Optional[float]:
    """DeFiLlama as backup ETH price source."""
    url = "https://coins.llama.fi/prices/current/coingecko:ethereum"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as r:
            r.raise_for_status()
            data = await r.json()
            coins = data.get("coins", {})
            entry = coins.get("coingecko:ethereum", {})
            price = entry.get("price")
            return float(price) if price else None
    except Exception:
        return None


async def _fetch_eth_price_binance(session: aiohttp.ClientSession) -> Optional[float]:
    """Binance public ticker — tidak perlu API key, tidak kena rate limit LI.FI."""
    url = "https://api.binance.com/api/v3/ticker/price"
    try:
        async with session.get(
            url, params={"symbol": "ETHUSDT"}, timeout=aiohttp.ClientTimeout(total=5)
        ) as r:
            r.raise_for_status()
            data = await r.json()
            return float(data["price"])
    except Exception:
        return None


async def _fetch_eth_price_kraken(session: aiohttp.ClientSession) -> Optional[float]:
    """Kraken public ticker as additional fallback."""
    url = "https://api.kraken.com/0/public/Ticker"
    try:
        async with session.get(
            url, params={"pair": "ETHUSD"}, timeout=aiohttp.ClientTimeout(total=5)
        ) as r:
            r.raise_for_status()
            data = await r.json()
            result = data.get("result", {})
            # Key bisa XETHZUSD atau ETHUSD
            for key in result:
                if "ETH" in key.upper() and "USD" in key.upper():
                    return float(result[key]["c"][0])
    except Exception:
        return None
    return None


async def _fetch_eth_price_lifi(
    session, lifi_api_base: str
) -> Optional[float]:
    """LI.FI token price as tertiary backup."""
    import os as _os
    from core.lifi_client import lifi_get, is_rate_limited_for
    cfg = {"lifi_api_base": lifi_api_base, "lifi_api_key": _os.environ.get("LIFI_NEXLINK_API_KEY", _os.environ.get("LIFI_API_KEY", ""))}
    if is_rate_limited_for(cfg):
        return None
    data = await lifi_get(cfg, "/token", params={"chain": "ETH", "token": "ETH"}, timeout=5)
    if not data:
        return None
    price = data.get("priceUSD")
    return float(price) if price else None


def _fetch_eth_price_sync_fallback() -> Optional[float]:
    """
    Fallback sinkronus via urllib — dipakai kalau semua aiohttp source gagal.
    Tidak bergantung event loop atau aiohttp sama sekali.
    """
    import urllib.request as _req
    import ssl as _ssl
    urls = [
        ("Binance-sync",  "https://api.binance.com/api/v3/ticker/price?symbol=ETHUSDT",
         lambda d: float(d["price"])),
        ("Kraken-sync",   "https://api.kraken.com/0/public/Ticker?pair=ETHUSD",
         lambda d: float(list(d["result"].values())[0]["c"][0])),
    ]
    ctx = _ssl.create_default_context()
    for name, url, extract in urls:
        try:
            r = _req.urlopen(
                _req.Request(url, headers={"User-Agent": "Mozilla/5.0"}),
                timeout=6, context=ctx,
            )
            data = json.loads(r.read())
            price = extract(data)
            if price > 100:
                return price
        except Exception as e:
            log.debug(f"[price_fetcher] {name} sync fallback error: {e}")
    return None


async def refresh_eth_price(config: dict) -> float:
    """
    Fetch latest ETH/USD dari 4 source independen (tidak ada yang lewat LI.FI throttle).
    Urutan: Binance -> DeFiLlama -> CoinGecko -> Kraken -> LI.FI
    Update global _eth_price_usd.
    """
    global _eth_price_usd, _eth_price_updated_at
    lifi_api_base = config.get("lifi_api_base", "https://li.quest/v1")

    try:
        async with aiohttp.ClientSession() as session:
            # Jalankan semua source sekaligus dengan overall timeout 15 detik
            results = await asyncio.wait_for(
                asyncio.gather(
                    _fetch_eth_price_binance(session),
                    _fetch_eth_price_defillama(session),
                    _fetch_eth_price_coingecko(session),
                    _fetch_eth_price_kraken(session),
                    _fetch_eth_price_lifi(session, lifi_api_base),
                    return_exceptions=True,
                ),
                timeout=15.0,
            )
    except asyncio.TimeoutError:
        results = []
        log.debug("[price_fetcher] refresh_eth_price timeout — pakai stale price")

    sources = ["Binance", "DeFiLlama", "CoinGecko", "Kraken", "LI.FI"]
    price = None
    for src, r in zip(sources, results):
        if isinstance(r, Exception):
            log.debug(f"[price_fetcher] {src} exception: {type(r).__name__}: {r}")
            continue
        if isinstance(r, float) and r > 100:  # sanity check: ETH > $100
            price = r
            log.debug(f"[price_fetcher] ETH/USD = ${price:,.2f} (via {src})")
            break
        else:
            log.debug(f"[price_fetcher] {src} returned: {r!r}")

    if price:
        # Tulis langsung — float assignment di CPython adalah atomic, tidak butuh lock
        _eth_price_usd = price
        _eth_price_updated_at = time.time()
    else:
        # Fallback sinkronus via urllib — tidak bergantung aiohttp sama sekali
        price = _fetch_eth_price_sync_fallback()
        if price:
            _eth_price_usd = price
            _eth_price_updated_at = time.time()
            log.info(f"[price_fetcher] ETH/USD = ${price:,.2f} (via urllib fallback)")
        else:
            age = time.time() - _eth_price_updated_at
            if age > 30:
                log.warning(
                    f"[price_fetcher] All ETH price sources failed. "
                    f"Using stale price ${_eth_price_usd:,.2f} (age={age:.0f}s)"
                )

    return _eth_price_usd


def get_eth_price_usd() -> float:
    """Return the most recently fetched ETH/USD price."""
    return _eth_price_usd


def get_eth_price_age_sec() -> float:
    """How many seconds ago was ETH price last refreshed."""
    return time.time() - _eth_price_updated_at if _eth_price_updated_at else 9999.0


async def start_price_feed(config: dict) -> None:
    """
    Background coroutine: continuously refresh ETH price every N seconds.
    Run with asyncio.create_task() in main loop.
    Interval: maks 10 detik, tidak mengikuti scan_interval agar harga tidak stale.
    """
    interval = min(10, max(5, config.get("scan_interval_seconds", 5) // 6))
    log.info(f"[price_fetcher] Starting real-time ETH price feed (every {interval}s)")

    # Warm up immediately
    await refresh_eth_price(config)

    while True:
        await asyncio.sleep(interval)
        await refresh_eth_price(config)


# -- Capital awareness --------------------------------------------------------

def get_capital_usd(eth_balance_wei: int) -> float:
    """Convert ETH balance in wei to USD using live price."""
    if _eth_price_usd <= 0:
        return 0.0
    eth = eth_balance_wei / 1e18
    return eth * _eth_price_usd


def check_capital_sufficient(
    config: dict,
    eth_balance_wei: int,
    required_gas_usd: float,
) -> tuple[bool, str]:
    """
    Check whether wallet has enough ETH to cover:
      - The trade's estimated gas cost
      - The capital_reserve_eth buffer (kept untouched as safety margin)

    Returns (ok, reason_string).
    """
    if _eth_price_usd <= 0:
        return False, "ETH price not yet fetched -- cannot assess capital"

    eth_balance = eth_balance_wei / 1e18
    capital_usd = eth_balance * _eth_price_usd

    reserve_eth: float = config.get("capital_reserve_eth", 0.0003)
    reserve_usd = reserve_eth * _eth_price_usd

    min_eth_balance_usd: float = config.get("min_eth_balance_usd", 1.0)

    # Must keep reserve + at least min_eth_balance_usd worth after gas
    spendable_usd = capital_usd - reserve_usd
    after_gas_usd = spendable_usd - required_gas_usd

    if capital_usd < min_eth_balance_usd:
        return (
            False,
            f"Capital too low: ${capital_usd:.3f} < min ${min_eth_balance_usd:.2f}",
        )

    if after_gas_usd < reserve_usd:
        return (
            False,
            f"Insufficient after gas: spendable=${spendable_usd:.3f} "
            f"gas=${required_gas_usd:.3f} reserve=${reserve_usd:.3f}",
        )

    return True, f"ok (capital=${capital_usd:.3f}, after_gas=${after_gas_usd:.3f})"


# -- LI.FI deep quotes --------------------------------------------------------

def _usd_to_token_units(amount_usd: float, price_usd: float, decimals: int) -> int:
    """Convert a USD amount into raw token units (integer)."""
    if price_usd <= 0:
        return 0
    token_amount = Decimal(str(amount_usd)) / Decimal(str(price_usd))
    raw = int(token_amount * Decimal(10**decimals))
    return raw


async def _get_lifi_quote(
    session: aiohttp.ClientSession,
    lifi_api_base: str,
    from_chain_id: int,
    to_chain_id: int,
    from_token_address: str,
    to_token_address: str,
    from_amount_raw: int,
    from_address: str = "0x0000000000000000000000000000000000000001",
) -> Optional[dict]:
    """
    Call LI.FI /quote for an actual executable quote.
    Returns raw API response or None on failure.
    """
    url = f"{lifi_api_base}/quote"
    params = {
        "fromChain": from_chain_id,
        "toChain": to_chain_id,
        "fromToken": from_token_address,
        "toToken": to_token_address,
        "fromAmount": str(from_amount_raw),
        "fromAddress": from_address,
        "slippage": 0.003,  # tighter slippage for small capital
    }
    try:
        async with session.get(
            url, params=params, timeout=aiohttp.ClientTimeout(total=20)
        ) as resp:
            if resp.status == 422:
                return None
            resp.raise_for_status()
            return await resp.json()
    except asyncio.TimeoutError:
        log.debug(f"[price_fetcher] LI.FI quote timeout {from_chain_id}->{to_chain_id}")
        return None
    except Exception as e:
        log.debug(f"[price_fetcher] LI.FI quote error: {e}")
        return None


def _parse_lifi_quote(quote: dict) -> dict:
    """Extract key fields from a LI.FI quote response."""
    estimate = quote.get("estimate", {})

    from_amount_usd = float(estimate.get("fromAmountUSD", 0) or 0)
    to_amount_usd = float(estimate.get("toAmountUSD", 0) or 0)
    gas_costs = estimate.get("gasCosts", [])
    fee_costs = estimate.get("feeCosts", [])

    total_gas_usd = sum(float(g.get("amountUSD", 0) or 0) for g in gas_costs)
    total_fee_usd = sum(float(f.get("amountUSD", 0) or 0) for f in fee_costs)

    execution_duration = estimate.get("executionDuration", 0)

    step = quote.get("includedSteps", [{}])
    tool = step[0].get("tool", "") if step else quote.get("tool", "")

    return {
        "from_amount_usd": from_amount_usd,
        "to_amount_usd": to_amount_usd,
        "gas_cost_usd": total_gas_usd,
        "bridge_fee_usd": total_fee_usd,
        "net_received_usd": to_amount_usd - total_gas_usd - total_fee_usd,
        "execution_duration_sec": execution_duration,
        "route_tool": tool,
        "fetched_at": time.time(),       # <- timestamp for staleness checks
        "eth_price_at_fetch": _eth_price_usd,  # <- ETH price when quote was made
        "raw_quote": quote,
    }


async def fetch_prices_for_pairs(
    config: dict,
    chain_token_pairs: dict[int, list[dict]],
    direction: str = "src_to_rh",
) -> dict[str, dict]:
    """
    Fetch fresh LI.FI quotes for all token pairs.
    Returns: { "<chain_id>_<symbol>": parsed_quote_dict }

    Each quote is stamped with fetched_at so callers can detect staleness.
    """
    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]
    lifi_api_base: str = config["lifi_api_base"]

    quote_results: dict[str, dict] = {}

    async with aiohttp.ClientSession() as session:

        async def quote_pair(chain_id: int, pair: dict) -> tuple[str, Optional[dict]]:
            symbol = pair.get("symbol", "")
            key = f"{chain_id}_{symbol}"

            hint_price = pair.get("price_usd_src") or pair.get("price_usd_rh") or 1.0
            decimals = pair.get("decimals", 18)
            from_amount_raw = _usd_to_token_units(
                _QUOTE_AMOUNT_USD, float(hint_price), decimals
            )
            if from_amount_raw <= 0:
                return key, None

            if direction == "src_to_rh":
                q = await _get_lifi_quote(
                    session, lifi_api_base,
                    chain_id, robinhood_chain_id,
                    pair["address_src"], pair["address_rh"],
                    from_amount_raw,
                )
            else:
                q = await _get_lifi_quote(
                    session, lifi_api_base,
                    robinhood_chain_id, chain_id,
                    pair["address_rh"], pair["address_src"],
                    from_amount_raw,
                )

            if q is None:
                return key, None
            return key, _parse_lifi_quote(q)

        tasks = [
            quote_pair(chain_id, pair)
            for chain_id, pairs in chain_token_pairs.items()
            for pair in pairs
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    for r in results:
        if isinstance(r, Exception):
            log.debug(f"[price_fetcher] Quote task error: {r}")
            continue
        key, parsed = r
        if parsed is not None:
            quote_results[key] = parsed

    log.info(f"[price_fetcher] Got {len(quote_results)} fresh quotes.")
    return quote_results
