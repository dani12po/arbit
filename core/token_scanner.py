"""
token_scanner.py -- For each discovered chain, find tokens that match
Robinhood Chain tokens. Uses lifi_client for rate-limit-aware requests.
"""

import asyncio
from typing import Any

from logger import get_logger
from core.lifi_client import lifi_get, is_rate_limited_for
from core.chain_discovery import _get_blacklist

log = get_logger(__name__)

_TOKEN_CACHE: dict[int, list[dict]] = {}


async def _fetch_lifi_tokens_for_chain(config: dict, chain_id: int) -> list[dict]:
    """Fetch verified token list for a chain from LI.FI."""
    # Use cache if available and rate limited
    if chain_id in _TOKEN_CACHE:
        return _TOKEN_CACHE[chain_id]

    data = await lifi_get(config, "/tokens", params={"chains": chain_id}, timeout=15)
    if not data:
        return []

    tokens = data.get("tokens", {}).get(str(chain_id), [])
    if tokens:
        _TOKEN_CACHE[chain_id] = tokens
    return tokens


NATIVE_ZERO = "0x0000000000000000000000000000000000000000"
NATIVE_EEE  = "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"


def _is_native_placeholder(address: str) -> bool:
    """Return True jika address adalah native token placeholder (bukan ERC-20 asli)."""
    a = address.lower()
    return a == NATIVE_ZERO or a == NATIVE_EEE


def _apply_safe_tokens_filter(tokens: list[dict], whitelist: list[str]) -> list[dict]:
    upper_whitelist = {s.upper() for s in whitelist}
    return [t for t in tokens if t.get("symbol", "").upper() in upper_whitelist]


def _match_tokens_across_chains(robinhood_tokens: list[dict], source_tokens: list[dict]) -> list[dict]:
    """
    Match token yang ada di Robinhood Chain DAN di chain source.
    Skip native token (ETH/0x000/0xEEE) — hanya cari ERC-20 terverifikasi.
    Match by symbol + decimals, dengan validasi harga tidak menyimpang > 90%
    (filter mismatch seperti WETH Ethereum $0.21 vs WETH RH $1929).
    """
    rh_by_symbol: dict[str, dict] = {}
    for t in robinhood_tokens:
        addr = t.get("address", "")
        if _is_native_placeholder(addr):
            continue
        price = float(t.get("priceUSD", 0) or 0)
        if not price > 0:
            continue
        key = f"{t.get('symbol','').upper()}_{t.get('decimals',18)}"
        rh_by_symbol[key] = t

    matched: list[dict] = []
    for src in source_tokens:
        src_addr = src.get("address", "")
        if _is_native_placeholder(src_addr):
            continue
        src_price = float(src.get("priceUSD", 0) or 0)
        if not src_price > 0:
            continue
        key = f"{src.get('symbol','').upper()}_{src.get('decimals',18)}"
        if key not in rh_by_symbol:
            continue

        rh = rh_by_symbol[key]
        rh_price = float(rh.get("priceUSD", 0) or 0)

        # Validasi harga: jangan match kalau harga beda > 90%
        # Ini filter mismatch seperti WETH Ethereum $0.21 (token berbeda) vs WETH RH $1929
        if rh_price > 0 and src_price > 0:
            ratio = max(src_price, rh_price) / min(src_price, rh_price)
            if ratio > 10.0:
                log.debug(
                    f"[token_scanner] Skip {src.get('symbol')} chain mismatch: "
                    f"src=${src_price:.4f} vs rh=${rh_price:.4f} (ratio={ratio:.1f}x)"
                )
                continue

        matched.append({
            "symbol":        src.get("symbol", ""),
            "name":          src.get("name", ""),
            "decimals":      src.get("decimals", 18),
            "address_rh":    rh.get("address", ""),
            "address_src":   src_addr,
            "price_usd_rh":  rh.get("priceUSD", None),
            "price_usd_src": src.get("priceUSD", None),
            "verified":      True,
        })
    return matched


async def scan_token_pairs(config: dict, chains: list[dict]) -> dict[int, list[dict]]:
    """
    For each chain in `chains`, return token pairs matching Robinhood Chain.
    Returns: { chain_id: [ { symbol, address_rh, address_src, ... } ] }
    """
    if is_rate_limited_for(config):
        # Return cached token maps if rate limited
        cached = {cid: pairs for cid, pairs in _TOKEN_CACHE.items() if cid != config["robinhood_chain"]["chain_id"]}
        if cached:
            log.warning(f"[token_scanner] Rate limited — using cached token data for {len(cached)} chains.")
            return {cid: _match_tokens_across_chains(
                _TOKEN_CACHE.get(config["robinhood_chain"]["chain_id"], []), pairs)
                for cid, pairs in cached.items()}
        return {}

    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]
    safe_mode: bool = config.get("safe_tokens_only_mode", True)
    whitelist: list[str] = config.get("safe_tokens_whitelist", [])
    blacklist = _get_blacklist(config)

    # Fetch RH chain tokens
    rh_tokens = await _fetch_lifi_tokens_for_chain(config, robinhood_chain_id)
    if safe_mode:
        rh_tokens = _apply_safe_tokens_filter(rh_tokens, whitelist)
    log.info(f"[token_scanner] Robinhood Chain tokens (after filter): {len(rh_tokens)}")

    # Filter valid chains
    chain_ids = [
        c["chain_id"] for c in chains
        if c["chain_id"] not in blacklist and 0 < c["chain_id"] < 1_000_000_000
    ]
    log.info(f"[token_scanner] Scanning {len(chain_ids)} valid chains for token pairs.")

    # Limit concurrency to avoid rate limits
    sem = asyncio.Semaphore(4)

    async def fetch_and_match(chain_id: int) -> tuple[int, list[dict]]:
        async with sem:
            src_tokens = await _fetch_lifi_tokens_for_chain(config, chain_id)
            if safe_mode:
                src_tokens = _apply_safe_tokens_filter(src_tokens, whitelist)
            pairs = _match_tokens_across_chains(rh_tokens, src_tokens)
            return chain_id, pairs

    results = await asyncio.gather(
        *[fetch_and_match(cid) for cid in chain_ids],
        return_exceptions=True
    )

    token_map: dict[int, list[dict]] = {}
    for r in results:
        if isinstance(r, Exception):
            continue
        cid, pairs = r
        if pairs:
            token_map[cid] = pairs
            log.debug(f"[token_scanner] Chain {cid}: {len(pairs)} matching pairs.")

    return token_map

