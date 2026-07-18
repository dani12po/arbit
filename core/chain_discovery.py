"""
chain_discovery.py -- Dynamically fetch all chains reachable to/from Robinhood Chain.
Cache refreshed every N hours. Uses lifi_client for rate-limit-aware requests.
"""

import asyncio
import time
from typing import Any

import aiohttp

from logger import get_logger
from core.lifi_client import lifi_get, lifi_post, is_rate_limited_for

log = get_logger(__name__)

_CACHE: dict[str, Any] = {}

_BUILTIN_BLACKLIST: set[int] = {
    7777777, 34268394551451, 11155111, 5, 80001, 97, 421613,
}


def _get_blacklist(config: dict) -> set[int]:
    bl = set(_BUILTIN_BLACKLIST)
    bl.update(int(c) for c in config.get("chain_blacklist", []))
    return bl


async def _fetch_lifi_chains(config: dict, robinhood_chain_id: int, blacklist: set[int]) -> list[dict]:
    data = await lifi_get(config, "/chains", timeout=15)
    if not data:
        return []

    all_chains = data.get("chains", [])

    # Try connections endpoint
    conn_data = await lifi_get(config, "/connections",
                               params={"fromChain": robinhood_chain_id}, timeout=20)

    reachable: list[dict] = []

    if conn_data:
        connected_ids: set[int] = set()
        for conn in conn_data.get("connections", []):
            fid = conn.get("fromChainId")
            tid = conn.get("toChainId")
            if fid == robinhood_chain_id and tid:
                connected_ids.add(int(tid))
            if tid == robinhood_chain_id and fid:
                connected_ids.add(int(fid))

        for chain in all_chains:
            cid = int(chain.get("id", 0))
            if cid == robinhood_chain_id or cid in blacklist or cid <= 0 or cid > 999_999_999:
                continue
            if cid in connected_ids:
                reachable.append({"chain_id": cid, "name": chain.get("name", ""),
                                  "key": chain.get("key", ""), "source": "lifi"})
    else:
        # Fallback: all chains with basic sanity filter
        for chain in all_chains:
            cid = int(chain.get("id", 0))
            if cid == robinhood_chain_id or cid in blacklist or cid <= 0 or cid > 999_999_999:
                continue
            reachable.append({"chain_id": cid, "name": chain.get("name", ""),
                               "key": chain.get("key", ""), "source": "lifi_fallback"})

    log.info(f"[LI.FI] Found {len(reachable)} chains connected to Robinhood Chain.")
    return reachable


async def _fetch_across_chains(config: dict, robinhood_chain_id: int, blacklist: set[int]) -> list[dict]:
    across_api_base: str = config.get("across_api_base", "https://app.across.to/api")
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"{across_api_base}/available-routes",
                             timeout=aiohttp.ClientTimeout(total=15)) as resp:
                resp.raise_for_status()
                data = await resp.json()
    except Exception as e:
        log.warning(f"[Across] Failed to fetch routes: {e}")
        return []

    chain_ids: set[int] = set()
    for route in data:
        orig = route.get("originChainId")
        dest = route.get("destinationChainId")
        if orig == robinhood_chain_id and dest:
            chain_ids.add(int(dest))
        if dest == robinhood_chain_id and orig:
            chain_ids.add(int(orig))

    result = [
        {"chain_id": cid, "name": f"chain_{cid}", "key": str(cid), "source": "across"}
        for cid in chain_ids
        if cid != robinhood_chain_id and cid not in blacklist and 0 < cid < 1_000_000_000
    ]
    log.info(f"[Across] Found {len(result)} chains connected to Robinhood Chain.")
    return result


def _merge_chains(primary: list[dict], secondary: list[dict]) -> list[dict]:
    seen: dict[int, dict] = {}
    for c in primary:
        seen[c["chain_id"]] = c
    for c in secondary:
        cid = c["chain_id"]
        if cid not in seen:
            seen[cid] = c
        else:
            sources = seen[cid].get("sources", [seen[cid].get("source", "")])
            ns = c.get("source", "")
            if ns not in sources:
                sources.append(ns)
            seen[cid]["sources"] = sources
    return list(seen.values())


async def discover_chains(config: dict) -> list[dict]:
    cache_ttl = config.get("chain_cache_refresh_hours", 4) * 3600
    now = time.time()

    if _CACHE.get("chains") and (now - _CACHE.get("fetched_at", 0)) < cache_ttl:
        return _CACHE["chains"]

    if is_rate_limited_for(config):
        # Return cached even if stale rather than block
        if _CACHE.get("chains"):
            log.warning("[chain_discovery] Rate limited — using stale cache.")
            return _CACHE["chains"]
        return []

    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]
    blacklist = _get_blacklist(config)

    lifi_chains, across_chains = await asyncio.gather(
        _fetch_lifi_chains(config, robinhood_chain_id, blacklist),
        _fetch_across_chains(config, robinhood_chain_id, blacklist),
    )

    merged = _merge_chains(lifi_chains, across_chains)

    if merged:  # only update cache if we got data
        _CACHE["chains"] = merged
        _CACHE["fetched_at"] = now

    log.info(f"[chain_discovery] {len(merged)} valid chains discovered.")
    return merged

