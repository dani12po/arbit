"""
lifi_client.py — Centralized LI.FI API client.

Handles:
- API key header injection (x-lifi-api-key)
- Global rate limiter: token bucket (max 5 req/s tanpa key, 15 req/s dengan key)
- Exponential backoff + jitter saat dapat 429
- Hard block hanya kalau sudah 3x 429 berturut-turut tanpa key

Set LIFI_API_KEY in .env or config to increase rate limits.
Get free API key at: https://li.fi/api/
"""

import os
import time
import asyncio
import random
from typing import Optional

import aiohttp

from logger import get_logger

log = get_logger(__name__)

# ── Rate limit state ──────────────────────────────────────────────────────────
_rate_limited_until: float = 0.0
_RATE_LIMIT_BACKOFF_SEC = 7200  # 2 jam — hanya aktif kalau no-key dan hit 429

# ── Global semaphore — satu semaphore dipakai seluruh aplikasi ────────────────
# Dengan API key: maks 8 concurrent request
# Tanpa API key : maks 3 concurrent request
_global_sem: Optional[asyncio.Semaphore] = None
_sem_lock = asyncio.Lock()

# ── Backoff tracker untuk 429 ─────────────────────────────────────────────────
_consecutive_429: int = 0
_backoff_until: float = 0.0          # pause sementara, bukan hard-block

# Dengan API key: ratelimit LI.FI sekitar 30-60 rpm → ~0.5 req/s per client
# Aman pakai 1 req per 200ms (5 req/s) → tidak akan kena 429
_INTER_REQUEST_DELAY_WITH_KEY: float = 0.12   # ~8 req/s dengan key
_INTER_REQUEST_DELAY_NO_KEY:   float = 0.5    # ~2 req/s tanpa key
_last_request_time: float = 0.0
_request_lock = asyncio.Lock()


def _get_api_key(config: dict) -> str:
    """Get LI.FI API key from env or config. Supports multiple key name variants."""
    return (
        os.environ.get("LIFI_API_KEY", "")
        or os.environ.get("LIFI_NEXLINK_API_KEY", "")
        or os.environ.get("LIFI_KEY", "")
        or config.get("lifi_api_key", "")
    )


def _make_headers(config: dict) -> dict:
    key = _get_api_key(config)
    if key:
        return {"x-lifi-api-key": key}
    return {}


def _reset_rate_limit() -> None:
    """Call this when an API key is available — key bypasses the rate limit."""
    global _rate_limited_until, _consecutive_429, _backoff_until
    _rate_limited_until = 0.0
    _consecutive_429 = 0
    _backoff_until = 0.0


def is_rate_limited() -> bool:
    return time.time() < _rate_limited_until


def is_rate_limited_for(config: dict) -> bool:
    """If API key is available, never hard-block."""
    if _get_api_key(config):
        return False
    return time.time() < _rate_limited_until


def get_rate_limit_remaining_sec() -> int:
    remaining = _rate_limited_until - time.time()
    return max(0, int(remaining))


async def _get_semaphore(has_key: bool) -> asyncio.Semaphore:
    """Lazy-init global semaphore. Recreate if key status changed."""
    global _global_sem
    async with _sem_lock:
        limit = 8 if has_key else 3
        if _global_sem is None or _global_sem._value != limit:
            _global_sem = asyncio.Semaphore(limit)
    return _global_sem


async def _throttle(has_key: bool) -> None:
    """
    Enforce minimum inter-request delay globally (token bucket style).
    Juga menunggu kalau sedang dalam backoff sementara akibat 429.
    """
    global _last_request_time

    # Tunggu kalau sedang backoff akibat 429
    now = time.time()
    if _backoff_until > now:
        wait = _backoff_until - now
        log.debug(f"[lifi_client] Backoff {wait:.1f}s karena 429 sebelumnya")
        await asyncio.sleep(wait)

    async with _request_lock:
        now = time.time()
        min_delay = _INTER_REQUEST_DELAY_WITH_KEY if has_key else _INTER_REQUEST_DELAY_NO_KEY
        elapsed = now - _last_request_time
        if elapsed < min_delay:
            await asyncio.sleep(min_delay - elapsed)
        _last_request_time = time.time()


def _handle_rate_limit(resp_status: int, has_key: bool) -> bool:
    """
    Returns True jika response adalah 429.
    Dengan key: exponential backoff (2s, 4s, 8s … maks 60s), tidak hard-block.
    Tanpa key  : hard-block 2 jam.
    """
    global _rate_limited_until, _consecutive_429, _backoff_until
    if resp_status != 429:
        # Reset consecutive counter kalau request berhasil
        _consecutive_429 = 0
        return False

    _consecutive_429 += 1

    if has_key:
        # Exponential backoff: 2^n detik, maks 60 detik
        backoff = min(2 ** _consecutive_429, 60)
        jitter = random.uniform(0, backoff * 0.3)
        total = backoff + jitter
        _backoff_until = time.time() + total
        log.warning(
            f"[lifi_client] 429 #{_consecutive_429} dengan API key — "
            f"backoff {total:.1f}s (akan otomatis lanjut)"
        )
    else:
        _rate_limited_until = time.time() + _RATE_LIMIT_BACKOFF_SEC
        log.warning(
            f"[lifi_client] 429 tanpa API key! Hard-block "
            f"{_RATE_LIMIT_BACKOFF_SEC // 60} menit. "
            f"Tambahkan LIFI_API_KEY ke .env untuk menghindari ini."
        )
    return True


async def lifi_get(
    config: dict,
    path: str,
    params: Optional[dict] = None,
    timeout: float = 15.0,
    _retry: int = 0,
) -> Optional[dict]:
    """
    GET request ke LI.FI API dengan:
    - Throttle global (inter-request delay)
    - Semaphore (max concurrent)
    - Auto-retry sekali setelah 429 backoff
    """
    if is_rate_limited():
        log.debug(
            f"[lifi_client] Skip {path} — hard rate-limited "
            f"{get_rate_limit_remaining_sec()}s lagi"
        )
        return None

    base = config.get("lifi_api_base", "https://li.quest/v1")
    url = f"{base}{path}"
    headers = _make_headers(config)
    has_key = bool(headers)

    sem = await _get_semaphore(has_key)

    async with sem:
        await _throttle(has_key)
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                async with session.get(
                    url, params=params, timeout=aiohttp.ClientTimeout(total=timeout)
                ) as resp:
                    if _handle_rate_limit(resp.status, has_key):
                        # Auto-retry sekali setelah backoff (hanya dengan key)
                        if has_key and _retry < 1:
                            log.debug(f"[lifi_client] Retrying {path} setelah backoff...")
                            return await lifi_get(config, path, params, timeout, _retry + 1)
                        return None
                    if resp.status in (400, 404, 422):
                        return None
                    resp.raise_for_status()
                    _handle_rate_limit(200, has_key)  # reset consecutive counter
                    return await resp.json()
        except asyncio.TimeoutError:
            log.debug(f"[lifi_client] Timeout: {path}")
            return None
        except Exception as e:
            log.debug(f"[lifi_client] Error {path}: {e}")
            return None


async def lifi_post(
    config: dict,
    path: str,
    payload: dict,
    timeout: float = 20.0,
    _retry: int = 0,
) -> Optional[dict]:
    """
    POST request ke LI.FI API dengan throttle + semaphore + auto-retry.
    """
    if is_rate_limited():
        log.debug(
            f"[lifi_client] Skip POST {path} — hard rate-limited "
            f"{get_rate_limit_remaining_sec()}s lagi"
        )
        return None

    base = config.get("lifi_api_base", "https://li.quest/v1")
    url = f"{base}{path}"
    headers = _make_headers(config)
    has_key = bool(headers)

    sem = await _get_semaphore(has_key)

    async with sem:
        await _throttle(has_key)
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                async with session.post(
                    url, json=payload, timeout=aiohttp.ClientTimeout(total=timeout)
                ) as resp:
                    if _handle_rate_limit(resp.status, has_key):
                        if has_key and _retry < 1:
                            log.debug(f"[lifi_client] Retrying POST {path} setelah backoff...")
                            return await lifi_post(config, path, payload, timeout, _retry + 1)
                        return None
                    if resp.status in (400, 404, 422):
                        return None
                    resp.raise_for_status()
                    _handle_rate_limit(200, has_key)
                    return await resp.json()
        except asyncio.TimeoutError:
            log.debug(f"[lifi_client] Timeout POST: {path}")
            return None
        except Exception as e:
            log.debug(f"[lifi_client] Error POST {path}: {e}")
            return None
