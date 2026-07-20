"""
lifi_client.py — Centralized LI.FI API client.

Handles:
- API key header injection (x-lifi-api-key)
- Rate limiter: TANPA delay buatan — cukup pakai semaphore + backoff saat 429
- Saat 429: stop seketika, simpan waktu kena limit, lanjut otomatis setelah pulih
- is_rate_limited_for() dipakai di token_cache untuk tau kapan boleh lanjut

Filosofi: jangan throttle sebelum kena limit. Kirim request secepat mungkin.
Kalau 429 baru berhenti dan tunggu. Setelah pulih lanjut lagi.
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
_rate_limited_until: float = 0.0          # hard-block (no-key 429)
_backoff_until:      float = 0.0          # backoff sementara (with-key 429)
_consecutive_429:    int   = 0
_HARD_BLOCK_SEC = 60                       # tanpa key: block 1 menit

# ── Semaphore — batasi concurrent requests ────────────────────────────────────
# Dengan API key : 4 concurrent (LI.FI toleran terhadap burst kecil)
# Tanpa API key  : 1 concurrent (hati-hati)
_global_sem:   Optional[asyncio.Semaphore] = None
_sem_capacity: int = 0
_sem_lock      = asyncio.Lock()

# ── Request lock untuk atomic last_request_time update ───────────────────────
_last_request_time: float = 0.0
_request_lock = asyncio.Lock()

# Minimal gap antar request (ms) — sangat kecil, hanya mencegah burst dalam ms
# Bukan throttle per se — biarkan LI.FI yang bilang stop via 429
_MIN_GAP_WITH_KEY: float = 0.05   # 50ms — hampir tidak ada delay
_MIN_GAP_NO_KEY:   float = 0.3    # 300ms tanpa key — sedikit lebih hati-hati


# ── Helpers ───────────────────────────────────────────────────────────────────

def _get_api_key(config: dict) -> str:
    """Get LI.FI API key. Supports multiple env var names."""
    return (
        os.environ.get("LIFI_API_KEY", "")
        or os.environ.get("LIFI_NEXLINK_API_KEY", "")
        or os.environ.get("LIFI_KEY", "")
        or config.get("lifi_api_key", "")
    )


def _make_headers(config: dict) -> dict:
    key = _get_api_key(config)
    return {"x-lifi-api-key": key} if key else {}


def _reset_rate_limit() -> None:
    global _rate_limited_until, _consecutive_429, _backoff_until
    _rate_limited_until = 0.0
    _consecutive_429    = 0
    _backoff_until      = 0.0


def is_rate_limited() -> bool:
    """Hard-block aktif (tanpa key kena 429)."""
    return time.time() < _rate_limited_until


def is_currently_backing_off() -> bool:
    """Sedang dalam backoff sementara (dengan key kena 429)."""
    return time.time() < _backoff_until


def is_rate_limited_for(config: dict) -> bool:
    """
    Return True jika SAAT INI tidak boleh kirim request.
    - Dengan API key: hanya True selama backoff sementara
    - Tanpa key     : True selama hard-block
    """
    if _get_api_key(config):
        return is_currently_backing_off()
    return is_rate_limited()


def get_rate_limit_remaining_sec() -> int:
    """Sisa detik sampai boleh request lagi (worst-case dari kedua timer)."""
    hard = max(0.0, _rate_limited_until - time.time())
    back = max(0.0, _backoff_until      - time.time())
    return int(max(hard, back))


async def _get_semaphore(has_key: bool) -> asyncio.Semaphore:
    """Lazy-init semaphore. 4 slot dengan key, 1 tanpa key."""
    global _global_sem, _sem_capacity
    async with _sem_lock:
        limit = 4 if has_key else 1
        if _global_sem is None or _sem_capacity != limit:
            _global_sem   = asyncio.Semaphore(limit)
            _sem_capacity = limit
    return _global_sem


async def _wait_min_gap(has_key: bool) -> None:
    """Minimal gap antar request — hanya cegah burst dalam milidetik."""
    global _last_request_time
    async with _request_lock:
        now   = time.time()
        gap   = _MIN_GAP_WITH_KEY if has_key else _MIN_GAP_NO_KEY
        delta = now - _last_request_time
        if delta < gap:
            await asyncio.sleep(gap - delta)
        _last_request_time = time.time()


def _on_429(has_key: bool) -> float:
    """
    Catat 429, hitung waktu tunggu.
    Return: detik yang harus ditunggu sebelum retry.
    Dengan key : backoff eksponensial 5→10→20→40→120s, tidak hard-block.
    Tanpa key  : hard-block _HARD_BLOCK_SEC.
    """
    global _rate_limited_until, _consecutive_429, _backoff_until
    _consecutive_429 += 1

    if has_key:
        backoff = min(5 * (2 ** (_consecutive_429 - 1)), 120)
        jitter  = random.uniform(0, backoff * 0.15)
        total   = backoff + jitter
        _backoff_until = time.time() + total
        log.warning(
            f"[lifi_client] 429 #{_consecutive_429} (key) — "
            f"backoff {total:.1f}s, lanjut otomatis setelah itu"
        )
        return total
    else:
        _rate_limited_until = time.time() + _HARD_BLOCK_SEC
        log.warning(
            f"[lifi_client] 429 tanpa key — hard-block {_HARD_BLOCK_SEC}s. "
            "Tambahkan LIFI_API_KEY ke .env"
        )
        return _HARD_BLOCK_SEC


def _on_success() -> None:
    """Reset backoff state setelah request berhasil."""
    global _consecutive_429, _backoff_until
    _consecutive_429 = 0
    _backoff_until   = 0.0


# ── Public HTTP methods ───────────────────────────────────────────────────────

async def lifi_get(
    config: dict,
    path: str,
    params: Optional[dict] = None,
    timeout: float = 15.0,
    _retry: int = 0,
) -> Optional[dict]:
    """
    GET ke LI.FI API.
    - Kirim langsung tanpa delay buatan
    - Kalau 429: tunggu backoff lalu retry (maks 3x)
    - Kalau hard-block aktif: return None langsung
    """
    # Cek hard-block (tanpa key)
    if is_rate_limited():
        log.debug(f"[lifi_client] Hard-blocked, skip {path} ({get_rate_limit_remaining_sec()}s)")
        return None

    # Tunggu kalau sedang backoff dari 429 sebelumnya
    if _backoff_until > time.time():
        wait = _backoff_until - time.time()
        log.debug(f"[lifi_client] Backoff {wait:.1f}s sebelum {path}")
        await asyncio.sleep(wait + 0.1)

    base    = config.get("lifi_api_base", "https://li.quest/v1")
    url     = f"{base}{path}"
    headers = _make_headers(config)
    has_key = bool(headers)
    sem     = await _get_semaphore(has_key)

    async with sem:
        await _wait_min_gap(has_key)
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                async with session.get(
                    url, params=params,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as resp:
                    if resp.status == 429:
                        wait = _on_429(has_key)
                        if has_key and _retry < 3:
                            log.debug(f"[lifi_client] Retry {path} ({_retry+1}/3) setelah {wait:.1f}s")
                            await asyncio.sleep(wait + 0.1)
                            return await lifi_get(config, path, params, timeout, _retry + 1)
                        return None
                    if resp.status in (400, 404, 422):
                        return None
                    resp.raise_for_status()
                    _on_success()
                    return await resp.json()
        except asyncio.TimeoutError:
            log.debug(f"[lifi_client] Timeout GET {path}")
            return None
        except Exception as e:
            log.debug(f"[lifi_client] Error GET {path}: {e}")
            return None


async def lifi_post(
    config: dict,
    path: str,
    payload: dict,
    timeout: float = 20.0,
    _retry: int = 0,
) -> Optional[dict]:
    """POST ke LI.FI API — sama seperti lifi_get tapi POST."""
    if is_rate_limited():
        log.debug(f"[lifi_client] Hard-blocked, skip POST {path}")
        return None

    if _backoff_until > time.time():
        wait = _backoff_until - time.time()
        await asyncio.sleep(wait + 0.1)

    base    = config.get("lifi_api_base", "https://li.quest/v1")
    url     = f"{base}{path}"
    headers = _make_headers(config)
    has_key = bool(headers)
    sem     = await _get_semaphore(has_key)

    async with sem:
        await _wait_min_gap(has_key)
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                async with session.post(
                    url, json=payload,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as resp:
                    if resp.status == 429:
                        wait = _on_429(has_key)
                        if has_key and _retry < 3:
                            await asyncio.sleep(wait + 0.1)
                            return await lifi_post(config, path, payload, timeout, _retry + 1)
                        return None
                    if resp.status in (400, 404, 422):
                        return None
                    resp.raise_for_status()
                    _on_success()
                    return await resp.json()
        except asyncio.TimeoutError:
            log.debug(f"[lifi_client] Timeout POST {path}")
            return None
        except Exception as e:
            log.debug(f"[lifi_client] Error POST {path}: {e}")
            return None
