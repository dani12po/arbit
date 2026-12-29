"""
token_cache.py -- Persistent & incremental token cache.

Prinsip kerja:
  ─ LI.FI dipakai HANYA untuk metadata token (address, symbol, decimals).
    Harga TIDAK disimpan di sini — harga diambil live via RPC (rpc_pricer.py).

  ─ Data disimpan permanen ke data/token_cache.json.
    Setiap chain, token, dan bridge path yang ditemukan DITAMBAHKAN ke cache,
    tidak pernah menghapus yang sudah ada.

  ─ Incremental: hanya chain/token yang BELUM ada di cache yang di-fetch.
    Kalau cache sudah punya chain 4663 dengan 120 token → skip, tidak fetch lagi.
    Kalau ada chain baru yang belum ada → fetch chain itu saja.

  ─ Rate-limit aware:
    - Kalau LI.FI return 429 → STOP SEKETIKA, simpan progress ke disk.
    - State "sedang fetch" tersimpan di cache sehingga saat limit selesai,
      fetch dilanjutkan dari chain yang belum selesai.
    - is_rate_limited_for() dari lifi_client dipakai untuk cek kapan boleh lanjut.

  ─ Background discovery:
    - discover_and_cache_all_chains() berjalan di background terus-menerus.
    - Setiap kali bot idle (tidak ada peluang), dia fetch chain berikutnya.
    - Chain baru dari LI.FI /chains otomatis ditambahkan ke antrian.
    - Bridge path baru (via /connections) otomatis di-track.
"""

import asyncio
import json
import time
from pathlib import Path
from typing import Optional

from logger import get_logger
from core.lifi_client import lifi_get, is_rate_limited_for, is_currently_backing_off

log = get_logger(__name__)

# ── Lokasi file ───────────────────────────────────────────────────────────────
CACHE_FILE     = Path("data/token_cache.json")
PROGRESS_FILE  = Path("data/fetch_progress.json")   # chain mana yang sudah/belum

# ── Schema versi ─────────────────────────────────────────────────────────────
CACHE_VERSION  = 3

# ── Native placeholder (dibuang dari daftar token) ───────────────────────────
_NATIVE = {
    "0x0000000000000000000000000000000000000000",
    "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
}

# ── In-memory state ───────────────────────────────────────────────────────────
_cache: dict = {
    "version": CACHE_VERSION,
    "chains":  {},      # { "4663": {"name": str, "chain_id": int, "tokens": [...], "fetched_at": float} }
    "bridges": {},      # { "4663": [chain_id_1, chain_id_2, ...] }  — chain yang bisa di-bridge dari RH
    "updated_at": 0.0,  # terakhir kali ada perubahan
}

_progress: dict = {
    "all_chain_ids":  [],   # semua chain yang diketahui dari LI.FI /chains
    "done_chain_ids": [],   # chain yang sudah di-fetch tokennya
    "last_chains_fetch": 0.0,  # kapan terakhir /chains di-fetch
}

# Flag: apakah background discovery sedang berjalan
_discovery_running: bool = False


# ─────────────────────────────────────────────────────────────────────────────
# Disk I/O
# ─────────────────────────────────────────────────────────────────────────────

def _load_cache() -> None:
    """Load cache + progress dari disk ke memory. Dipanggil sekali saat startup."""
    global _cache, _progress

    if CACHE_FILE.exists():
        try:
            with open(CACHE_FILE, encoding="utf-8") as f:
                data = json.load(f)
            if data.get("version", 0) >= CACHE_VERSION:
                _cache = data
                n_chains = len(_cache["chains"])
                n_tokens = sum(len(c.get("tokens", [])) for c in _cache["chains"].values())
                log.info(f"[token_cache] Loaded: {n_tokens} token di {n_chains} chain dari disk")
            else:
                log.info("[token_cache] Cache versi lama — akan di-rebuild secara incremental")
        except Exception as e:
            log.warning(f"[token_cache] Gagal load cache: {e}")

    if PROGRESS_FILE.exists():
        try:
            with open(PROGRESS_FILE, encoding="utf-8") as f:
                _progress = json.load(f)
            n_done = len(_progress.get("done_chain_ids", []))
            n_all  = len(_progress.get("all_chain_ids", []))
            log.info(f"[token_cache] Progress: {n_done}/{n_all} chain sudah di-fetch")
        except Exception as e:
            log.warning(f"[token_cache] Gagal load progress: {e}")

    # Sync: chain yang ada di cache dianggap sudah "done",
    # even if progress file belum mencatatnya
    cached_ids = [int(k) for k in _cache["chains"].keys()]
    done_set   = set(_progress.get("done_chain_ids", []))
    all_set    = set(_progress.get("all_chain_ids",  []))

    new_done = done_set | set(cached_ids)
    new_all  = all_set  | set(cached_ids)

    if new_done != done_set or new_all != all_set:
        _progress["done_chain_ids"] = list(new_done)
        _progress["all_chain_ids"]  = list(new_all)
        _save_progress()
        log.debug(f"[token_cache] Progress synced: {len(new_done)}/{len(new_all)} chain")


def _save_cache() -> None:
    """Simpan cache ke disk secara atomic."""
    try:
        CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        _cache["updated_at"] = time.time()
        tmp = CACHE_FILE.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_cache, f, ensure_ascii=False, separators=(",", ":"))
        tmp.replace(CACHE_FILE)
    except Exception as e:
        log.warning(f"[token_cache] Gagal simpan cache: {e}")


def _save_progress() -> None:
    """Simpan progress fetch ke disk."""
    try:
        PROGRESS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
            json.dump(_progress, f, separators=(",", ":"))
    except Exception as e:
        log.warning(f"[token_cache] Gagal simpan progress: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# LI.FI Fetch helpers
# ─────────────────────────────────────────────────────────────────────────────

async def _fetch_all_chains_lifi(config: dict) -> list[dict]:
    """
    Fetch semua chain dari LI.FI /chains.
    Return list {chain_id, name, key}.
    """
    data = await lifi_get(config, "/chains", timeout=15)
    if not data:
        return []

    BLACKLIST = {
        7777777, 34268394551451, 11155111, 5, 80001,
        97, 421613, 28122024, 999999999,
    }
    extra_bl = set(int(x) for x in config.get("chain_blacklist", []))
    bl = BLACKLIST | extra_bl

    result = []
    for c in data.get("chains", []):
        cid = int(c.get("id", 0))
        if cid <= 0 or cid > 999_999_999 or cid in bl:
            continue
        result.append({
            "chain_id": cid,
            "name":     c.get("name", str(cid)),
            "key":      c.get("key", ""),
        })

    log.info(f"[token_cache] LI.FI /chains: {len(result)} chain valid ditemukan")
    return result


async def _fetch_bridge_connections_lifi(config: dict, from_chain_id: int) -> list[int]:
    """
    Fetch chain yang bisa di-bridge dari from_chain_id via LI.FI /connections.
    Return list chain_id yang reachable.
    """
    data = await lifi_get(
        config, "/connections",
        params={"fromChain": from_chain_id},
        timeout=20,
    )
    if not data:
        return []

    reachable = set()
    for conn in data.get("connections", []):
        fid = conn.get("fromChainId")
        tid = conn.get("toChainId")
        if fid == from_chain_id and tid:
            reachable.add(int(tid))
        if tid == from_chain_id and fid:
            reachable.add(int(fid))

    return list(reachable)


async def _fetch_tokens_for_chain(config: dict, chain_id: int) -> list[dict]:
    """
    Fetch token list dari LI.FI untuk satu chain.
    Return list token bersih (tanpa native placeholder).
    Jika 429 → return None (bukan list kosong) supaya caller bisa bedakan.
    """
    from core.lifi_client import is_rate_limited_for as _rl
    if _rl(config):
        return None  # sinyal rate-limited

    data = await lifi_get(config, "/tokens", params={"chains": chain_id}, timeout=20)
    if data is None:
        return None  # bisa jadi 429 atau error — caller cek lifi_client state

    raw    = data.get("tokens", {}).get(str(chain_id), [])
    result = []
    for t in raw:
        addr = (t.get("address", "") or "").lower()
        if addr in _NATIVE:
            continue
        sym  = t.get("symbol", "")
        name = t.get("name", "")
        dec  = t.get("decimals", 18)
        price = float(t.get("priceUSD", 0) or 0)
        if not sym or not addr:
            continue
        result.append({
            "symbol":    sym,
            "name":      name,
            "address":   t.get("address", ""),
            "decimals":  int(dec),
            # price_ref: harga saat fetch dari LI.FI, BUKAN harga live.
            # Hanya untuk sanity-check cross-chain pair matching.
            # Harga live selalu dari RPC QuoterV2 via rpc_pricer.py.
            "price_ref": round(price, 8),
        })
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Public read API (tidak panggil LI.FI)
# ─────────────────────────────────────────────────────────────────────────────

_DISK_LOADED: bool = False   # flag agar load_cache hanya sekali

def _ensure_loaded() -> None:
    """Auto-load dari disk jika belum dilakukan. Maksimal sekali per proses."""
    global _DISK_LOADED
    if not _DISK_LOADED:
        _DISK_LOADED = True
        _load_cache()


def get_cached_tokens(chain_id: int) -> list[dict]:
    """
    Return token list untuk chain_id dari cache (disk/memory).
    Auto-load dari disk. Tidak memanggil LI.FI.
    Format: [{symbol, name, address, decimals, price_ref}]
    """
    _ensure_loaded()
    return list(_cache["chains"].get(str(chain_id), {}).get("tokens", []))


def get_cached_chain_ids() -> list[int]:
    """Semua chain_id yang sudah ada di cache."""
    _ensure_loaded()
    return [int(k) for k in _cache["chains"].keys()]


def get_bridge_targets(from_chain_id: int) -> list[int]:
    """Chain yang bisa di-bridge dari from_chain_id (dari cache /connections)."""
    _ensure_loaded()
    return list(_cache["bridges"].get(str(from_chain_id), []))


def get_fetch_progress() -> dict:
    """Return progress info untuk display di dashboard."""
    _ensure_loaded()
    n_done  = len(_progress.get("done_chain_ids", []))
    n_all   = len(_progress.get("all_chain_ids",  []))
    n_tokens = sum(len(c.get("tokens", [])) for c in _cache["chains"].values())
    return {
        "chains_done":    n_done,
        "chains_total":   n_all,
        "tokens_cached":  n_tokens,
        "pct":            round(n_done / n_all * 100, 1) if n_all else 0,
    }


def has_chain(chain_id: int) -> bool:
    """Return True jika chain sudah ada di cache."""
    _ensure_loaded()
    return str(chain_id) in _cache["chains"]


def get_rh_token_list(config: dict) -> list[dict]:
    """
    Token list Robinhood Chain, diformat untuk dex_scanner.
    Format: [{symbol, address_rh, decimals, price_ref}]
    """
    rh_chain_id = config["robinhood_chain"]["chain_id"]
    raw = get_cached_tokens(rh_chain_id)
    safe_mode = config.get("safe_tokens_only_mode", False)
    whitelist  = {s.upper() for s in config.get("safe_tokens_whitelist", [])}

    result = []
    for t in raw:
        sym = t.get("symbol", "")
        if safe_mode and sym.upper() not in whitelist:
            continue
        result.append({
            "symbol":     sym,
            "address_rh": t["address"],
            "decimals":   t["decimals"],
            "price_ref":  t.get("price_ref", 0),
        })
    return result


def build_cross_chain_pairs(config: dict, source_chain_id: int) -> list[dict]:
    """
    Cocokkan token RH Chain dengan token di source chain.
    Return [{symbol, address_rh, address_src, decimals}]
    """
    rh_chain_id = config["robinhood_chain"]["chain_id"]
    rh_tokens   = get_cached_tokens(rh_chain_id)
    src_tokens  = get_cached_tokens(source_chain_id)

    rh_by_key: dict[str, dict] = {}
    for t in rh_tokens:
        key = f"{t['symbol'].upper()}_{t['decimals']}"
        rh_by_key[key] = t

    pairs = []
    for src in src_tokens:
        key = f"{src['symbol'].upper()}_{src['decimals']}"
        if key not in rh_by_key:
            continue
        rh = rh_by_key[key]
        rh_p  = float(rh.get("price_ref", 0) or 0)
        src_p = float(src.get("price_ref", 0) or 0)
        if rh_p > 0 and src_p > 0:
            if max(rh_p, src_p) / min(rh_p, src_p) > 10.0:
                continue
        pairs.append({
            "symbol":        src["symbol"],
            "decimals":      src["decimals"],
            "address_rh":    rh["address"],
            "address_src":   src["address"],
            "price_ref_rh":  rh_p,
            "price_ref_src": src_p,
        })
    return pairs


# ─────────────────────────────────────────────────────────────────────────────
# Incremental fetch & discovery
# ─────────────────────────────────────────────────────────────────────────────

async def _update_known_chains(config: dict) -> list[int]:
    """
    Refresh daftar chain dari LI.FI /chains + /connections.
    Chain baru otomatis masuk ke antrian fetch.
    Return list chain_id yang belum di-fetch tokennya.
    """
    global _progress

    # Fetch ulang /chains maksimal sekali per jam
    now = time.time()
    if now - _progress.get("last_chains_fetch", 0) < 3600:
        done = set(_progress.get("done_chain_ids", []))
        all_ = set(_progress.get("all_chain_ids",  []))
        return [cid for cid in all_ if cid not in done]

    if is_rate_limited_for(config):
        return []

    # Fetch daftar chain + bridge connections secara paralel
    rh_chain_id = config["robinhood_chain"]["chain_id"]
    all_chains_data, bridge_targets = await asyncio.gather(
        _fetch_all_chains_lifi(config),
        _fetch_bridge_connections_lifi(config, rh_chain_id),
        return_exceptions=True,
    )

    if isinstance(all_chains_data, Exception) or not all_chains_data:
        log.debug(f"[token_cache] Gagal fetch /chains: {all_chains_data}")
        return []

    # Update bridge targets
    if not isinstance(bridge_targets, Exception) and bridge_targets:
        _cache["bridges"][str(rh_chain_id)] = bridge_targets
        log.info(f"[token_cache] Bridge targets dari RH Chain: {len(bridge_targets)} chain")

    # Update daftar chain yang diketahui
    all_ids  = {c["chain_id"] for c in all_chains_data}
    # Simpan nama chain ke _cache untuk lookup nanti
    for c in all_chains_data:
        cid = c["chain_id"]
        if str(cid) not in _cache["chains"]:
            # Chain belum di-fetch token — buat entry kosong dengan nama saja
            # (akan diisi token saat fetch_missing_chains)
            pass  # jangan buat entry kosong, biarkan get_cached_tokens return []
        # Update nama jika sudah ada di cache
        elif not _cache["chains"][str(cid)].get("name"):
            _cache["chains"][str(cid)]["name"] = c["name"]

    prev_ids = set(_progress.get("all_chain_ids", []))
    new_ids  = all_ids - prev_ids

    if new_ids:
        log.info(f"[token_cache] {len(new_ids)} chain baru ditemukan: {sorted(new_ids)[:10]}...")

    # Prioritaskan chain yang bisa di-bridge dari RH
    bridge_set = set(bridge_targets) if not isinstance(bridge_targets, Exception) else set()
    priority_first  = sorted(all_ids & bridge_set)
    rest            = sorted(all_ids - bridge_set)
    ordered_all     = priority_first + rest

    _progress["all_chain_ids"]     = ordered_all
    _progress["last_chains_fetch"] = time.time()
    _save_progress()

    done = set(_progress.get("done_chain_ids", []))
    return [cid for cid in ordered_all if cid not in done]


async def fetch_missing_chains(
    config: dict,
    priority_chain_ids: Optional[list[int]] = None,
) -> int:
    """
    Fetch token untuk chain yang belum ada di cache.
    Hanya fetch yang belum ada — yang sudah ada tidak di-fetch ulang.

    priority_chain_ids: chain yang harus di-fetch DULUAN (RH, Base, Arb).
    Return: jumlah chain yang berhasil di-fetch saat ini.

    Behaviour saat 429:
      - Stop seketika setelah token 429 diterima
      - Progress sudah tersimpan ke disk
      - Pemanggil (background task) akan coba lagi nanti
    """
    _ensure_loaded()

    if is_rate_limited_for(config):
        remaining = from_lifi_remaining_sec()
        log.debug(f"[token_cache] Rate limited, skip fetch ({remaining}s lagi)")
        return 0

    done_set = set(_progress.get("done_chain_ids", []))

    # Susun urutan fetch: priority dulu, lalu yang belum selesai
    to_fetch: list[int] = []

    if priority_chain_ids:
        for cid in priority_chain_ids:
            if cid not in done_set and str(cid) not in _cache["chains"]:
                to_fetch.append(cid)

    # Tambahkan dari progress (chain yang diketahui tapi belum selesai)
    for cid in _progress.get("all_chain_ids", []):
        if cid not in done_set and cid not in to_fetch:
            to_fetch.append(cid)

    if not to_fetch:
        log.debug("[token_cache] Semua chain sudah ter-fetch, tidak ada yang baru")
        return 0

    log.info(f"[token_cache] {len(to_fetch)} chain belum di-fetch, mulai...")

    fetched     = 0
    saved_count = 0

    for cid in to_fetch:
        # Cek rate limit SEBELUM setiap request — stop seketika kalau kena
        if is_rate_limited_for(config):
            log.info(
                f"[token_cache] Rate limited saat fetch — stop. "
                f"Progress tersimpan ({fetched} chain baru, "
                f"{len(done_set)} total selesai). "
                f"Akan dilanjutkan otomatis saat limit selesai."
            )
            break

        tokens = await _fetch_tokens_for_chain(config, cid)

        if tokens is None:
            # None = rate-limit atau error jaringan (bukan chain kosong)
            if is_rate_limited_for(config):
                log.info(
                    f"[token_cache] 429 pada chain {cid} — stop seketika. "
                    f"{fetched} chain berhasil di-fetch sebelum limit."
                )
                _save_progress()
                _save_cache()
                break
            # Error biasa — skip chain ini, tandai done agar tidak looping
            log.debug(f"[token_cache] Chain {cid}: error, skip")
            done_set.add(cid)
            continue

        if tokens:
            # Dapatkan nama chain dari progress atau cache
            chain_name = _get_chain_name(cid)
            _cache["chains"][str(cid)] = {
                "name":       chain_name,
                "chain_id":   cid,
                "tokens":     tokens,
                "fetched_at": time.time(),
            }
            fetched     += 1
            saved_count += 1
            log.info(
                f"[token_cache] Chain {cid} ({chain_name}): "
                f"{len(tokens)} token ditambahkan ke cache"
            )
        else:
            # Chain valid tapi tidak ada token (mungkin testnet tersembunyi)
            log.debug(f"[token_cache] Chain {cid}: 0 token, tandai selesai")

        # Tandai chain ini sebagai selesai
        done_set.add(cid)

        # Simpan ke disk setiap 5 chain agar progress tidak hilang
        if saved_count > 0 and saved_count % 5 == 0:
            _progress["done_chain_ids"] = list(done_set)
            _save_progress()
            _save_cache()
            n_tokens = sum(len(c.get("tokens", [])) for c in _cache["chains"].values())
            log.info(
                f"[token_cache] Checkpoint: {len(_cache['chains'])} chain, "
                f"{n_tokens} token total"
            )

    # Simpan progress final
    _progress["done_chain_ids"] = list(done_set)
    _save_progress()

    if fetched > 0 or saved_count > 0:
        _save_cache()
        n_tokens = sum(len(c.get("tokens", [])) for c in _cache["chains"].values())
        log.info(
            f"[token_cache] Fetch selesai: +{fetched} chain baru, "
            f"total {len(_cache['chains'])} chain, {n_tokens} token"
        )

    return fetched


async def ensure_priority_chains(
    config: dict,
    chain_ids: list[int],
) -> bool:
    """
    Pastikan chain-chain prioritas (RH, Base, Arb) sudah ada di cache.
    Dipanggil di startup — fetch hanya yang belum ada.
    Return True jika semua chain sudah tersedia.
    """
    _ensure_loaded()

    # Tambahkan priority chains ke known list agar progress tracking benar
    known = set(_progress.get("all_chain_ids", []))
    added = [cid for cid in chain_ids if cid not in known]
    if added:
        _progress["all_chain_ids"] = list(known | set(chain_ids))
        _save_progress()

    missing = [cid for cid in chain_ids if not has_chain(cid)]
    if not missing:
        n = sum(len(get_cached_tokens(c)) for c in chain_ids)
        log.info(f"[token_cache] Priority chains sudah ada di cache ({n} token)")
        return True

    if is_rate_limited_for(config):
        log.warning(
            f"[token_cache] Rate limited — {len(missing)} priority chain belum di-cache. "
            "Bot akan jalan dengan data yang ada."
        )
        return len(missing) < len(chain_ids)  # partial ok

    log.info(f"[token_cache] Fetch {len(missing)} priority chain: {missing}")
    await fetch_missing_chains(config, priority_chain_ids=missing)
    return all(has_chain(cid) for cid in chain_ids)


# ─────────────────────────────────────────────────────────────────────────────
# Background discovery task
# ─────────────────────────────────────────────────────────────────────────────

async def refresh_price_refs(config: dict, chain_ids: list[int] = None) -> int:
    """
    Refresh price_ref untuk chain yang sudah ada di cache.
    Dipanggil setiap 6 jam agar price_ref tetap fresh untuk cross-chain comparison.
    Hanya update price_ref, tidak mengubah address/symbol/decimals.
    Return: jumlah chain yang berhasil di-refresh.
    """
    _ensure_loaded()
    if is_rate_limited_for(config):
        return 0

    targets = chain_ids or [int(k) for k in _cache["chains"].keys()]
    refreshed = 0

    for cid in targets:
        if is_rate_limited_for(config):
            log.info("[token_cache] Price ref refresh: rate limited, stop.")
            break

        cached = _cache["chains"].get(str(cid))
        if not cached:
            continue

        # Skip kalau baru di-refresh < 6 jam
        if (time.time() - cached.get("fetched_at", 0)) / 3600 < 6:
            continue

        tokens_new = await _fetch_tokens_for_chain(config, cid)
        if not tokens_new:
            continue

        new_prices = {
            t.get("address", "").lower(): float(t.get("price_ref", 0) or 0)
            for t in tokens_new
        }

        updated = 0
        for tok in cached["tokens"]:
            addr = tok.get("address", "").lower()
            new_p = new_prices.get(addr)
            if new_p and new_p > 0:
                tok["price_ref"] = round(new_p, 8)
                updated += 1

        cached["fetched_at"] = time.time()
        refreshed += 1
        log.info(
            f"[token_cache] price_ref refreshed: chain {cid} "
            f"({cached.get('name', cid)}), {updated} token updated"
        )

    if refreshed > 0:
        _save_cache()

    return refreshed


async def run_discovery_forever(config: dict) -> None:
    """
    Background coroutine — terus-menerus cari chain dan token baru.
    Setiap 6 jam juga refresh price_ref agar tidak stale.
    """
    global _discovery_running
    if _discovery_running:
        return
    _discovery_running = True

    _ensure_loaded()
    log.info("[token_cache] Background discovery dimulai")

    rh_chain_id = config["robinhood_chain"]["chain_id"]
    _last_price_ref_refresh: float = 0.0

    while True:
        try:
            # Cek rate limit dulu
            if is_rate_limited_for(config):
                from core.lifi_client import get_rate_limit_remaining_sec
                wait = get_rate_limit_remaining_sec()
                log.info(f"[token_cache] Discovery: rate limited, tunggu {wait}s...")
                await asyncio.sleep(max(wait, 5) + 1)
                continue

            # Refresh price_ref setiap 6 jam
            if time.time() - _last_price_ref_refresh > 21600:
                # Refresh price_ref priority chains dulu
                priority = [rh_chain_id] + config.get("single_chain_extra_chains", [])
                n = await refresh_price_refs(config, priority)
                if n > 0:
                    _last_price_ref_refresh = time.time()
                    log.info(f"[token_cache] price_ref refreshed untuk {n} chain")

            # Refresh daftar chain yang diketahui
            unknown = await _update_known_chains(config)

            if unknown:
                log.info(
                    f"[token_cache] Discovery: {len(unknown)} chain belum di-fetch, "
                    "mulai fetch..."
                )
                await fetch_missing_chains(config)
            else:
                n_tokens = sum(len(c.get("tokens", [])) for c in _cache["chains"].values())
                log.info(
                    f"[token_cache] Discovery: semua chain sudah di-fetch "
                    f"({len(_cache['chains'])} chain, {n_tokens} token). "
                    "Tidur 1 jam, lalu cek chain baru..."
                )
                await asyncio.sleep(3600)

        except asyncio.CancelledError:
            log.info("[token_cache] Background discovery dihentikan")
            _discovery_running = False
            return
        except Exception as e:
            log.warning(f"[token_cache] Discovery error: {e} — retry dalam 60s")
            await asyncio.sleep(60)


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _get_chain_name(chain_id: int) -> str:
    """Cari nama chain dari cache atau progress."""
    entry = _cache["chains"].get(str(chain_id))
    if entry and entry.get("name") and entry["name"] != str(chain_id):
        return entry["name"]
    # Fallback ke nama dari known_chains_map jika ada
    for c_data in _cache["chains"].values():
        if c_data.get("chain_id") == chain_id:
            return c_data.get("name", str(chain_id))
    return str(chain_id)


def from_lifi_remaining_sec() -> int:
    """Berapa detik lagi LI.FI bisa di-panggil."""
    from core.lifi_client import get_rate_limit_remaining_sec
    return get_rate_limit_remaining_sec()


def get_stats() -> dict:
    """Stats untuk ditampilkan di dashboard."""
    _ensure_loaded()
    n_chains = len(_cache["chains"])
    n_tokens = sum(len(c.get("tokens", [])) for c in _cache["chains"].values())
    done     = len(_progress.get("done_chain_ids", []))
    total    = len(_progress.get("all_chain_ids",  []))
    # Pastikan done tidak melebihi total (bisa terjadi saat progress belum di-update)
    total    = max(total, done)
    return {
        "chains_cached":  n_chains,
        "tokens_cached":  n_tokens,
        "fetch_progress": f"{done}/{total}",
        "pct":            round(done / total * 100, 1) if total else 0,
        "rate_limited":   is_currently_backing_off(),
        "rl_remaining":   from_lifi_remaining_sec(),
    }
