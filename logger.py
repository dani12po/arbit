"""
logger.py -- Centralized logging: terminal output + CSV/JSON file logging.

Selain file + terminal, log juga disimpan di ring-buffer in-memory supaya
dashboard bisa menampilkan baris log terbaru di panel tersendiri (tanpa
mengotori tampilan dashboard). Console handler bisa di-"quiet"-kan saat
dashboard Live aktif agar tidak menimpa layar.
"""

import logging
import csv
import json
from collections import deque
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

OPPORTUNITY_CSV = LOG_DIR / "opportunities.csv"
EXECUTION_JSON = LOG_DIR / "executions.jsonl"
TRADES_CSV = LOG_DIR / "trades.csv"

_CSV_HEADERS = [
    "timestamp", "chain_from", "chain_to", "token_symbol", "token_address_from",
    "token_address_to", "price_from_usd", "price_to_usd", "spread_pct",
    "estimated_profit_usd", "bridge_route", "bridge_fee_usd", "gas_fee_usd",
    "category", "action_taken"
]

_TRADE_HEADERS = [
    "timestamp", "type", "symbol", "chain_id", "buy_dex", "sell_dex",
    "bridge_tool", "status", "estimated_profit_usd", "actual_profit_usd",
    "gas_usd", "dry_run", "tx_hash",
]

# ── Ring buffer log terbaru (dipakai dashboard) ──────────────────────────────
_LOG_RING: deque = deque(maxlen=300)
_console_handlers: list[logging.Handler] = []

_RING_FMT = logging.Formatter("%(asctime)s %(message)s", datefmt="%H:%M:%S")


class _RingBufferHandler(logging.Handler):
    """Simpan (level, teks) baris log terformat ke ring buffer in-memory."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = _RING_FMT.format(record)
            _LOG_RING.append((record.levelno, record.name.split(".")[-1], msg))
        except Exception:
            pass


_ring_handler = _RingBufferHandler()
_ring_handler.setLevel(logging.INFO)


def get_recent_logs(n: int = 12) -> list[tuple[int, str, str]]:
    """Ambil n baris log terbaru: list of (levelno, module, text)."""
    if n <= 0:
        return []
    return list(_LOG_RING)[-n:]


def set_console_quiet(quiet: bool) -> None:
    """Bungkam/aktifkan console handler (dipakai saat dashboard Live aktif)."""
    level = logging.CRITICAL + 1 if quiet else logging.INFO
    for h in _console_handlers:
        h.setLevel(level)


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.DEBUG)
        fmt = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s -- %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        # File: rotating, max 5MB per file, simpan 3 backup
        fh = RotatingFileHandler(
            LOG_DIR / "arb_bot.log",
            maxBytes=5 * 1024 * 1024,  # 5 MB
            backupCount=3,
            encoding="utf-8",
        )
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(fmt)
        logger.addHandler(fh)

        # Terminal: INFO dan above (bisa lihat peluang dan eksekusi)
        ch = logging.StreamHandler()
        ch.setLevel(logging.INFO)
        ch.setFormatter(fmt)
        logger.addHandler(ch)
        _console_handlers.append(ch)

        # Ring buffer untuk panel log di dashboard
        logger.addHandler(_ring_handler)

    return logger


def log_opportunity(opp: dict) -> None:
    """Append a detected opportunity row to the CSV log."""
    write_header = not OPPORTUNITY_CSV.exists()
    with open(OPPORTUNITY_CSV, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=_CSV_HEADERS, extrasaction="ignore")
        if write_header:
            writer.writeheader()
        opp.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
        writer.writerow(opp)


def log_execution(record: dict) -> None:
    """Append an execution result as a JSON line + human-readable trade CSV row."""
    record.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    with open(EXECUTION_JSON, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")

    # Baris ringkas & mudah dibaca di trades.csv
    write_header = not TRADES_CSV.exists()
    row = {
        "timestamp": record.get("timestamp"),
        "type": record.get("type", ""),
        "symbol": record.get("symbol", ""),
        "chain_id": record.get("chain_id", ""),
        "buy_dex": record.get("buy_dex", ""),
        "sell_dex": record.get("sell_dex", ""),
        "bridge_tool": record.get("tool", record.get("bridge_tool", "")),
        "status": record.get("status", ""),
        "estimated_profit_usd": record.get("estimated_profit_usd", ""),
        "actual_profit_usd": record.get(
            "actual_profit_usd", record.get("recheck_profit_usd", "")
        ),
        "gas_usd": record.get("total_gas_usd", record.get("gas_cost_usd", "")),
        "dry_run": record.get("dry_run", ""),
        "tx_hash": record.get("leg1_hash", record.get("tx_hash", "")),
    }
    with open(TRADES_CSV, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=_TRADE_HEADERS, extrasaction="ignore")
        if write_header:
            writer.writeheader()
        writer.writerow(row)
