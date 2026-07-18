"""
main.py -- Multi-Chain Arbitrage Bot: Robinhood Chain > All Networks + Single-Chain DEX

Modal: ETH di Robinhood Chain (~0.00247 ETH).

Bot pakai ETH untuk beli token yang harganya lebih murah,
lalu jual token itu di tempat yang lebih mahal -> dapat ETH lebih banyak.

Dua strategi berjalan paralel tiap siklus:

  A) Single-chain DEX arb (prioritas UTAMA):
       ETH -> token murah di DEX A -> jual di DEX B -> ETH + profit
       DEX: Uniswap, Rialto, Pleiades, 1inch (semua di Robinhood Chain)
       Gas: ~$0.001-0.01 per swap -- sangat murah di L2
       Threshold profit: $0.02

  B) Cross-chain arb (prioritas SEKUNDER, jalan kalau A tidak ada):
       Token harganya beda antara Robinhood Chain dan chain lain
       Bridge via Relay/Across (detik) atau LayerZero/CCIP (menit)
       Threshold profit: $0.30-$3.00

Real-time: harga ETH/USD diupdate tiap 3 detik (CoinGecko -> DeFiLlama -> LI.FI).
Capital-aware: tidak eksekusi kalau modal tidak cukup cover gas + reserve.
"""

import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Optional

# Windows: paksa stdout/stderr ke UTF-8 supaya karakter box-drawing & simbol
# (→, —, …, ·) tidak crash di terminal legacy (cp1252).
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    except Exception:
        pass

# ── Load .env sebelum apapun ─────────────────────────────────────────────────
def _load_env(env_path: Path = Path(".env")) -> None:
    if not env_path.exists():
        return
    with open(env_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, val = line.partition("=")
            key = key.strip(); val = val.strip()
            if key and key not in os.environ:
                os.environ[key] = val

_load_env()

from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.text import Text
from rich import box

from core.chain_discovery import discover_chains
from core.token_scanner import scan_token_pairs
from core.price_fetcher import (
    _usd_to_token_units,
    start_price_feed,
    refresh_eth_price,
    get_eth_price_usd,
    get_eth_price_age_sec,
    get_capital_usd,
    check_capital_sufficient,
)
from core.bridge_router import get_best_route
from core.fee_calculator import calculate_net_profit
from core.scam_filter import filter_pair
from core.executor import execute_opportunity
from core.dex_scanner import scan_single_chain_arb
from core.single_chain_executor import execute_single_chain_arb
from wallet.wallet_manager import WalletManager
from logger import get_logger, log_opportunity

log = get_logger("main")

CONFIG_PATH = Path("config/settings.json")
_QUOTE_AMOUNT_USD = 100

# Cache cross-chain token map — refresh setiap 30 menit, bukan tiap siklus
_cross_chain_token_map_cache: dict = {}
_cross_chain_token_map_fetched_at: float = 0.0
_CROSS_CHAIN_TOKEN_MAP_TTL = 1800  # 30 menit


def load_config() -> dict:
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


console = Console()

# Statistik sesi
_session_stats = {
    "start_time":    time.time(),
    "cycles":        0,
    "sc_opps_found": 0,
    "cc_opps_found": 0,
    "execs_attempted": 0,
    "execs_success": 0,
    "total_profit_usd":     0.0,   # estimasi (dry-run) / target saat submit
    "realized_profit_usd":  0.0,   # P&L aktual dari tx yang selesai (live)
    "wins":          0,            # trade dengan P&L > 0
    "losses":        0,            # trade dengan P&L <= 0
    "best_trade_usd":  0.0,
    "worst_trade_usd": 0.0,
    "starting_capital_usd": 0.0,   # modal awal (di-set sekali saat cukup data)
    "total_gas_spent_usd":  0.0,
}


def _record_trade_pnl(pnl: float, gas_usd: float = 0.0) -> None:
    """Update statistik menang/kalah + best/worst dari satu trade selesai."""
    _session_stats["realized_profit_usd"] += pnl
    _session_stats["total_gas_spent_usd"] += gas_usd
    if pnl > 0:
        _session_stats["wins"] += 1
    else:
        _session_stats["losses"] += 1
    if pnl > _session_stats["best_trade_usd"]:
        _session_stats["best_trade_usd"] = pnl
    if pnl < _session_stats["worst_trade_usd"]:
        _session_stats["worst_trade_usd"] = pnl


def _banner(config: dict, eth_balance_wei: int) -> None:
    eth       = eth_balance_wei / 1e18
    eth_price = get_eth_price_usd()
    usd       = eth * eth_price if eth_price > 0 else 0
    mode      = "[yellow]DRY-RUN[/]" if config.get("dry_run") else "[bold red]LIVE TRADING[/]"
    wallet_addr = os.environ.get("ARB_PRIVATE_KEY", "")
    # Derive address hint safely (show nothing if key not set)
    addr_hint = "(wallet loaded)" if wallet_addr else "(no wallet)"

    console.print()
    console.print(Panel(
        f"[bold cyan]Robinhood Chain Arbitrage Bot[/]  {mode}\n\n"
        f"  Modal    : [bold green]{eth:.6f} ETH[/] = [bold green]${usd:.4f} USD[/]"
        f"  (ETH = ${eth_price:,.0f})\n"
        f"  Wallet   : {addr_hint}\n"
        f"  Strategi : ETH -> beli token murah -> jual di tempat mahal -> ETH + profit\n\n"
        f"  [A] Single-chain  Uniswap / Rialto / Pleiades di Robinhood Chain\n"
        f"  [B] Cross-chain   Relay / Across / LayerZero ke 75+ chain lain",
        title="[bold white] ARBITRAGE BOT ",
        border_style="cyan",
        padding=(0, 2),
    ))
    console.print()


def _make_dashboard(
    active_chains: list[dict],
    sc_opps: list[dict],
    instant_opps: list[dict],
    rebalance_opps: list[dict],
    dry_run: bool,
    eth_balance_wei: int,
    cycle_ms: int,
    last_exec: Optional[dict],
) -> "Group":
    """
    Build a Rich renderable Group (tidak print langsung).
    Dipanggil oleh Live.update() agar dashboard refresh in-place.
    """
    from rich.console import Group as RichGroup

    eth       = eth_balance_wei / 1e18
    eth_price = get_eth_price_usd()
    capital   = eth * eth_price if eth_price > 0 else 0.0
    price_age = get_eth_price_age_sec()
    uptime    = int(time.time() - _session_stats["start_time"])
    h, m, s   = uptime // 3600, (uptime % 3600) // 60, uptime % 60
    now       = time.strftime("%H:%M:%S")

    mode_str  = "[black on yellow] DRY-RUN [/]" if dry_run else "[bold white on red] LIVE TRADING [/]"
    cap_color = "red" if capital < 2.0 else ("yellow" if capital < 5.0 else "green")

    realized  = _session_stats["realized_profit_usd"]
    wins      = _session_stats["wins"]
    losses    = _session_stats["losses"]
    total_tr  = wins + losses
    win_rate  = (wins / total_tr * 100) if total_tr else 0.0
    pnl_color = "bold green" if realized >= 0 else "bold red"

    renderables = []

    # ── Status bar ───────────────────────────────────────────────────────
    from core.lifi_client import is_rate_limited_for, get_rate_limit_remaining_sec
    rate_limited = is_rate_limited_for({})  # check without key bypass
    rate_info = f"  [red]RATE LIMITED {get_rate_limit_remaining_sec()//60}m[/]" if rate_limited else ""
    price_health = "green" if price_age < 15 else ("yellow" if price_age < 60 else "red")

    status_grid = Table.grid(padding=(0, 2), expand=True)
    for _ in range(5):
        status_grid.add_column(justify="left")
    status_grid.add_row(
        f"[bold white]{now}[/]  {mode_str}{rate_info}",
        f"Modal: [{cap_color}]{eth:.5f} ETH[/]  [{cap_color}]${capital:.3f}[/]",
        f"ETH/USD: [cyan]${eth_price:,.2f}[/] [{price_health}]({price_age:.0f}s)[/]",
        f"Chains: [cyan]{len(active_chains)}[/]  Cycle: [dim]{cycle_ms}ms[/]",
        f"Uptime [dim]{h:02d}:{m:02d}:{s:02d}[/]",
    )
    renderables.append(Panel(
        status_grid, box=box.HEAVY, border_style="blue", padding=(0, 1),
        title="[bold white] ARBITRAGE BOT — Robinhood Chain (4663) [/]",
        title_align="left",
    ))

    # ── Panel Untung/Rugi (P&L) ─────────────────────────────────────────
    pnl_grid = Table.grid(padding=(0, 3), expand=True)
    for _ in range(6):
        pnl_grid.add_column(justify="left")
    best  = _session_stats["best_trade_usd"]
    worst = _session_stats["worst_trade_usd"]
    wr_color = "green" if win_rate >= 60 else ("yellow" if win_rate >= 40 else "red")
    pnl_grid.add_row(
        f"P&L Realisasi\n[{pnl_color}]{realized:+.5f}[/]",
        f"Estimasi Sesi\n[cyan]{_session_stats['total_profit_usd']:+.5f}[/]",
        f"Menang / Kalah\n[green]{wins}[/] / [red]{losses}[/]",
        f"Win Rate\n[{wr_color}]{win_rate:.0f}%[/]",
        f"Trade Terbaik\n[green]{best:+.5f}[/]",
        f"Trade Terburuk\n[red]{worst:+.5f}[/]",
    )
    renderables.append(Panel(
        pnl_grid, box=box.ROUNDED, border_style=("green" if realized >= 0 else "red"),
        title="[bold] UNTUNG / RUGI (USD) [/]", title_align="left", padding=(0, 1),
    ))

    # ── Statistik scanning ──────────────────────────────────────────────
    scan_grid = Table.grid(padding=(0, 4), expand=True)
    for _ in range(4):
        scan_grid.add_column(justify="left")
    scan_grid.add_row(
        f"Siklus scan: [cyan]{_session_stats['cycles']}[/]",
        f"Peluang ditemukan  SC:[cyan]{_session_stats['sc_opps_found']}[/]  CC:[cyan]{_session_stats['cc_opps_found']}[/]",
        f"Eksekusi: [cyan]{_session_stats['execs_attempted']}[/]  Sukses:[green]{_session_stats['execs_success']}[/]",
        f"Total gas terpakai: [dim]${_session_stats['total_gas_spent_usd']:.4f}[/]",
    )
    renderables.append(Panel(
        scan_grid, box=box.SIMPLE, border_style="dim",
        title="[dim] Statistik Scan ", title_align="left", padding=(0, 1),
    ))

    # ── [A] Single-chain arb ─────────────────────────────────────────────
    sc_table = Table(
        box=box.SIMPLE_HEAD, show_header=True,
        header_style="bold cyan", padding=(0, 1), expand=True,
    )
    sc_table.add_column("#",          style="dim",         width=3, justify="right")
    sc_table.add_column("Token",      style="bold white",  width=8)
    sc_table.add_column("Chain",      style="yellow",      width=10)
    sc_table.add_column("Contract Address", style="cyan", min_width=42, overflow="fold")
    sc_table.add_column("Beli @",     style="yellow",      width=10)
    sc_table.add_column("Jual @",     style="yellow",      width=10)
    sc_table.add_column("Modal",      style="dim",         width=9,  justify="right")
    sc_table.add_column("Net Profit", style="bold",        width=13, justify="right")
    sc_table.add_column("Spread",     width=9,             justify="right")
    sc_table.add_column("Gas",        style="dim",         width=9,  justify="right")

    if sc_opps:
        for i, o in enumerate(sc_opps[:8], 1):
            ca = o.get("token_address", "")
            net = o["net_profit_usd"]
            net_c = "bold green" if net >= 0 else "bold red"
            spread = o["spread_pct"]
            sp_c = "green" if spread >= 0 else "red"
            sc_table.add_row(
                str(i),
                o["symbol"],
                o.get("chain_name", str(o.get("chain_id", ""))),
                ca,  # full CA
                o["buy_dex"], o["sell_dex"],
                f"${o.get('trade_size_usd', 0):.3f}",
                f"[{net_c}]{net:+.5f}[/]",
                f"[{sp_c}]{spread:+.3f}%[/]",
                f"${o.get('total_gas_usd', 0):.4f}",
            )
    else:
        sc_table.add_row(
            "", "[dim]--[/]", "[dim]--[/]", "[dim]menunggu peluang…[/]", "[dim]--[/]",
            "[dim]--[/]", "[dim]--[/]", "[dim]--[/]", "[dim]--[/]", "[dim]--[/]",
        )
    renderables.append(Panel(
        sc_table,
        title=f"[bold cyan] [A] SINGLE-CHAIN  ·  ETH → token → ETH (multi-chain)  ·  "
              f"[green]{len(sc_opps)}[/] peluang [/]",
        title_align="left",
        border_style="cyan", padding=(0, 0),
    ))

    # ── [B] Cross-chain arb ──────────────────────────────────────────────
    cc_table = Table(
        box=box.SIMPLE_HEAD, show_header=True,
        header_style="bold magenta", padding=(0, 1), expand=True,
    )
    cc_table.add_column("#",           style="dim",         width=3, justify="right")
    cc_table.add_column("Token",       style="bold white",  width=8)
    cc_table.add_column("Chain Asal",  style="yellow",      width=12)
    cc_table.add_column("CA (Source Chain)",  style="magenta", min_width=42, overflow="fold")
    cc_table.add_column("CA (Robinhood Chain)", style="cyan",  min_width=42, overflow="fold")
    cc_table.add_column("Bridge",      style="yellow",      width=18)
    cc_table.add_column("Spread",      width=9,  justify="right")
    cc_table.add_column("Net Profit",  style="bold",        width=13, justify="right")
    cc_table.add_column("Gas+Fee",     style="dim",         width=9,  justify="right")

    if instant_opps:
        for i, o in enumerate(instant_opps[:5], 1):
            tier   = o.get("route", {}).get("tier", "instant")
            tier_c = "green" if tier == "instant" else "yellow"
            fd     = o.get("fee_details", {})
            tfee   = fd.get("gas_cost_usd", 0) + fd.get("bridge_fee_usd", 0)
            pair   = o.get("pair", {})
            ca_src = pair.get("address_src", "")
            ca_rh  = pair.get("address_rh", "")
            chain_name = o.get("chain_name", str(o["chain_id"]))
            net = o["net_profit_usd"]
            net_c = "bold green" if net >= 0 else "bold red"
            spread = o["spread_pct"]
            sp_c = "green" if spread >= 0 else "red"
            cc_table.add_row(
                str(i),
                o["symbol"],
                f"[yellow]{chain_name}[/]\n[dim]id:{o['chain_id']}[/]",
                ca_src,
                ca_rh,
                f"[{tier_c}]{o.get('bridge_tool_display', o.get('bridge_tool', '?'))}[/]",
                f"[{sp_c}]{spread:+.3f}%[/]",
                f"[{net_c}]{net:+.4f}[/]",
                f"${tfee:.4f}",
            )
    else:
        cc_table.add_row(
            "", "[dim]--[/]", "[dim]--[/]", "[dim]menunggu peluang…[/]", "[dim]--[/]",
            "[dim]--[/]", "[dim]--[/]", "[dim]--[/]", "[dim]--[/]",
        )

    rbl = ""
    if rebalance_opps:
        rbl = "  [dim]slow: " + "  ".join(
            f"{o['symbol']}@{o['chain_id']} {o['spread_pct']:+.2f}%"
            for o in rebalance_opps[:4]
        ) + "[/]"

    renderables.append(Panel(
        cc_table,
        title=f"[bold magenta] [B] CROSS-CHAIN  ·  token antar-chain → Robinhood Chain  ·  "
              f"[green]{len(instant_opps)}[/] instant, [yellow]{len(rebalance_opps)}[/] lambat [/]",
        title_align="left",
        subtitle=rbl,
        border_style="magenta", padding=(0, 0),
    ))

    # ── Eksekusi terakhir ────────────────────────────────────────────────
    if last_exec:
        sv     = last_exec.get("status", "?")
        pnl    = last_exec.get("actual_profit_usd",
                               last_exec.get("recheck_profit_usd", 0))
        etype  = last_exec.get("type", "?")
        sym    = last_exec.get("symbol", "?")
        bdex   = last_exec.get("buy_dex", "")
        sdex   = last_exec.get("sell_dex", "")
        txh    = last_exec.get("leg1_hash", last_exec.get("tx_hash", ""))
        reason = last_exec.get("reason", "")
        pnl_c  = "bold green" if pnl >= 0 else "bold red"
        ok_c   = "green" if sv in ("success", "dry_run", "submitted") else "red"

        txt = (
            f"  Status: [{ok_c}]{sv.upper()}[/]   Tipe: [bold]{etype}[/]   "
            f"Token: [bold]{sym}[/]"
        )
        if bdex:
            txt += f"   Rute: {bdex} → {sdex}"
        if txh:
            txt += f"   [dim]Tx: {txh[:18]}…[/]"
        if reason and sv not in ("success", "dry_run", "submitted"):
            txt += f"   [dim]({reason})[/]"
        txt += f"\n  P&L trade: [{pnl_c}]{pnl:+.6f} USD[/]"

        renderables.append(Panel(
            txt, title="[bold] Eksekusi Terakhir ", title_align="left",
            border_style=ok_c, padding=(0, 2),
        ))

    # ── Log aktivitas terbaru ─────────────────────────────────────────────
    from logger import get_recent_logs
    _LEVEL_STYLE = {
        50: "bold red", 40: "red", 30: "yellow", 20: "white", 10: "dim",
    }
    log_lines = get_recent_logs(10)
    log_txt = Text()
    if log_lines:
        for levelno, module, msg in log_lines:
            style = _LEVEL_STYLE.get(levelno, "white")
            log_txt.append(msg + "\n", style=style)
    else:
        log_txt.append("menunggu aktivitas…", style="dim")
    renderables.append(Panel(
        log_txt, title="[bold] Log Aktivitas Terbaru ", title_align="left",
        border_style="dim", padding=(0, 1),
    ))

    return RichGroup(*renderables)


# Handle Live global — di-set di main_loop() supaya dashboard refresh in-place
# tanpa flicker dan tanpa saling menimpa dengan log.
_live = None  # type: ignore


def _build_dashboard(
    active_chains: list[dict],
    sc_opps: list[dict],
    instant_opps: list[dict],
    rebalance_opps: list[dict],
    dry_run: bool,
    eth_balance_wei: int,
    cycle_ms: int,
    last_exec: Optional[dict],
) -> None:
    """Refresh dashboard in-place via Rich Live (fallback: clear+print)."""
    renderable = _make_dashboard(
        active_chains, sc_opps, instant_opps, rebalance_opps,
        dry_run, eth_balance_wei, cycle_ms, last_exec,
    )
    if _live is not None:
        _live.update(renderable, refresh=True)
    else:
        import os as _os
        _os.system("cls" if _os.name == "nt" else "clear")
        console.print(renderable)


async def _get_eth_balance(wallet: WalletManager, chain_id: int) -> int:
    try:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, wallet.get_balance_wei, chain_id)
    except Exception as e:
        log.debug(f"[main] Balance fetch error: {e}")
        return 0


async def _run_cross_chain_scan(
    config: dict,
    chains: list[dict],
    chain_token_map: dict,
    eth_balance_wei: int,
    dynamic_trade_usd: float,
    robinhood_chain_id: int,
) -> tuple[list[dict], list[dict]]:
    """Run cross-chain opportunity scan. Returns (instant_opps, rebalance_opps).
    
    Streaming: hasil langsung dikumpulkan begitu selesai, tidak tunggu semua.
    Priority chains (Arbitrum, Base, OP, Scroll, dll) di-scan lebih dulu.
    """
    instant_opps: list[dict] = []
    rebalance_opps: list[dict] = []
    sem = asyncio.Semaphore(4)  # naikkan dari 2 ke 4 untuk lebih cepat

    # Buat lookup chain_id -> chain_name dari discovery
    chain_name_map: dict[int, str] = {
        c["chain_id"]: c.get("name", str(c["chain_id"])) for c in chains
    }

    # Priority chains — scan lebih dulu karena lebih liquid dan bridge lebih mature
    PRIORITY_CHAINS = {1, 42161, 8453, 10, 137, 56, 43114, 534352, 324, 59144}

    async def evaluate_pair(chain_id: int, pair: dict) -> Optional[dict]:
        async with sem:
            symbol = pair.get("symbol", "")
            decimals = pair.get("decimals", 18)

            for direction in ("rh_to_src", "src_to_rh"):
                # Untuk rh_to_src: kita punya ETH di RH, beli token di RH, bridge ke chain lain
                # Untuk src_to_rh: kita perlu token di chain source — skip kalau tidak punya
                # LI.FI src_to_rh butuh token di source chain, yang tidak kita miliki
                # Sementara fokus ke rh_to_src dulu
                if direction == "src_to_rh":
                    # Hanya boleh kalau token-nya adalah native ETH/WETH di source
                    # (karena kita bisa bridge ETH dari RH ke sana)
                    addr_src = pair.get("address_src", "")
                    NATIVE_ADDRS = {
                        "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                        "0x0000000000000000000000000000000000000000",
                        "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",  # WETH ETH mainnet
                        "0x82af49447d8a07e3bd95bd0d56f35241523fbab1",  # WETH Arbitrum
                        "0x4200000000000000000000000000000000000006",  # WETH Base/OP
                        "0x5300000000000000000000000000000000000004",  # WETH Scroll
                    }
                    if addr_src.lower() not in NATIVE_ADDRS:
                        continue  # skip non-ETH src_to_rh — kita tidak punya token itu

                hint_price = float(
                    pair.get("price_usd_src" if direction == "src_to_rh" else "price_usd_rh") or 1.0
                )
                trade_usd = min(dynamic_trade_usd, _QUOTE_AMOUNT_USD)
                trade_amount_raw = _usd_to_token_units(trade_usd, hint_price, decimals)
                if trade_amount_raw <= 0:
                    continue

                route = await get_best_route(config, chain_id, pair, trade_amount_raw, direction=direction)
                if route is None:
                    continue

                fee_result = calculate_net_profit(config, chain_id, symbol, route, trade_usd)
                if not fee_result["meets_threshold"]:
                    continue

                gas_usd = route.get("gas_cost_usd", 0.0)
                ok, cap_reason = check_capital_sufficient(config, eth_balance_wei, gas_usd)
                if not ok:
                    log.debug(f"[main] {symbol} capital check failed: {cap_reason}")
                    continue

                is_safe, reason = await filter_pair(config, chain_id, pair, route)
                if not is_safe:
                    log.info(f"[main] {symbol} chain {chain_id} blocked: {reason}")
                    continue

                log_opportunity({
                    "chain_from": chain_id if direction == "src_to_rh" else robinhood_chain_id,
                    "chain_to": robinhood_chain_id if direction == "src_to_rh" else chain_id,
                    "token_symbol": symbol,
                    "token_address_from": pair.get("address_src" if direction == "src_to_rh" else "address_rh", ""),
                    "token_address_to": pair.get("address_rh" if direction == "src_to_rh" else "address_src", ""),
                    "spread_pct": fee_result["spread_pct"],
                    "estimated_profit_usd": fee_result["net_profit_usd"],
                    "bridge_route": route.get("tool", ""),
                    "bridge_fee_usd": route.get("bridge_fee_usd", 0),
                    "gas_fee_usd": route.get("gas_cost_usd", 0),
                    "category": route.get("category", "slow"),
                    "action_taken": "pending",
                    "eth_price_at_scan": get_eth_price_usd(),
                })

                return {
                    "chain_id": chain_id,
                    "chain_name": chain_name_map.get(chain_id, str(chain_id)),
                    "symbol": symbol,
                    "pair": pair,
                    "route": route,
                    "bridge_tool": route.get("tool", ""),
                    "bridge_tool_display": route.get("tool_display", ""),
                    "direction": direction,
                    "category": route.get("category", "slow"),
                    "spread_pct": fee_result["spread_pct"],
                    "net_profit_usd": fee_result["net_profit_usd"],
                    "estimated_profit_usd": fee_result["net_profit_usd"],
                    "from_amount_raw": trade_amount_raw,
                    "trade_usd": trade_usd,
                    "fee_details": fee_result,
                }

            return None  # kedua arah tidak menguntungkan

    # Urutkan: priority chains dulu, lalu yang lain
    # Batasi ke MAX_PAIRS_PER_CYCLE untuk jaga scan tetap cepat
    MAX_PAIRS_PER_CYCLE = 40

    all_pairs = [
        (chain_id, pair)
        for chain_id, pairs in chain_token_map.items()
        for pair in pairs
    ]
    priority = [(cid, p) for cid, p in all_pairs if cid in PRIORITY_CHAINS]
    others   = [(cid, p) for cid, p in all_pairs if cid not in PRIORITY_CHAINS]

    # Acak others agar berbeda tiap siklus (rotasi coverage)
    import random
    random.shuffle(others)
    ordered = priority[:MAX_PAIRS_PER_CYCLE] + others[:max(0, MAX_PAIRS_PER_CYCLE - len(priority))]

    log.debug(f"[main] CC scan: {len(ordered)} pairs (dari {len(all_pairs)} total, priority={len(priority)})")

    tasks = [evaluate_pair(cid, pair) for cid, pair in ordered]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for r in results:
        if isinstance(r, Exception) or r is None:
            continue
        if r["category"] == "instant":
            instant_opps.append(r)
        else:
            rebalance_opps.append(r)

    instant_opps.sort(key=lambda x: x["net_profit_usd"], reverse=True)
    rebalance_opps.sort(key=lambda x: x["spread_pct"], reverse=True)
    return instant_opps, rebalance_opps


async def _refresh_token_map_bg(config: dict, chains: list[dict]) -> None:
    """Refresh cross-chain token map di background tanpa block siklus scan."""
    global _cross_chain_token_map_cache, _cross_chain_token_map_fetched_at
    try:
        new_map = await scan_token_pairs(config, chains)
        if new_map:
            _cross_chain_token_map_cache = new_map
            _cross_chain_token_map_fetched_at = time.time()
            total = sum(len(v) for v in new_map.values())
            log.info(f"[main] Token map refreshed: {total} pairs di {len(new_map)} chains")
    except Exception as e:
        log.warning(f"[main] Token map refresh error: {e}")


async def scan_and_act(
    config: dict,
    wallet: WalletManager,
    last_exec: Optional[dict],
) -> tuple[int, Optional[dict]]:
    """
    One full scan-act cycle. Runs Strategy A and B in parallel.
    Returns (elapsed_ms, execution_result_or_None).
    """
    t0 = time.time()
    dry_run: bool = config.get("dry_run", True)
    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]

    # -- Capital check ----------------------------------------------------
    eth_balance_wei = await _get_eth_balance(wallet, robinhood_chain_id)
    eth_price = get_eth_price_usd()
    capital_usd = get_capital_usd(eth_balance_wei)

    reserve_eth: float = config.get("capital_reserve_eth", 0.0003)
    reserve_usd = reserve_eth * eth_price if eth_price > 0 else 0
    spendable_usd = max(0.0, capital_usd - reserve_usd)
    dynamic_trade_usd = min(spendable_usd * 0.80, config.get("max_trade_size_usd", 8))

    if dynamic_trade_usd < 0.30:
        log.warning(f"[main] Capital rendah (${capital_usd:.4f}) -- menunggu...")
        cycle_ms = int((time.time() - t0) * 1000)
        _session_stats["cycles"] += 1
        _build_dashboard([], [], [], [], dry_run, eth_balance_wei, cycle_ms, last_exec)
        return cycle_ms, None

    # -- Discover chains + token map (needed for both strategies) ---------
    chains, chain_token_map = await asyncio.gather(
        discover_chains(config),
        _get_rh_token_list(config),
    )

    if not chains:
        log.warning("[main] No chains discovered.")
        return int((time.time() - t0) * 1000), None

    # -- Cross-chain token map: pakai cache, refresh setiap 30 menit -----
    global _cross_chain_token_map_cache, _cross_chain_token_map_fetched_at
    cache_age = time.time() - _cross_chain_token_map_fetched_at
    if cache_age > _CROSS_CHAIN_TOKEN_MAP_TTL and _cross_chain_token_map_cache:
        # Cache kadaluarsa — refresh di background, pakai yang lama dulu
        log.debug("[main] Token map cache stale, scheduling refresh...")
        asyncio.create_task(_refresh_token_map_bg(config, chains))
    cross_chain_token_map = _cross_chain_token_map_cache  # bisa {} kalau warmup belum selesai

    # -- Run Strategy A dan B dengan live dashboard update tiap 5s ------
    w3 = wallet.get_web3(robinhood_chain_id)

    # Cross-chain dimatikan secara default: biaya bridge (~$1.15) selalu jauh
    # lebih besar dari profit yang mungkin (~$0.12) untuk modal kecil, dan
    # scan-nya boros rate-limit LI.FI (429). Fokus penuh ke single-chain di RH.
    enable_cc: bool = config.get("enable_cross_chain", False)

    # Jalankan scan paralel + live update dashboard
    sc_task = asyncio.create_task(scan_single_chain_arb(config, w3, chain_token_map, wallet))
    cc_task = None
    if enable_cc:
        cc_task = asyncio.create_task(_run_cross_chain_scan(
            config, chains, cross_chain_token_map,
            eth_balance_wei, dynamic_trade_usd, robinhood_chain_id,
        ))

    sc_opps: list[dict] = []
    instant_opps: list[dict] = []
    rebalance_opps: list[dict] = []

    # Poll berkala untuk update dashboard live selama scan berjalan
    while not sc_task.done() or (cc_task is not None and not cc_task.done()):
        await asyncio.sleep(2)
        _build_dashboard(
            chains, sc_opps, instant_opps, rebalance_opps,
            dry_run, eth_balance_wei,
            int((time.time() - t0) * 1000), last_exec,
        )

    # Ambil hasil final
    try:
        sc_opps = sc_task.result() if not sc_task.exception() else []
    except Exception as e:
        log.warning(f"[main] SC scan error: {e}")
        sc_opps = []
    if cc_task is not None:
        try:
            cc_result = cc_task.result() if not cc_task.exception() else ([], [])
            instant_opps, rebalance_opps = cc_result
        except Exception as e:
            log.warning(f"[main] CC scan error: {e}")
            instant_opps, rebalance_opps = [], []

    cycle_ms = int((time.time() - t0) * 1000)
    _session_stats["cycles"] += 1
    _session_stats["sc_opps_found"] += len(sc_opps)
    _session_stats["cc_opps_found"] += len(instant_opps)
    _build_dashboard(
        chains, sc_opps, instant_opps, rebalance_opps,
        dry_run, eth_balance_wei, cycle_ms, last_exec,
    )

    # -- Execute: Strategy A first (single-chain, higher priority) --------
    exec_result = None

    if sc_opps:
        top_sc = sc_opps[0]
        log.info(
            f"[main] {'[DRY-RUN] ' if dry_run else '[EXEC] '}"
            f"[A] Single-chain: ETH->{top_sc['symbol']} "
            f"beli@{top_sc['buy_dex']} jual@{top_sc['sell_dex']} "
            f"net=+${top_sc['net_profit_usd']:.5f}"
        )
        _session_stats["execs_attempted"] += 1
        exec_result = await execute_single_chain_arb(config, wallet, top_sc)
        if exec_result:
            status = exec_result.get("status", "")
            if status in ("success", "dry_run"):
                _session_stats["execs_success"] += 1
                _session_stats["total_profit_usd"] += top_sc.get("net_profit_usd", 0)
                # Realized P&L: pakai actual di live, recheck/estimasi di dry-run
                realized = exec_result.get(
                    "actual_profit_usd",
                    exec_result.get("recheck_profit_usd", top_sc.get("net_profit_usd", 0)),
                )
                _record_trade_pnl(realized, exec_result.get("total_gas_usd", 0))

    elif instant_opps:
        top_cc = instant_opps[0]
        quote_fetched = top_cc.get("route", {}).get("fetched_at", time.time())
        quote_age = time.time() - quote_fetched
        max_age = config.get("scan_interval_seconds", 60) * 5  # 5 siklus toleransi
        if quote_age > max_age:
            log.warning(
                f"[main] Quote {top_cc['symbol']} sudah {quote_age:.0f}s -- skip stale"
            )
        else:
            log.info(
                f"[main] {'[DRY-RUN] ' if dry_run else '[EXEC] '}"
                f"[B] Cross-chain: {top_cc['symbol']} "
                f"chain {top_cc['chain_id']} -> RH  "
                f"net=+${top_cc['net_profit_usd']:.4f}  "
                f"via {top_cc['bridge_tool_display']}"
            )
            _session_stats["execs_attempted"] += 1
            exec_result = await execute_opportunity(config, wallet, top_cc)
            if exec_result:
                status = exec_result.get("status", "")
                if status in ("submitted", "dry_run"):
                    _session_stats["execs_success"] += 1
                    # Pakai net_profit dari fee_calculator (sudah dikurangi semua fee)
                    _session_stats["total_profit_usd"] += top_cc.get("net_profit_usd", 0)
                    realized = exec_result.get(
                        "actual_profit_usd", top_cc.get("net_profit_usd", 0)
                    )
                    _record_trade_pnl(realized, exec_result.get("gas_cost_usd", 0))

    return cycle_ms, exec_result


async def _get_rh_token_list(config: dict) -> list[dict]:
    """
    Ambil semua token yang ada di Robinhood Chain.
    ETH adalah modal -- bot akan coba beli tiap token ini dengan ETH,
    lalu jual di DEX lain untuk dapat ETH lebih banyak.
    """
    from core.token_scanner import _fetch_lifi_tokens_for_chain, _apply_safe_tokens_filter

    chain_id     = config["robinhood_chain"]["chain_id"]
    lifi_api_base = config["lifi_api_base"]
    safe_mode    = config.get("safe_tokens_only_mode", True)
    whitelist    = config.get("safe_tokens_whitelist", [])

    try:
        tokens = await _fetch_lifi_tokens_for_chain(config, chain_id)
        if safe_mode:
            tokens = _apply_safe_tokens_filter(tokens, whitelist)

        result = []
        for t in tokens:
            addr  = t.get("address", "")
            sym   = t.get("symbol", "")
            price = float(t.get("priceUSD", 0) or 0)
            dec   = int(t.get("decimals", 18))
            # Skip native token placeholder — bukan ERC-20, tidak bisa di-swap
            if addr.lower() in (
                "0x0000000000000000000000000000000000000000",
                "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            ):
                continue
            if addr and sym and price > 0:
                result.append({
                    "symbol":      sym,
                    "address_rh":  addr,
                    "decimals":    dec,
                    "price_usd_rh": price,
                })

        log.info(f"[main] {len(result)} token tersedia di Robinhood Chain untuk di-scan.")
        return result

    except Exception as e:
        log.warning(f"[main] Gagal fetch token list RH Chain: {e}")
        return []


async def main_loop() -> None:
    config = load_config()

    if not config.get("dry_run", True):
        if not os.environ.get("ARB_PRIVATE_KEY"):
            log.error("ARB_PRIVATE_KEY not set. Cannot run in live mode.")
            sys.exit(1)
        log.warning("[LIVE TRADING MODE ACTIVE] Pastikan wallet dan RPC sudah benar.")

    # Pastikan rpc_url dari .env masuk ke config jika settings kosong
    rpc_from_env = os.environ.get("RPC_CHAIN_4663", "")
    if rpc_from_env and not config["robinhood_chain"].get("rpc_url"):
        config["robinhood_chain"]["rpc_url"] = rpc_from_env

    # Inject LI.FI API key dari .env jika ada
    from core.lifi_client import _get_api_key, _reset_rate_limit
    lifi_key = _get_api_key(config)
    if lifi_key:
        log.info(f"[main] LI.FI API key found: {lifi_key[:8]}... (rate limit bypassed)")
        _reset_rate_limit()
    else:
        log.warning("[main] No LI.FI API key — add LIFI_API_KEY or LIFI_NEXLINK_API_KEY to .env")

    wallet = WalletManager(config)
    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]

    # Warm-up
    log.info("[main] Warming up price feed...")
    await refresh_eth_price(config)
    eth_balance_wei = await _get_eth_balance(wallet, robinhood_chain_id)
    _banner(config, eth_balance_wei)

    # Pre-load cross-chain token map di background (tidak block startup)
    async def _warmup_token_map():
        global _cross_chain_token_map_cache, _cross_chain_token_map_fetched_at
        try:
            log.info("[main] Pre-loading cross-chain token map...")
            chains = await discover_chains(config)
            _cross_chain_token_map_cache = await scan_token_pairs(config, chains)
            _cross_chain_token_map_fetched_at = time.time()
            total = sum(len(v) for v in _cross_chain_token_map_cache.values())
            log.info(f"[main] Token map ready: {total} pairs di {len(_cross_chain_token_map_cache)} chains")
        except Exception as e:
            log.warning(f"[main] Token map warmup error: {e}")

    # Start background tasks
    enable_cc: bool = config.get("enable_cross_chain", False)
    price_task = asyncio.create_task(start_price_feed(config))
    token_map_task = (
        asyncio.create_task(_warmup_token_map()) if enable_cc else None
    )

    scan_interval: int = config.get("scan_interval_seconds", 5)
    log.info(f"[main] Scan loop every {scan_interval}s. Ctrl+C to stop.")

    if enable_cc:
        # Tunggu token map warmup selesai (maks 120 detik) sebelum mulai scan
        log.info("[main] Menunggu token map warmup...")
        for _ in range(24):  # maks 2 menit
            if _cross_chain_token_map_cache:
                break
            await asyncio.sleep(5)
        if _cross_chain_token_map_cache:
            total = sum(len(v) for v in _cross_chain_token_map_cache.values())
            log.info(f"[main] Token map siap: {total} pairs — mulai scan loop.")
        else:
            log.warning("[main] Token map warmup timeout — mulai scan dengan data kosong.")
    else:
        log.info("[main] Cross-chain OFF — fokus single-chain di Robinhood Chain. Mulai scan.")

    # Aktifkan Rich Live: dashboard refresh in-place, log dialihkan ke panel
    # (bukan tercetak liar ke terminal) supaya tampilan tetap rapi.
    from rich.live import Live
    from logger import set_console_quiet
    global _live

    last_exec: Optional[dict] = None
    set_console_quiet(True)
    try:
        with Live(
            console=console, screen=True, refresh_per_second=4,
            transient=False, redirect_stdout=False, redirect_stderr=False,
        ) as live:
            _live = live
            while True:
                cycle_start = time.time()
                try:
                    _, exec_result = await scan_and_act(config, wallet, last_exec)
                    if exec_result:
                        last_exec = exec_result
                except Exception as e:
                    log.error(f"[main] Scan error: {e}", exc_info=True)

                elapsed = time.time() - cycle_start
                sleep_time = max(0.5, scan_interval - elapsed)
                await asyncio.sleep(sleep_time)

    except KeyboardInterrupt:
        log.info("[main] Shutting down...")
    finally:
        _live = None
        set_console_quiet(False)
        bg_tasks = [price_task] + ([token_map_task] if token_map_task else [])
        for t in bg_tasks:
            t.cancel()
        for t in bg_tasks:
            try:
                await t
            except asyncio.CancelledError:
                pass


if __name__ == "__main__":
    asyncio.run(main_loop())
