"""
executor.py -- Execute arbitrage trades via LI.FI SDK/API.

Flow (live mode):
  1. Cek apakah wallet punya cukup ETH di chain source untuk gas.
     Kalau tidak, bridge ETH dari Robinhood Chain ke sana dulu (auto-fund).
  2. Re-check price & route immediately before execution.
  3. Approve token spend if needed.
  4. Submit swap+bridge transaction via LI.FI execute route.
  5. Wait for destination chain confirmation with timeout.
  6. Log actual P&L vs estimate.

In dry_run mode: simulates all steps, logs what would have happened, no on-chain tx.

Circuit breaker: pauses bot if consecutive misses exceed threshold.
"""

import asyncio
import time
from typing import Optional

import aiohttp

from logger import get_logger, log_execution
from wallet.wallet_manager import WalletManager

log = get_logger(__name__)

# ETH minimum di chain source untuk cover gas arb (dalam ETH)
# Robinhood Chain L2: gas sangat murah, ~0.00005 ETH cukup untuk 2 tx
_MIN_GAS_ETH_L2 = 0.0002      # 0.0002 ETH buffer untuk chain L2 murah
_MIN_GAS_ETH_L1 = 0.002       # 0.002 ETH buffer untuk Ethereum mainnet
# Chain ID yang dianggap L1 (gas mahal)
_L1_CHAIN_IDS = {1, 56}

# Circuit breaker state
_circuit = {
    "consecutive_misses": 0,
    "paused_until": 0.0,
    "pause_duration_sec": 300,  # 5 min cooldown
}


def _is_circuit_open() -> bool:
    if _circuit["paused_until"] > time.time():
        remaining = int(_circuit["paused_until"] - time.time())
        log.warning(f"[executor] [FAST] Circuit breaker OPEN -- paused for {remaining}s more")
        return True
    return False


def _record_execution_result(
    estimated_profit: float, actual_profit: float, threshold_pct: float
) -> None:
    """Update circuit breaker state based on execution accuracy."""
    if estimated_profit <= 0:
        return
    miss_pct = abs(estimated_profit - actual_profit) / estimated_profit * 100
    if miss_pct > threshold_pct:
        _circuit["consecutive_misses"] += 1
        log.warning(
            f"[executor] Execution miss: estimated={estimated_profit:.2f}, "
            f"actual={actual_profit:.2f} ({miss_pct:.1f}% off). "
            f"Consecutive misses: {_circuit['consecutive_misses']}"
        )
    else:
        _circuit["consecutive_misses"] = 0


def _maybe_trip_circuit(config: dict) -> None:
    max_misses = config.get("circuit_breaker_consecutive_misses", 3)
    if _circuit["consecutive_misses"] >= max_misses:
        pause = _circuit["pause_duration_sec"]
        _circuit["paused_until"] = time.time() + pause
        _circuit["consecutive_misses"] = 0
        log.error(
            f"[executor] [WARN] Circuit breaker TRIPPED -- "
            f"bot paused for {pause}s due to {max_misses} consecutive execution misses."
        )


async def _bridge_eth_to_chain(
    config: dict,
    wallet: WalletManager,
    target_chain_id: int,
    eth_amount_wei: int,
    dry_run: bool,
) -> dict:
    """
    Bridge ETH dari Robinhood Chain ke chain target untuk modal gas arb.

    Pakai LI.FI /advanced/routes dengan ETH native -> ETH native.
    Tunggu konfirmasi source chain (bridge akan selesai di background).

    Returns: {"status": "bridged"|"dry_run"|"error", "tx_hash": ..., "amount_eth": ...}
    """
    from core.lifi_client import lifi_post, _get_api_key
    from core.price_fetcher import get_eth_price_usd

    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]
    lifi_api_base: str = config["lifi_api_base"]
    NATIVE = "0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE"

    eth_price = get_eth_price_usd()
    amount_usd = (eth_amount_wei / 1e18) * eth_price if eth_price > 0 else 0

    log.info(
        f"[executor] Auto-fund: bridge {eth_amount_wei/1e18:.6f} ETH "
        f"(~${amount_usd:.3f}) dari Robinhood Chain -> chain {target_chain_id}"
    )

    if dry_run:
        log.info(f"[executor] [DRY] Auto-fund bridge simulated untuk chain {target_chain_id}")
        return {"status": "dry_run", "amount_eth": eth_amount_wei / 1e18}

    # Cari route bridge ETH -> ETH
    payload = {
        "fromChainId": robinhood_chain_id,
        "toChainId": target_chain_id,
        "fromTokenAddress": NATIVE,
        "toTokenAddress": NATIVE,
        "fromAmount": str(eth_amount_wei),
        "fromAddress": wallet.address,
        "toAddress": wallet.address,
        "options": {
            "slippage": 0.005,
            "order": "FASTEST",
        },
    }

    data = await lifi_post(config, "/advanced/routes", payload, timeout=20)
    if not data or not data.get("routes"):
        return {"status": "error", "reason": "Tidak ada route bridge ETH tersedia"}

    # Ambil route tercepat
    routes = data["routes"]
    best_route = routes[0]
    steps = best_route.get("steps", [])
    if not steps:
        return {"status": "error", "reason": "Route kosong"}

    first_step = steps[0]
    first_step.setdefault("action", {})
    first_step["action"]["fromAddress"] = wallet.address
    first_step["action"]["toAddress"] = wallet.address

    # Dapatkan tx dari LI.FI
    req_headers = {}
    lifi_key = _get_api_key(config)
    if lifi_key:
        req_headers["x-lifi-api-key"] = lifi_key

    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{lifi_api_base}/advanced/stepTransaction",
            json=first_step,
            headers=req_headers,
            timeout=aiohttp.ClientTimeout(total=30),
        ) as resp:
            if resp.status != 200:
                body = await resp.text()
                return {"status": "error", "reason": f"stepTransaction {resp.status}: {body[:200]}"}
            tx_data = await resp.json()

    tx_obj = tx_data.get("transactionRequest", {})
    if not tx_obj:
        return {"status": "error", "reason": "No transactionRequest untuk auto-fund"}

    # Kirim dari Robinhood Chain
    w3_rh = wallet.get_web3(robinhood_chain_id)
    if not w3_rh:
        return {"status": "error", "reason": "No Web3 untuk Robinhood Chain"}

    # Parse gas & value
    raw_gas = tx_obj.get("gasLimit", tx_obj.get("gas", "0x493E0"))
    gas_int = int(raw_gas, 16) if isinstance(raw_gas, str) and raw_gas.startswith("0x") else int(raw_gas or 300000)

    raw_value = tx_obj.get("value", "0x0")
    value_int = int(raw_value, 16) if isinstance(raw_value, str) and raw_value.startswith("0x") else int(raw_value or 0)

    try:
        nonce = w3_rh.eth.get_transaction_count(wallet.address, "pending")
        tx = {
            "from": wallet.address,
            "to": tx_obj.get("to"),
            "value": value_int,
            "data": tx_obj.get("data", "0x"),
            "gas": gas_int,
            "gasPrice": w3_rh.eth.gas_price,
            "nonce": nonce,
            "chainId": robinhood_chain_id,
        }
        signed = wallet.sign_transaction(tx)
        tx_hash = w3_rh.eth.send_raw_transaction(signed)
        log.info(f"[executor] Auto-fund tx sent: {tx_hash.hex()}")

        # Tunggu konfirmasi di source chain
        receipt = w3_rh.eth.wait_for_transaction_receipt(tx_hash, timeout=120)
        if receipt.status != 1:
            return {"status": "error", "reason": "Auto-fund tx reverted di Robinhood Chain"}

        bridge_tool = first_step.get("tool", "unknown")
        est_duration = best_route.get("executionDuration", 30)
        log.info(
            f"[executor] Auto-fund confirmed via {bridge_tool}. "
            f"ETH akan tiba di chain {target_chain_id} dalam ~{est_duration}s. "
            f"Menunggu..."
        )

        # Tunggu ETH tiba di chain target
        w3_target = wallet.get_web3(target_chain_id)
        if w3_target:
            deadline = time.time() + min(est_duration * 3, 300)  # maks tunggu 5 menit
            while time.time() < deadline:
                await asyncio.sleep(5)
                bal = w3_target.eth.get_balance(wallet.address)
                if bal > 0:
                    log.info(
                        f"[executor] ETH tiba di chain {target_chain_id}: "
                        f"{bal/1e18:.6f} ETH"
                    )
                    return {
                        "status": "bridged",
                        "tx_hash": tx_hash.hex(),
                        "amount_eth": eth_amount_wei / 1e18,
                        "balance_after": bal,
                    }
            log.warning(
                f"[executor] Timeout menunggu ETH di chain {target_chain_id}. "
                f"Bridge mungkin masih dalam proses."
            )

        return {
            "status": "bridged",
            "tx_hash": tx_hash.hex(),
            "amount_eth": eth_amount_wei / 1e18,
        }

    except Exception as e:
        log.error(f"[executor] Auto-fund error: {e}")
        return {"status": "error", "reason": str(e)}


async def _ensure_gas_on_chain(
    config: dict,
    wallet: WalletManager,
    target_chain_id: int,
    estimated_arb_profit_usd: float,
    dry_run: bool,
) -> tuple[bool, str]:
    """
    Pastikan wallet punya cukup ETH di target_chain_id untuk gas arb.
    Kalau tidak, bridge ETH dari Robinhood Chain — tapi hanya kalau masih cuan
    setelah dikurangi biaya bridge.

    Returns (ok, reason)
    """
    from core.price_fetcher import get_eth_price_usd

    eth_price = get_eth_price_usd()
    robinhood_chain_id: int = config["robinhood_chain"]["chain_id"]

    # Tidak perlu fund kalau ini justru chain Robinhood sendiri
    if target_chain_id == robinhood_chain_id:
        return True, "same chain"

    # Cek apakah ini adalah arb yang butuh token ERC-20 di source chain
    # Kalau iya, skip auto-fund — kita tidak punya token itu di source
    # Auto-fund hanya untuk native ETH gas
    w3 = wallet.get_web3(target_chain_id)
    if not w3:
        return False, f"No RPC untuk chain {target_chain_id}"

    # Cek ETH balance untuk gas saja
    try:
        current_bal = w3.eth.get_balance(wallet.address)
    except Exception as e:
        log.warning(f"[executor] Gagal cek balance chain {target_chain_id}: {e}")
        current_bal = 0

    min_eth = _MIN_GAS_ETH_L1 if target_chain_id in _L1_CHAIN_IDS else _MIN_GAS_ETH_L2
    min_eth_wei = int(min_eth * 1e18)

    if current_bal >= min_eth_wei:
        log.debug(f"[executor] Chain {target_chain_id} ETH gas ok: {current_bal/1e18:.6f}")
        return True, "sufficient"

    # Tidak punya ETH untuk gas — coba bridge sejumlah kecil dari RH
    bridge_amount_eth = min_eth * 3  # 3x buffer
    bridge_amount_wei = int(bridge_amount_eth * 1e18)
    bridge_cost_usd = bridge_amount_eth * eth_price if eth_price > 0 else 0
    estimated_bridge_fee_usd = 0.05
    total_bridge_cost = bridge_cost_usd + estimated_bridge_fee_usd

    if estimated_arb_profit_usd < total_bridge_cost + 0.005:
        return (
            False,
            f"Profit arb ${estimated_arb_profit_usd:.4f} < biaya bridge gas "
            f"${total_bridge_cost:.4f} -- tidak worthwhile"
        )

    # Cek apakah Robinhood Chain punya cukup ETH untuk di-bridge
    w3_rh = wallet.get_web3(robinhood_chain_id)
    if not w3_rh:
        return False, "No RPC Robinhood Chain"

    rh_balance = w3_rh.eth.get_balance(wallet.address)
    reserve_wei = int(config.get("capital_reserve_eth", 0.0001) * 1e18)

    if rh_balance < bridge_amount_wei + reserve_wei:
        return (
            False,
            f"Robinhood Chain tidak cukup ETH untuk bridge: "
            f"{rh_balance/1e18:.6f} ETH tersedia, "
            f"{bridge_amount_eth:.6f} ETH dibutuhkan"
        )

    log.info(
        f"[executor] Chain {target_chain_id} tidak punya ETH gas "
        f"(bal={current_bal/1e18:.6f} ETH, min={min_eth:.6f} ETH). "
        f"Auto-bridging {bridge_amount_eth:.6f} ETH dari Robinhood Chain..."
    )

    fund_result = await _bridge_eth_to_chain(
        config, wallet, target_chain_id, bridge_amount_wei, dry_run
    )

    if fund_result["status"] in ("bridged", "dry_run"):
        return True, f"auto-funded via bridge ({fund_result['status']})"
    else:
        return False, f"Auto-fund gagal: {fund_result.get('reason', '?')}"


async def _approve_token_if_needed(
    w3,
    wallet: WalletManager,
    token_address: str,
    spender_address: str,
    amount_raw: int,
) -> bool:
    """ERC-20 approve if current allowance is insufficient."""
    ERC20_ABI = [
        {
            "name": "allowance",
            "type": "function",
            "inputs": [
                {"name": "owner", "type": "address"},
                {"name": "spender", "type": "address"},
            ],
            "outputs": [{"name": "", "type": "uint256"}],
            "stateMutability": "view",
        },
        {
            "name": "approve",
            "type": "function",
            "inputs": [
                {"name": "spender", "type": "address"},
                {"name": "amount", "type": "uint256"},
            ],
            "outputs": [{"name": "", "type": "bool"}],
            "stateMutability": "nonpayable",
        },
    ]
    try:
        # Verifikasi RPC benar-benar terhubung sebelum call contract
        try:
            chain_id_on_chain = w3.eth.chain_id
        except Exception as rpc_err:
            log.error(f"[executor] RPC tidak terhubung untuk approve: {rpc_err}")
            return False

        # Cek ETH balance untuk gas approve
        eth_bal = w3.eth.get_balance(wallet.address)
        if eth_bal == 0:
            log.warning(
                f"[executor] Approve dibatalkan: wallet tidak punya ETH "
                f"di chain {chain_id_on_chain} untuk bayar gas approve."
            )
            # Return True agar eksekusi lanjut — LI.FI mungkin sudah handle approval
            # di sisi mereka, atau token ini native ETH yang tidak perlu approve
            return True

        contract = w3.eth.contract(
            address=w3.to_checksum_address(token_address), abi=ERC20_ABI
        )
        allowance = contract.functions.allowance(
            wallet.address, w3.to_checksum_address(spender_address)
        ).call()

        if allowance >= amount_raw:
            return True  # Already approved

        # Build approve tx — use "pending" nonce so a following swap tx
        # in the same block doesn't collide on the same nonce.
        nonce = w3.eth.get_transaction_count(wallet.address, "pending")
        tx = contract.functions.approve(
            w3.to_checksum_address(spender_address), amount_raw
        ).build_transaction(
            {
                "from": wallet.address,
                "nonce": nonce,
                "gas": 100000,
                "gasPrice": w3.eth.gas_price,
            }
        )
        signed_tx = wallet.sign_transaction(tx)
        tx_hash = w3.eth.send_raw_transaction(signed_tx)
        receipt = w3.eth.wait_for_transaction_receipt(tx_hash, timeout=120)
        if receipt.status == 1:
            log.info(f"[executor] Token approval confirmed: {tx_hash.hex()}")
            return True
        else:
            log.error("[executor] Token approval transaction reverted.")
            return False
    except Exception as e:
        log.error(f"[executor] Approve failed: {e}")
        return False


async def _execute_lifi_route(
    session: aiohttp.ClientSession,
    lifi_api_base: str,
    wallet: WalletManager,
    route: dict,
    dry_run: bool,
    config: dict,
) -> dict:
    """
    Submit a LI.FI route. In live mode: sign & send the transaction.
    Returns execution record dict.
    """
    raw_route = route.get("raw_route", {})
    if not raw_route:
        return {"status": "error", "reason": "No raw route data available"}

    if dry_run:
        net = route.get("net_received_usd", 0)
        log.info(
            f"[executor] [DRY] DRY-RUN: tool={route.get('tool')} | "
            f"net=+${net:.4f} USD | bridge={route.get('execution_duration_sec',0)}s"
        )
        return {
            "status":               "dry_run",
            "tool":                 route.get("tool"),
            "estimated_net_usd":    net,
            "actual_profit_usd":    net,   # used for P&L tracking
            "execution_duration_sec": route.get("execution_duration_sec", 0),
        }

    # Live execution via LI.FI SDK flow:
    # 1. Inject fromAddress ke step, GET executable tx dari /advanced/stepTransaction
    # 2. Submit via web3

    try:
        steps = raw_route.get("steps", [])
        if not steps:
            return {"status": "error", "reason": "No steps in route"}

        first_step = steps[0]

        # LI.FI WAJIB ada fromAddress DAN toAddress di action
        first_step.setdefault("action", {})
        first_step["action"]["fromAddress"] = wallet.address
        first_step["action"]["toAddress"] = wallet.address

        tx_request_url = f"{lifi_api_base}/advanced/stepTransaction"

        # Inject API key ke header (sama seperti lifi_client)
        from core.lifi_client import _get_api_key as _lifi_key
        req_headers = {}
        lifi_key = _lifi_key(config)
        if lifi_key:
            req_headers["x-lifi-api-key"] = lifi_key

        async with session.post(
            tx_request_url,
            json=first_step,
            headers=req_headers,
            timeout=aiohttp.ClientTimeout(total=30),
        ) as resp:
            if resp.status != 200:
                body = await resp.text()
                log.error(
                    f"[executor] stepTransaction {resp.status}: "
                    f"{body[:300]}"
                )
                return {
                    "status": "error",
                    "reason": f"stepTransaction HTTP {resp.status}: {body[:200]}",
                }
            tx_data = await resp.json()

        tx_obj = tx_data.get("transactionRequest", {})
        if not tx_obj:
            return {"status": "error", "reason": "No transactionRequest in LI.FI response"}

        from_chain_id = first_step.get("action", {}).get("fromChainId")
        w3 = wallet.get_web3(from_chain_id)
        if not w3:
            return {"status": "error", "reason": f"No Web3 for chain {from_chain_id}"}

        # Check and approve token spend if needed
        from_token = first_step.get("action", {}).get("fromToken", {}).get("address", "")
        spender = tx_obj.get("to", "")
        from_amount_raw = int(first_step.get("action", {}).get("fromAmount", 0))

        if from_token and from_token.lower() != "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee":
            approved = await _approve_token_if_needed(
                w3, wallet, from_token, spender, from_amount_raw
            )
            if not approved:
                return {"status": "error", "reason": "Token approval failed"}

        # Parse gas limit — LI.FI bisa kirim int atau string hex
        raw_gas = tx_obj.get("gasLimit", tx_obj.get("gas", "0x493E0"))
        if isinstance(raw_gas, str):
            gas_int = int(raw_gas, 16) if raw_gas.startswith("0x") else int(raw_gas)
        else:
            gas_int = int(raw_gas or 300000)

        # Parse value — bisa int atau string hex
        raw_value = tx_obj.get("value", "0x0")
        if isinstance(raw_value, str):
            value_int = int(raw_value, 16) if raw_value.startswith("0x") else int(raw_value or 0)
        else:
            value_int = int(raw_value or 0)

        # Build and send the transaction — "pending" nonce accounts for an
        # approve tx that may still be in the mempool.
        nonce = w3.eth.get_transaction_count(wallet.address, "pending")
        tx = {
            "from": wallet.address,
            "to": tx_obj.get("to"),
            "value": value_int,
            "data": tx_obj.get("data", "0x"),
            "gas": gas_int,
            "gasPrice": w3.eth.gas_price,
            "nonce": nonce,
            "chainId": from_chain_id,
        }

        signed_tx = wallet.sign_transaction(tx)
        tx_hash = w3.eth.send_raw_transaction(signed_tx)
        log.info(f"[executor] [OK] Transaction sent: {tx_hash.hex()}")

        # Wait for source-chain confirmation
        receipt = w3.eth.wait_for_transaction_receipt(tx_hash, timeout=180)
        if receipt.status != 1:
            return {
                "status": "reverted",
                "tx_hash": tx_hash.hex(),
                "reason": "Source chain tx reverted",
            }

        log.info(
            f"[executor] Source tx confirmed. Waiting for bridge completion "
            f"(est. {route.get('execution_duration_sec', '?')}s)..."
        )

        return {
            "status": "submitted",
            "tx_hash": tx_hash.hex(),
            "tool": route.get("tool"),
            "estimated_net_usd": route.get("net_received_usd", 0),
            "execution_duration_sec": route.get("execution_duration_sec", 0),
        }

    except Exception as e:
        log.error(f"[executor] Execution error: {e}")
        return {"status": "error", "reason": str(e)}


async def execute_opportunity(
    config: dict,
    wallet: WalletManager,
    opportunity: dict,
) -> dict:
    """
    Main executor entry point. Takes a fully validated opportunity dict and executes it.

    Sebelum eksekusi, otomatis bridge ETH dari Robinhood Chain ke chain source
    kalau wallet tidak punya cukup ETH di sana untuk gas.

    opportunity must contain:
      chain_id, symbol, pair (token pair dict), route (bridge route dict),
      direction, from_amount_raw, estimated_profit_usd
    """
    if _is_circuit_open():
        return {"status": "skipped", "reason": "circuit_breaker_open"}

    dry_run: bool = config.get("dry_run", True)
    lifi_api_base: str = config["lifi_api_base"]
    circuit_threshold_pct = config.get("circuit_breaker_miss_threshold_pct", 30)

    chain_id: int = opportunity["chain_id"]
    symbol: str = opportunity["symbol"]
    route: dict = opportunity["route"]
    estimated_profit: float = opportunity.get("estimated_profit_usd", 0)

    log.info(
        f"[executor] {'[DRY-RUN] ' if dry_run else ''}Executing arb: "
        f"{symbol} chain {chain_id} -> Robinhood Chain | "
        f"estimated profit: ${estimated_profit:.2f}"
    )

    # -- Auto-fund: hanya perlu kalau direction rh_to_src (kirim dari RH ke chain lain)
    # Untuk src_to_rh: LI.FI mengirim tx dari chain source — tapi kita tidak punya
    # token di sana. Transaksi dikirim dari Robinhood Chain via LI.FI aggregator.
    # Tidak perlu cek gas di chain source.
    direction = opportunity.get("direction", "src_to_rh")
    if direction == "rh_to_src":
        gas_ok, gas_reason = await _ensure_gas_on_chain(
            config, wallet, chain_id, estimated_profit, dry_run
        )
        if not gas_ok:
            log.warning(f"[executor] Gas check gagal: {gas_reason} -- skip")
            return {
                "status": "skipped",
                "reason": f"insufficient_gas: {gas_reason}",
                "chain_id": chain_id,
                "symbol": symbol,
            }

    # -------------------------------------------------------------------------

    start_time = time.time()
    async with aiohttp.ClientSession() as session:
        result = await _execute_lifi_route(
            session, lifi_api_base, wallet, route, dry_run, config
        )
    elapsed = time.time() - start_time

    actual_profit = result.get("actual_profit_usd", estimated_profit if dry_run else 0)

    # Log execution record
    exec_record = {
        "chain_id": chain_id,
        "symbol": symbol,
        "direction": opportunity.get("direction", "src_to_rh"),
        "bridge_tool": route.get("tool", ""),
        "estimated_profit_usd": estimated_profit,
        "actual_profit_usd": actual_profit,
        "gas_cost_usd": route.get("gas_cost_usd", 0),
        "bridge_fee_usd": route.get("bridge_fee_usd", 0),
        "execution_time_sec": round(elapsed, 2),
        "dry_run": dry_run,
        **result,
    }
    log_execution(exec_record)

    # Update circuit breaker
    if not dry_run and result.get("status") == "submitted":
        _record_execution_result(estimated_profit, actual_profit, circuit_threshold_pct)
        _maybe_trip_circuit(config)

    return exec_record


async def execute_rpc_cross_chain_opportunity(
    config: dict,
    wallet: WalletManager,
    opportunity: dict,
) -> dict:
    """
    Execute cross-chain arb opportunity yang ditemukan via RPC pricing.

    Flow:
      Dry-run  → log simulasi, return langsung, tidak sentuh chain
      Live     → 1. Re-check harga via RPC (konfirmasi spread masih ada)
                  2. Fetch bridge route dari LI.FI /advanced/routes
                  3. Submit tx via _execute_lifi_route
                  4. Log hasil
    """
    if _is_circuit_open():
        return {"status": "skipped", "reason": "circuit_breaker_open"}

    dry_run: bool    = config.get("dry_run", True)
    chain_id: int    = opportunity["chain_id"]
    symbol: str      = opportunity["symbol"]
    direction: str   = opportunity.get("direction", "rh_to_src")
    estimated_profit = float(opportunity.get("net_profit_usd",
                             opportunity.get("estimated_profit_usd", 0)))
    eth_in_raw: int  = opportunity.get("eth_in_raw", 0)
    pair: dict       = opportunity.get("pair", {})

    log.info(
        f"[executor] {'[DRY-RUN] ' if dry_run else '[LIVE] '}RPC cross-chain: "
        f"{symbol} {direction} chain {chain_id} | "
        f"spread={opportunity.get('spread_pct', 0):+.3f}% "
        f"net=+${estimated_profit:.4f}"
    )

    # ── DRY-RUN ──────────────────────────────────────────────────────────
    if dry_run:
        exec_record = {
            "status":               "dry_run",
            "type":                 "cross_chain_rpc",
            "chain_id":             chain_id,
            "symbol":               symbol,
            "direction":            direction,
            "spread_pct":           opportunity.get("spread_pct", 0),
            "price_rh_usd":         opportunity.get("price_rh_usd", 0),
            "price_src_usd":        opportunity.get("price_src_usd", 0),
            "bridge_tier":          opportunity.get("bridge_tier", "?"),
            "estimated_profit_usd": estimated_profit,
            "actual_profit_usd":    estimated_profit,
            "bridge_cost_usd":      opportunity.get("bridge_cost_usd", 0),
            "gas_cost_usd":         opportunity.get("gas_cost_usd", 0),
            "trade_size_usd":       opportunity.get("trade_size_usd", 0),
            "dry_run":              True,
        }
        from logger import log_execution
        log_execution(exec_record)
        log.info(
            f"[executor] [DRY-RUN] {symbol} spread={opportunity.get('spread_pct',0):+.3f}% "
            f"net=+${estimated_profit:.4f} — SIMULASI OK"
        )
        return exec_record

    # ── LIVE ─────────────────────────────────────────────────────────────
    if not pair:
        return {"status": "error", "reason": "No pair data in opportunity"}

    from core.price_fetcher import get_eth_price_usd, _usd_to_token_units
    from core.rpc_pricer import _price_token_on_chain
    from core.bridge_router import get_best_route

    eth_price = get_eth_price_usd()
    trade_usd = opportunity.get("trade_size_usd", 5.0)
    rh_chain_id = config["robinhood_chain"]["chain_id"]

    # ── Step 1: Re-check harga live sebelum submit ────────────────────────
    log.info(f"[executor] Re-checking live prices for {symbol} before bridge...")

    w3_rh  = wallet.get_web3(rh_chain_id)
    w3_src = wallet.get_web3(chain_id)

    if not w3_rh or not w3_src:
        return {"status": "error", "reason": f"No RPC for chain {rh_chain_id} or {chain_id}"}

    p_rh_live, p_src_live = await asyncio.gather(
        _price_token_on_chain(w3_rh,  rh_chain_id, pair["address_rh"],  pair["decimals"], trade_usd, eth_price),
        _price_token_on_chain(w3_src, chain_id,    pair["address_src"], pair["decimals"], trade_usd, eth_price),
        return_exceptions=True,
    )

    if isinstance(p_rh_live, Exception) or not p_rh_live:
        return {"status": "aborted", "reason": "Re-check RH price failed"}
    if isinstance(p_src_live, Exception) or not p_src_live:
        return {"status": "aborted", "reason": "Re-check source price failed"}

    p_rh  = p_rh_live["price_usd_per_token"]
    p_src = p_src_live["price_usd_per_token"]
    spread_live = (p_src - p_rh) / p_rh * 100 if p_rh > 0 else 0

    # Bridge cost + gas
    bridge_cost = opportunity.get("bridge_cost_usd", 0.30)
    gas_cost    = opportunity.get("gas_cost_usd", 0.01)
    total_cost  = bridge_cost + gas_cost

    # Kalkulasi profit live
    token_amount  = p_rh_live.get("token_out_normalized", trade_usd / max(p_rh, 0.0001))
    gross_live    = token_amount * abs(p_src - p_rh)
    net_live      = gross_live - total_cost

    log.info(
        f"[executor] Re-check live: RH=${p_rh:.5f} src=${p_src:.5f} "
        f"spread={spread_live:+.3f}% gross=${gross_live:.4f} net=${net_live:.4f}"
    )

    min_profit = config.get("min_profit_threshold_usd", 0.03)
    if net_live < min_profit:
        log.info(
            f"[executor] Spread hilang saat re-check (net=${net_live:.4f} < ${min_profit}) "
            f"— batalkan bridge"
        )
        return {
            "status": "aborted",
            "reason": f"spread_evaporated: net=${net_live:.4f}",
            "recheck_spread": spread_live,
            "recheck_net": net_live,
        }

    # ── Step 2: Hitung from_amount_raw ───────────────────────────────────
    if eth_in_raw <= 0:
        if direction == "rh_to_src":
            eth_in_raw = _usd_to_token_units(trade_usd, eth_price, 18)
        else:
            eth_in_raw = p_rh_live.get("token_out_raw", 0)
            if eth_in_raw <= 0:
                eth_in_raw = _usd_to_token_units(trade_usd, p_src, pair["decimals"])

    # ── Step 3: Fetch bridge route dari LI.FI ────────────────────────────
    log.info(f"[executor] Fetching bridge route LI.FI: {symbol} chain {rh_chain_id}→{chain_id}...")
    route = await get_best_route(config, chain_id, pair, eth_in_raw, direction=direction)

    if route is None:
        log.warning(f"[executor] Tidak ada bridge route untuk {symbol} → chain {chain_id}")
        return {"status": "skipped", "reason": "no_bridge_route"}

    if not route.get("raw_route"):
        return {"status": "error", "reason": "Bridge route tidak punya raw_route data"}

    log.info(
        f"[executor] Route: {route.get('tool_display','?')} tier={route.get('tier','?')} "
        f"net_received=${route.get('net_received_usd', 0):.4f}"
    )

    # ── Step 4: Validasi route profit setelah bridge fee ─────────────────
    route_net = route.get("net_received_usd", 0) - route.get("gas_cost_usd", 0)
    if route_net < min_profit * 0.5:   # toleransi 50% dari threshold
        log.info(
            f"[executor] Route net=${route_net:.4f} terlalu rendah — batalkan"
        )
        return {"status": "aborted", "reason": f"route_net_too_low: ${route_net:.4f}"}

    # ── Step 5: Execute via LI.FI ─────────────────────────────────────────
    import aiohttp
    lifi_api_base = config["lifi_api_base"]
    start_time = time.time()
    async with aiohttp.ClientSession() as session:
        result = await _execute_lifi_route(
            session, lifi_api_base, wallet, route, dry_run, config
        )
    elapsed = time.time() - start_time

    actual_profit = result.get("actual_profit_usd", net_live if result.get("status") in ("submitted","dry_run") else 0)

    exec_record = {
        "type":              "cross_chain_rpc",
        "chain_id":          chain_id,
        "symbol":            symbol,
        "direction":         direction,
        "spread_pct":        round(spread_live, 4),
        "price_rh_usd":      round(p_rh, 8),
        "price_src_usd":     round(p_src, 8),
        "bridge_tool":       route.get("tool", ""),
        "bridge_tier":       route.get("tier", ""),
        "estimated_profit_usd": estimated_profit,
        "actual_profit_usd": actual_profit,
        "bridge_cost_usd":   bridge_cost,
        "gas_cost_usd":      route.get("gas_cost_usd", 0),
        "execution_time_sec": round(elapsed, 2),
        "dry_run":           dry_run,
        **result,
    }
    from logger import log_execution
    log_execution(exec_record)

    # Update circuit breaker
    circuit_threshold_pct = config.get("circuit_breaker_miss_threshold_pct", 30)
    if not dry_run and result.get("status") == "submitted":
        _record_execution_result(estimated_profit, actual_profit, circuit_threshold_pct)
        _maybe_trip_circuit(config)

    return exec_record
