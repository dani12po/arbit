"""
single_chain_executor.py -- Execute single-chain DEX arbitrage on Robinhood Chain.

Flow:
  1. Re-quote both legs right before sending (prices move fast)
  2. Verify spread still profitable after re-quote
  3. Leg 1: swap ETH -> token on buy_dex (via 1inch/LI.FI single-chain swap)
  4. Leg 2: swap token -> ETH on sell_dex immediately after leg 1 confirms
  5. Log actual P&L

Gas cost on Robinhood Chain (Arbitrum Orbit L2): ~100ms blocks, very cheap.
Both legs typically confirm in < 1 second total.

Dry-run mode: full simulation with price re-check, no on-chain tx.
"""

import asyncio
import time
from typing import Optional

import aiohttp

from logger import get_logger, log_execution
from core.price_fetcher import get_eth_price_usd, _usd_to_token_units
from core.dex_scanner import _quote_dex as _quote_dex_via_lifi, NATIVE_ETH
from wallet.wallet_manager import WalletManager

log = get_logger(__name__)

# Shared circuit breaker with cross-chain executor
_circuit = {
    "consecutive_misses": 0,
    "paused_until": 0.0,
    "pause_duration_sec": 180,  # shorter pause for single-chain (faster to diagnose)
}


def _is_circuit_open() -> bool:
    if _circuit["paused_until"] > time.time():
        remaining = int(_circuit["paused_until"] - time.time())
        log.warning(f"[sc_executor] Circuit breaker OPEN -- {remaining}s remaining")
        return True
    return False


def _update_circuit(estimated: float, actual: float, threshold_pct: float, max_misses: int) -> None:
    if estimated <= 0:
        return
    miss_pct = abs(estimated - actual) / estimated * 100 if estimated > 0 else 0
    if miss_pct > threshold_pct:
        _circuit["consecutive_misses"] += 1
        log.warning(
            f"[sc_executor] Miss: est=${estimated:.4f} actual=${actual:.4f} "
            f"({miss_pct:.1f}% off). Consecutive: {_circuit['consecutive_misses']}"
        )
        if _circuit["consecutive_misses"] >= max_misses:
            _circuit["paused_until"] = time.time() + _circuit["pause_duration_sec"]
            _circuit["consecutive_misses"] = 0
            log.error(
                f"[sc_executor] [WARN] Circuit breaker TRIPPED -- "
                f"paused {_circuit['pause_duration_sec']}s"
            )
    else:
        _circuit["consecutive_misses"] = 0


async def _get_lifi_swap_tx(
    session: aiohttp.ClientSession,
    lifi_api_base: str,
    chain_id: int,
    token_in: str,
    token_out: str,
    amount_in_raw: int,
    dex_tool: str,
    from_address: str,
    slippage: float = 0.003,
) -> Optional[dict]:
    """
    Get an executable swap transaction from LI.FI for a single-chain swap
    on a specific DEX. Returns the transactionRequest dict or None.
    """
    # Step 1: get quote with specific DEX
    url = f"{lifi_api_base}/quote"
    params = {
        "fromChain": chain_id,
        "toChain": chain_id,
        "fromToken": token_in,
        "toToken": token_out,
        "fromAmount": str(amount_in_raw),
        "fromAddress": from_address,
        "slippage": slippage,
        "allowExchanges": dex_tool,
    }
    try:
        async with session.get(
            url, params=params, timeout=aiohttp.ClientTimeout(total=10)
        ) as resp:
            if resp.status in (422, 404, 400):
                return None
            resp.raise_for_status()
            quote = await resp.json()
    except Exception as e:
        log.debug(f"[sc_executor] Quote error for {dex_tool}: {e}")
        return None

    tx_req = quote.get("transactionRequest")
    if not tx_req:
        return None

    # Attach output amount for verification
    tx_req["_expected_out"] = int(quote.get("estimate", {}).get("toAmount", 0) or 0)
    tx_req["_from_amount_usd"] = float(quote.get("estimate", {}).get("fromAmountUSD", 0) or 0)
    tx_req["_to_amount_usd"] = float(quote.get("estimate", {}).get("toAmountUSD", 0) or 0)
    return tx_req


async def _send_swap_tx(
    w3,
    wallet: WalletManager,
    tx_req: dict,
    chain_id: int,
) -> tuple[Optional[str], Optional[object]]:
    """
    Sign and send a swap transaction. Returns (tx_hash_hex, receipt) or (None, None).
    """
    try:
        nonce = w3.eth.get_transaction_count(wallet.address, "pending")
        value = tx_req.get("value", "0x0")
        value_int = int(value, 16) if isinstance(value, str) else int(value or 0)

        gas_limit = tx_req.get("gasLimit", tx_req.get("gas", "0x493E0"))
        gas_int = int(gas_limit, 16) if isinstance(gas_limit, str) else int(gas_limit or 300000)

        gas_price = w3.eth.gas_price

        tx = {
            "from": wallet.address,
            "to": w3.to_checksum_address(tx_req["to"]),
            "value": value_int,
            "data": tx_req.get("data", "0x"),
            "gas": gas_int,
            "gasPrice": gas_price,
            "nonce": nonce,
            "chainId": chain_id,
        }

        signed = wallet.sign_transaction(tx)
        tx_hash = w3.eth.send_raw_transaction(signed)
        log.info(f"[sc_executor] Tx sent: {tx_hash.hex()}")

        # Wait for confirmation -- Robinhood Chain 100ms blocks, should be fast
        receipt = w3.eth.wait_for_transaction_receipt(tx_hash, timeout=30)
        return tx_hash.hex(), receipt

    except Exception as e:
        log.error(f"[sc_executor] Tx send error: {e}")
        return None, None


async def execute_single_chain_arb(
    config: dict,
    wallet: WalletManager,
    opportunity: dict,
) -> dict:
    """
    Execute a single-chain DEX arbitrage opportunity on Robinhood Chain.

    opportunity dict (from dex_scanner):
      chain_id, symbol, token_address, buy_dex, sell_dex,
      eth_in_raw, token_amount_raw, estimated_profit_usd

    Returns execution record dict.
    """
    if _is_circuit_open():
        return {"status": "skipped", "reason": "circuit_breaker_open", "type": "single_chain"}

    dry_run: bool = config.get("dry_run", True)
    chain_id: int = opportunity["chain_id"]
    symbol: str = opportunity["symbol"]
    token_addr: str = opportunity["token_address"]
    buy_dex: str = opportunity["buy_dex"]
    sell_dex: str = opportunity["sell_dex"]
    eth_in_raw: int = opportunity["eth_in_raw"]
    estimated_profit: float = opportunity.get("estimated_profit_usd", 0)
    lifi_api_base: str = config["lifi_api_base"]
    min_profit: float = config.get("min_profit_threshold_single_chain_usd", 0.05)
    circuit_threshold_pct = config.get("circuit_breaker_miss_threshold_pct", 30)
    max_misses = config.get("circuit_breaker_consecutive_misses", 3)

    t0 = time.time()

    log.info(
        f"[sc_executor] {'[DRY-RUN] ' if dry_run else '[EXEC] '}"
        f"Single-chain arb: ETH->{symbol}@{buy_dex} then {symbol}->ETH@{sell_dex} | "
        f"est profit=+${estimated_profit:.4f}"
    )

    # -- Step 1: Re-quote both legs to verify spread still exists ---------
    buy_recheck, sell_recheck = await asyncio.gather(
        _quote_dex_via_lifi(
            config, chain_id,
            NATIVE_ETH, token_addr, eth_in_raw, buy_dex,
        ),
        _quote_dex_via_lifi(
            config, chain_id,
            token_addr, NATIVE_ETH,
            opportunity.get("token_amount_raw", 0), sell_dex,
        ),
    )

    if not buy_recheck or not sell_recheck:
        log.warning(f"[sc_executor] Re-quote failed for {symbol} -- aborting")
        return {"status": "aborted", "reason": "recheck_failed", "type": "single_chain"}

    eth_price = get_eth_price_usd()
    trade_usd = opportunity.get("trade_size_usd", 0)
    recheck_cost = trade_usd + buy_recheck.get("gas_usd", 0) + buy_recheck.get("fee_usd", 0)
    recheck_received = sell_recheck.get("net_out_usd", 0)
    recheck_profit = recheck_received - recheck_cost

    if recheck_profit < min_profit:
        log.info(
            f"[sc_executor] Spread evaporated on re-check: "
            f"net=${recheck_profit:.4f} < min=${min_profit} -- aborting"
        )
        return {
            "status": "aborted",
            "reason": "spread_evaporated",
            "recheck_profit": recheck_profit,
            "type": "single_chain",
        }

    log.info(
        f"[sc_executor] Re-check ok: net=+${recheck_profit:.4f} -- proceeding"
    )

    if dry_run:
        elapsed = time.time() - t0
        record = {
            "status": "dry_run",
            "type": "single_chain",
            "chain_id": chain_id,
            "symbol": symbol,
            "buy_dex": buy_dex,
            "sell_dex": sell_dex,
            "estimated_profit_usd": estimated_profit,
            "recheck_profit_usd": recheck_profit,
            "actual_profit_usd": recheck_profit,  # best estimate in dry-run
            "total_gas_usd": opportunity.get("total_gas_usd", 0),
            "execution_time_sec": round(elapsed, 3),
            "dry_run": True,
        }
        log_execution(record)
        return record

    # -- Step 2: Live execution --------------------------------------------
    w3 = wallet.get_web3(chain_id)
    if not w3:
        return {
            "status": "error",
            "reason": f"No Web3 connection for chain {chain_id}",
            "type": "single_chain",
        }

    if not wallet.address:
        return {"status": "error", "reason": "No wallet loaded", "type": "single_chain"}

    eth_before = w3.eth.get_balance(wallet.address)

    async with aiohttp.ClientSession() as session:
        # -- Leg 1: ETH -> token on buy_dex ------------------------------
        leg1_tx = await _get_lifi_swap_tx(
            session, lifi_api_base, chain_id,
            NATIVE_ETH, token_addr, eth_in_raw,
            buy_dex, wallet.address,
        )

    if not leg1_tx:
        return {"status": "error", "reason": "Failed to get leg1 tx", "type": "single_chain"}

    leg1_hash, leg1_receipt = await _send_swap_tx(w3, wallet, leg1_tx, chain_id)
    if not leg1_hash or not leg1_receipt or leg1_receipt.status != 1:
        return {
            "status": "leg1_failed",
            "tx_hash": leg1_hash,
            "reason": "Leg 1 tx reverted",
            "type": "single_chain",
        }

    log.info(f"[sc_executor] [OK] Leg 1 confirmed ({leg1_hash[:12]}...) -- now selling {symbol}")

    # Get actual token balance received (more accurate than quote)
    # Small delay to let balance update
    await asyncio.sleep(0.3)

    # -- Leg 2: token -> ETH on sell_dex -------------------------------
    # Use actual received amount from on-chain balance for accuracy
    try:
        from web3 import Web3
        ERC20_BALANCE_ABI = [{
            "name": "balanceOf",
            "type": "function",
            "inputs": [{"name": "account", "type": "address"}],
            "outputs": [{"name": "", "type": "uint256"}],
            "stateMutability": "view",
        }]
        token_contract = w3.eth.contract(
            address=w3.to_checksum_address(token_addr),
            abi=ERC20_BALANCE_ABI,
        )
        actual_token_balance = token_contract.functions.balanceOf(wallet.address).call()
    except Exception:
        actual_token_balance = leg1_tx.get("_expected_out", opportunity.get("token_amount_raw", 0))

    if actual_token_balance <= 0:
        log.error("[sc_executor] Token balance is 0 after leg 1 -- cannot execute leg 2")
        return {
            "status": "leg2_skipped",
            "reason": "zero_token_balance_after_leg1",
            "leg1_hash": leg1_hash,
            "type": "single_chain",
        }

    # Try the intended sell_dex first, then fall back to ALL other DEXes.
    # Once leg 1 holds the token, we MUST exit back to ETH — never leave
    # capital stuck in the token just because the preferred DEX failed.
    from core.dex_scanner import RH_DEXES
    dex_order = [sell_dex] + [d for d in RH_DEXES if d != sell_dex]

    leg2_tx = None
    used_sell_dex = sell_dex
    async with aiohttp.ClientSession() as session:
        for dex in dex_order:
            candidate = await _get_lifi_swap_tx(
                session, lifi_api_base, chain_id,
                token_addr, NATIVE_ETH, actual_token_balance,
                dex, wallet.address,
            )
            if candidate:
                leg2_tx = candidate
                used_sell_dex = dex
                if dex != sell_dex:
                    log.warning(
                        f"[sc_executor] sell_dex {sell_dex} unavailable, "
                        f"exiting {symbol} via {dex} instead"
                    )
                break

    if not leg2_tx:
        log.error(f"[sc_executor] Failed to get leg 2 tx for {symbol} on ANY DEX -- token stuck!")
        return {
            "status": "leg2_tx_failed",
            "reason": "Could not get sell quote for leg2 on any DEX",
            "leg1_hash": leg1_hash,
            "token_stuck_raw": actual_token_balance,
            "type": "single_chain",
        }
    sell_dex = used_sell_dex

    # Approve token for leg2 if needed
    from core.executor import _approve_token_if_needed
    approved = await _approve_token_if_needed(
        w3, wallet, token_addr, leg2_tx["to"], actual_token_balance
    )
    if not approved:
        return {
            "status": "leg2_approve_failed",
            "leg1_hash": leg1_hash,
            "type": "single_chain",
        }

    leg2_hash, leg2_receipt = await _send_swap_tx(w3, wallet, leg2_tx, chain_id)
    if not leg2_hash or not leg2_receipt or leg2_receipt.status != 1:
        return {
            "status": "leg2_failed",
            "tx_hash": leg2_hash,
            "leg1_hash": leg1_hash,
            "reason": "Leg 2 tx reverted",
            "type": "single_chain",
        }

    # -- Compute actual P&L --------------------------------------------
    eth_after = w3.eth.get_balance(wallet.address)
    eth_delta_wei = eth_after - eth_before
    eth_delta_usd = (eth_delta_wei / 1e18) * eth_price if eth_price > 0 else 0
    actual_profit = eth_delta_usd
    elapsed = time.time() - t0

    log.info(
        f"[sc_executor] [OK] Round-trip complete! "
        f"actual P&L=${actual_profit:.4f} USD "
        f"({elapsed:.2f}s) | "
        f"leg1={leg1_hash[:12]}... leg2={leg2_hash[:12]}..."
    )

    record = {
        "status": "success",
        "type": "single_chain",
        "chain_id": chain_id,
        "symbol": symbol,
        "buy_dex": buy_dex,
        "sell_dex": sell_dex,
        "leg1_hash": leg1_hash,
        "leg2_hash": leg2_hash,
        "estimated_profit_usd": estimated_profit,
        "actual_profit_usd": round(actual_profit, 6),
        "eth_delta_wei": eth_delta_wei,
        "execution_time_sec": round(elapsed, 3),
        "dry_run": False,
    }
    log_execution(record)

    _update_circuit(estimated_profit, actual_profit, circuit_threshold_pct, max_misses)
    return record
