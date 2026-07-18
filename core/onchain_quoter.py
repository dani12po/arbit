"""
onchain_quoter.py -- Quote DEX swaps langsung dari kontrak on-chain (Uniswap V3
QuoterV2) via RPC, TANPA LI.FI. Ini menghilangkan rate-limit 429 sepenuhnya.

Round-trip ETH->token->ETH dicek lintas fee-tier (0.01% / 0.05% / 0.3% / 1%):
beli token di satu tier, jual balik di tier terbaik. Kalau ada selisih harga
antar-tier yang melebihi biaya, itu peluang arbitrage nyata.

RPC punya rate limit sendiri yang jauh lebih longgar daripada LI.FI /quote.
"""

import asyncio
from typing import Optional

from web3 import Web3

from logger import get_logger

log = get_logger(__name__)

# Uniswap V3 QuoterV2 per chain (alamat resmi Uniswap)
QUOTER_V2: dict[int, str] = {
    8453:  "0x3d4e44Eb1374240CE5F1B871ab261CD16335B76a",  # Base
    42161: "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",  # Arbitrum
    1:     "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",  # Ethereum
}

# WETH per chain
WETH: dict[int, str] = {
    8453:  "0x4200000000000000000000000000000000000006",
    42161: "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",
    1:     "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
}

# Token likuid yang di-scan (alamat pasti, tidak perlu LI.FI /tokens).
# symbol, address, decimals — hanya token dengan pool WETH dalam.
LIQUID_TOKENS: dict[int, list[dict]] = {
    8453: [  # Base
        {"symbol": "USDC",  "address": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", "decimals": 6},
        {"symbol": "cbBTC", "address": "0xcbB7C0000aB88B473b1f5aFd9ef808440eed33Bf", "decimals": 8},
        {"symbol": "DAI",   "address": "0x50c5725949A6F0c72E6C4a641F24049A917DB0Cb", "decimals": 18},
        {"symbol": "cbETH", "address": "0x2Ae3F1Ec7F1F5012CFEab0185bfc7aa3cf0DEc22", "decimals": 18},
        {"symbol": "USDbC", "address": "0xd9aAEc86B65D86f6A7B5B1b0c42FFA531710b6CA", "decimals": 6},
    ],
    42161: [  # Arbitrum
        {"symbol": "USDC",  "address": "0xaf88d065e77c8cC2239327C5EDb3A432268e5831", "decimals": 6},
        {"symbol": "USDT",  "address": "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9", "decimals": 6},
        {"symbol": "WBTC",  "address": "0x2f2a2543B76A4166549F7aaB2e75Bef0aefC5B0f", "decimals": 8},
        {"symbol": "DAI",   "address": "0xDA10009cBd5D07dd0CeCc66161FC93D7c9000da1", "decimals": 18},
        {"symbol": "ARB",   "address": "0x912CE59144191C1204E64559FE8253a0e49E6548", "decimals": 18},
    ],
}

FEE_TIERS = [100, 500, 3000, 10000]  # 0.01%, 0.05%, 0.3%, 1%

_QUOTER_ABI = [{
    "inputs": [{"components": [
        {"name": "tokenIn", "type": "address"},
        {"name": "tokenOut", "type": "address"},
        {"name": "amountIn", "type": "uint256"},
        {"name": "fee", "type": "uint24"},
        {"name": "sqrtPriceLimitX96", "type": "uint160"},
    ], "name": "params", "type": "tuple"}],
    "name": "quoteExactInputSingle",
    "outputs": [
        {"name": "amountOut", "type": "uint256"},
        {"name": "sqrtPriceX96After", "type": "uint160"},
        {"name": "initializedTicksCrossed", "type": "uint32"},
        {"name": "gasEstimate", "type": "uint256"},
    ],
    "stateMutability": "nonpayable",
    "type": "function",
}]

# Cache kontrak quoter per chain
_quoter_cache: dict[int, object] = {}


def supported(chain_id: int) -> bool:
    return chain_id in QUOTER_V2 and chain_id in WETH


def _get_quoter(w3: Web3, chain_id: int):
    if chain_id not in _quoter_cache:
        _quoter_cache[chain_id] = w3.eth.contract(
            address=Web3.to_checksum_address(QUOTER_V2[chain_id]),
            abi=_QUOTER_ABI,
        )
    return _quoter_cache[chain_id]


def _quote_sync(w3: Web3, chain_id: int, token_in: str, token_out: str,
                amount_in: int, fee: int) -> Optional[int]:
    """Panggil quoteExactInputSingle (blocking). Return amountOut atau None."""
    try:
        q = _get_quoter(w3, chain_id)
        r = q.functions.quoteExactInputSingle((
            Web3.to_checksum_address(token_in),
            Web3.to_checksum_address(token_out),
            amount_in, fee, 0,
        )).call()
        return int(r[0])
    except Exception:
        return None  # pool tier ini tidak ada / revert


async def quote_best(w3: Web3, chain_id: int, token_in: str, token_out: str,
                     amount_in: int) -> Optional[tuple[int, int]]:
    """
    Cari amountOut terbaik lintas semua fee-tier (async wrapper).
    Return (best_amount_out, best_fee_tier) atau None.
    """
    loop = asyncio.get_event_loop()

    async def one(fee: int):
        out = await loop.run_in_executor(
            None, _quote_sync, w3, chain_id, token_in, token_out, amount_in, fee
        )
        return (out, fee) if out else None

    results = await asyncio.gather(*[one(f) for f in FEE_TIERS])
    valid = [r for r in results if r]
    if not valid:
        return None
    return max(valid, key=lambda x: x[0])
