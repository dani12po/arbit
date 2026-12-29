"""
wallet_manager.py -- Wallet and signing utilities.

Private key is loaded from environment variable (never hardcoded).
Supports multi-chain: creates web3 connection per chain on demand.
"""

import os
from typing import Optional

from web3 import Web3

from logger import get_logger

log = get_logger(__name__)


class WalletManager:
    def __init__(self, config: dict):
        pk_env = config.get("wallet", {}).get("private_key_env", "ARB_PRIVATE_KEY")
        raw_key = os.environ.get(pk_env, "")

        if not raw_key:
            log.warning(
                f"[wallet] Private key env var '{pk_env}' not set. "
                "Running in read-only / dry-run mode."
            )
            self._account = None
            self._private_key = None
        else:
            from eth_account import Account  # type: ignore
            self._account = Account.from_key(raw_key)
            self._private_key = raw_key
            log.info(f"[wallet] Loaded account: {self._account.address}")

        self._rpc_cache: dict[int, Web3] = {}
        self._config = config

    @property
    def address(self) -> Optional[str]:
        return self._account.address if self._account else None

    def get_web3(self, chain_id: int) -> Optional[Web3]:
        """Return a Web3 instance for the given chain. Caches connections."""
        if chain_id in self._rpc_cache:
            return self._rpc_cache[chain_id]

        rpc_url = self._get_rpc_url(chain_id)
        if not rpc_url:
            log.warning(f"[wallet] No RPC URL configured for chain {chain_id}")
            return None

        # Request timeout agar tidak hang — 8 detik cukup untuk node publik
        provider = Web3.HTTPProvider(
            rpc_url,
            request_kwargs={"timeout": 4},
        )
        w3 = Web3(provider)
        self._rpc_cache[chain_id] = w3
        return w3

    def _get_rpc_url(self, chain_id: int) -> str:
        """
        Get RPC URL for a chain. Priority:
          1. config robinhood_chain.rpc_url (untuk RH Chain)
          2. RPC_CHAIN_<NAME> dari env (nama chain, misal RPC_CHAIN_ROBINHOOD)
          3. RPC_CHAIN_<ID> dari env (angka, misal RPC_CHAIN_4663) — backward compat
          4. Public fallback RPC
        """
        # 1. Config untuk Robinhood Chain
        rh_config = self._config.get("robinhood_chain", {})
        if chain_id == rh_config.get("chain_id") and rh_config.get("rpc_url"):
            return rh_config["rpc_url"]

        # Mapping chain_id → nama env var (uppercase, tanpa spasi)
        CHAIN_NAMES: dict[int, str] = {
            1:       "ETHEREUM",
            10:      "OPTIMISM",
            56:      "BSC",
            137:     "POLYGON",
            250:     "FANTOM",
            324:     "ZKSYNC",
            1101:    "POLYGON_ZKEVM",
            8453:    "BASE",
            42161:   "ARBITRUM",
            43114:   "AVALANCHE",
            59144:   "LINEA",
            81457:   "BLAST",
            534352:  "SCROLL",
            747474:  "KATANA",
            4663:    "ROBINHOOD",
        }

        # 2. Cek env var nama (RPC_CHAIN_ROBINHOOD, RPC_CHAIN_BASE, dll)
        name = CHAIN_NAMES.get(chain_id)
        if name:
            env_by_name = os.environ.get(f"RPC_CHAIN_{name}", "")
            if env_by_name:
                return env_by_name

        # 3. Cek env var angka (RPC_CHAIN_4663) — backward compatibility
        env_by_id = os.environ.get(f"RPC_CHAIN_{chain_id}", "")
        if env_by_id:
            return env_by_id

        # 4. Public fallback
        PUBLIC_RPCS = {
            1:      "https://eth.llamarpc.com",
            10:     "https://mainnet.optimism.io",
            56:     "https://bsc-dataseed.binance.org",
            137:    "https://polygon-rpc.com",
            42161:  "https://arb1.arbitrum.io/rpc",
            8453:   "https://mainnet.base.org",
            534352: "https://rpc.scroll.io",
            43114:  "https://api.avax.network/ext/bc/C/rpc",
            324:    "https://mainnet.era.zksync.io",
            59144:  "https://rpc.linea.build",
        }
        return PUBLIC_RPCS.get(chain_id, "")

    def sign_transaction(self, tx: dict) -> bytes:
        """Sign a transaction dict and return raw signed bytes.

        eth-account >= 0.13 renamed SignedTransaction.rawTransaction to
        raw_transaction. Support both so signing works across versions.
        """
        if not self._account or not self._private_key:
            raise RuntimeError("No private key loaded -- cannot sign transaction.")
        from eth_account import Account  # type: ignore
        signed = Account.sign_transaction(tx, self._private_key)
        raw = getattr(signed, "raw_transaction", None)
        if raw is None:
            raw = getattr(signed, "rawTransaction", None)
        if raw is None:
            raise RuntimeError(
                "SignedTransaction has neither raw_transaction nor rawTransaction "
                f"(eth-account API changed). Attributes: {dir(signed)}"
            )
        return raw

    def get_balance_wei(self, chain_id: int) -> int:
        """
        Get native token balance in wei.
        
        Kalau primary RPC kena 429, langsung return 0 dan biarkan
        _last_known_balance di main.py yang handle.
        Tidak perlu spam RPC dengan retry — main.py sudah punya fallback cache.
        """
        w3 = self.get_web3(chain_id)
        if not w3 or not self.address:
            return 0
        try:
            return w3.eth.get_balance(self.address)
        except Exception as e:
            err_str = str(e).lower()
            if "429" in err_str or "too many" in err_str:
                # Tidak log WARNING untuk 429 — main.py sudah handle dengan cached balance
                log.debug(f"[wallet] Balance 429 chain {chain_id} — pakai cached balance")
            else:
                log.warning(f"[wallet] Balance check failed for chain {chain_id}: {e}")
            return 0
