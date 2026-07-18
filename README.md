# Robinhood Chain Multi-Chain Arbitrage Bot

Scans **all chains connected to Robinhood Chain (ID: 4663)** via official bridge aggregators (LI.FI, Across, Relay, Stargate, CCIP), detects price discrepancies, and auto-executes when profitable.

## Architecture

```
/arb-bot-multichain
  /config
    settings.json        ← thresholds, bridge whitelist, dry_run flag
  /core
    chain_discovery.py   ← dynamic chain list from LI.FI API (no hardcoding)
    token_scanner.py     ← verified token matching across chains
    price_fetcher.py     ← real on-chain swap quotes via LI.FI
    bridge_router.py     ← best route per pair (fastest + cheapest)
    fee_calculator.py    ← net profit after all fees + slippage buffer
    scam_filter.py       ← anti-rug: liquidity, contract verification, bridge whitelist
    executor.py          ← swap + bridge execution with circuit breaker
  /wallet
    wallet_manager.py    ← multi-chain Web3, key from env var
  main.py                ← scan loop + terminal dashboard
  logger.py              ← CSV/JSONL logging for opportunities & executions
```

## Setup

```bash
pip install -r requirements.txt

# Copy and fill in your .env
copy .env.example .env
```

Edit `.env` and set:
- `ARB_PRIVATE_KEY` — your wallet private key
- `RPC_CHAIN_4663` — Robinhood Chain RPC URL (required for live mode)

Edit `config/settings.json`:
- Set `"robinhood_chain": { "rpc_url": "YOUR_RPC_URL" }`
- Keep `"dry_run": true` until you've validated the bot behavior

## Running

```bash
# Dry-run (safe — no real transactions)
python main.py

# Live trading (set dry_run: false in settings.json first)
python main.py
```

## Key Safety Rules

| Rule | Detail |
|------|--------|
| **Dry-run default** | `dry_run: true` in settings — flip only after testing |
| **Bridge whitelist** | Only official bridges: LI.FI, Across, Relay, Stargate, CCIP, Canonical Arbitrum |
| **Anti-scam filter** | Liquidity check, DeFiLlama confidence, memecoin detection |
| **Canonical bridge** | 7-day withdrawal — auto-execute blocked, logged as rebalancing only |
| **Circuit breaker** | Auto-pause after N consecutive execution misses |
| **Trade size cap** | `max_trade_size_usd` in settings limits per-trade exposure |
| **Safe tokens mode** | `safe_tokens_only_mode: true` restricts to ETH/WBTC/USDC/USDT/DAI/USDG |

## Logs

- `logs/opportunities.csv` — every detected arbitrage opportunity
- `logs/executions.jsonl` — every execution result with actual vs estimated P&L
- `logs/arb_bot.log` — full application log

## Token Scope

`safe_tokens_only_mode: true` (recommended for initial deployment) limits scanning to:
`USDG, ETH, WETH, WBTC, USDC, USDT, DAI`

This avoids the high rug/scam risk from memecoin-dominated Robinhood Chain ecosystem (CASHCAT, HOODRAT, etc.) during early operation. Expand the `safe_tokens_whitelist` gradually after validating the pipeline.

## Important Notes

- LI.FI and other bridge APIs change their response formats. Run dry-run for several days before going live.
- Robinhood Chain is an Arbitrum Orbit L2 — canonical bridge withdrawals take **7 days**. The bot correctly classifies these as "rebalancing-only" and never auto-executes them.
- Always verify that `RPC_CHAIN_4663` points to the **official** Robinhood Chain RPC, not a third-party or lookalike endpoint.
