# `solana-rpc-bench`

Lightweight, zero-dependency CLI benchmark comparing **Solana Mainnet-Beta & Devnet RPC endpoints** across latency percentiles (`p50` / `p95` / `p99`), availability, `getTokenAccountsByOwner` throughput, and **real-time slot lag** against the cluster tip.

## Why Slot Lag Matters

An RPC node returning `getSlot` in `25 ms` is still dangerous for trading, liquidations, or ATA batch builders if it lags `15+` slots behind the cluster tip. `solana-rpc-bench` queries endpoints concurrently, establishes the highest observed `absoluteSlot`, and penalizes stale nodes alongside high tail latency (`p95`).

## Features

- **Zero external dependencies:** Pure Python 3.10+ standard library (`urllib.request` + `ThreadPoolExecutor`).
- **Multi-method workload:** Benchmarks `getHealth`, `getSlot`, `getLatestBlockhash`, `getEpochInfo`, and optional `getTokenAccountsByOwner` for any public Base58 wallet.
- **Cluster tip comparison:** Computes exact `slot_lag = max_cluster_slot - endpoint_slot`.
- **CI / Report friendly:** Outputs GitHub-flavored Markdown tables (`--format markdown`) or structured JSON (`--format json`).

## Quick Start

```bash
# Benchmark default Solana Mainnet-Beta public RPCs
python solana_rpc_bench.py --network mainnet --rounds 3

# Benchmark Devnet + include SPL getTokenAccountsByOwner workload
python solana_rpc_bench.py --network devnet --wallet vines1vzrYbzLMRdu58ou5XTby4qAqVRLmqo36NKPTg

# Compare custom RPC providers and export JSON
python solana_rpc_bench.py \
  --rpc "Official=https://api.mainnet-beta.solana.com" \
  --rpc "PublicNode=https://solana-rpc.publicnode.com" \
  --rounds 5 \
  --format json
```

## Running Tests

```bash
python -m unittest discover -v
```

## License

MIT
