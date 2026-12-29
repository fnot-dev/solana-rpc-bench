#!/usr/bin/env python3
"""
solana-rpc-bench — Lightweight Solana RPC Latency, Slot-Lag & Throughput Benchmark
==================================================================================
Benchmarks multiple Solana JSON-RPC endpoints (Mainnet-Beta, Devnet, or custom URLs)
across core read methods (`getHealth`, `getSlot`, `getLatestBlockhash`, `getEpochInfo`,
and optional `getTokenAccountsByOwner`), computing p50 / p95 / p99 latencies, success
rates, and real-time slot lag relative to the highest observed cluster slot.

Zero external dependencies required (pure Python 3.10+ stdlib).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
import json
import math
import statistics
import sys
import time
from typing import Any
import urllib.error
import urllib.request

if sys.platform == "win32" and hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
BASE58_ALPHABET = set("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")

DEFAULT_ENDPOINTS: dict[str, list[tuple[str, str]]] = {
    "mainnet": [
        ("Solana-Mainnet-Official", "https://api.mainnet-beta.solana.com"),
        ("PublicNode-Mainnet", "https://solana-rpc.publicnode.com"),
        ("Ankr-Mainnet", "https://rpc.ankr.com/solana"),
    ],
    "devnet": [
        ("Solana-Devnet-Official", "https://api.devnet.solana.com"),
        ("PublicNode-Devnet", "https://solana-devnet-rpc.publicnode.com"),
    ],
}


def is_valid_solana_address(addr: str) -> bool:
    s = (addr or "").strip()
    return 32 <= len(s) <= 44 and all(ch in BASE58_ALPHABET for ch in s)


def percentile(sorted_vals: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile from a non-empty sorted list."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    frac = rank - lo
    return round(sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo]), 2)


@dataclass
class EndpointMetrics:
    name: str
    url: str
    healthy: bool
    samples: int
    ok_count: int
    error_count: int
    success_rate_pct: float
    latest_slot: int
    slot_lag: int
    min_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    score: float
    last_error: str = ""


def json_rpc_call(url: str, method: str, params: list[Any] | None = None, timeout: float = 8.0) -> tuple[bool, float, Any, str]:
    """Execute a single JSON-RPC request and return (ok, elapsed_ms, result, error_msg)."""
    body = json.dumps({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params or [],
    }).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "solana-rpc-bench/0.1.0",
        },
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            if resp.status != 200:
                return False, elapsed_ms, None, f"HTTP {resp.status}"
            payload = json.loads(raw.decode("utf-8"))
            if payload.get("error"):
                err = payload["error"]
                msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
                return False, elapsed_ms, None, msg
            return True, elapsed_ms, payload.get("result"), ""
    except urllib.error.HTTPError as e:
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return False, elapsed_ms, None, f"HTTP {e.code}"
    except Exception as e:
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return False, elapsed_ms, None, str(e)


def compute_endpoint_score(success_rate_pct: float, p50_ms: float, p95_ms: float, slot_lag: int) -> float:
    """Rank score in [0, 100]: rewards high availability, low latency, and zero slot lag."""
    if success_rate_pct <= 0:
        return 0.0
    avail_component = (success_rate_pct / 100.0) * 55.0
    latency_penalty = min(30.0, (p50_ms * 0.025) + (p95_ms * 0.01))
    lag_penalty = min(25.0, slot_lag * 1.25)
    raw = avail_component + max(0.0, 30.0 - latency_penalty) + max(0.0, 15.0 - lag_penalty)
    return round(max(0.0, min(100.0, raw)), 2)


def benchmark_single_endpoint(
    name: str,
    url: str,
    rounds: int = 4,
    wallet: str = "",
    timeout: float = 8.0,
) -> dict[str, Any]:
    latencies: list[float] = []
    ok_count = 0
    error_count = 0
    last_error = ""
    latest_slot = 0

    ok_h, _, res_h, err_h = json_rpc_call(url, "getHealth", [], timeout=timeout)
    healthy = bool(ok_h and str(res_h).lower() == "ok")
    if not ok_h and err_h:
        last_error = err_h

    workload: list[tuple[str, list[Any]]] = [
        ("getSlot", [{"commitment": "confirmed"}]),
        ("getLatestBlockhash", [{"commitment": "confirmed"}]),
        ("getEpochInfo", [{"commitment": "confirmed"}]),
    ]
    if wallet:
        workload.append((
            "getTokenAccountsByOwner",
            [wallet, {"programId": TOKEN_PROGRAM_ID}, {"encoding": "jsonParsed", "commitment": "confirmed"}],
        ))

    for _ in range(max(1, rounds)):
        for method, params in workload:
            ok, ms, result, err = json_rpc_call(url, method, params, timeout=timeout)
            if ok:
                ok_count += 1
                latencies.append(ms)
                if method == "getSlot" and isinstance(result, int):
                    latest_slot = max(latest_slot, result)
                elif method == "getEpochInfo" and isinstance(result, dict):
                    slot_val = int(result.get("absoluteSlot") or 0)
                    latest_slot = max(latest_slot, slot_val)
            else:
                error_count += 1
                if err:
                    last_error = err

    latencies.sort()
    total = ok_count + error_count
    rate = round((ok_count / total) * 100.0, 2) if total else 0.0
    return {
        "name": name,
        "url": url,
        "healthy": healthy or (ok_count > 0 and error_count == 0),
        "samples": total,
        "ok_count": ok_count,
        "error_count": error_count,
        "success_rate_pct": rate,
        "latest_slot": latest_slot,
        "min_ms": round(latencies[0], 2) if latencies else 0.0,
        "p50_ms": percentile(latencies, 50.0),
        "p95_ms": percentile(latencies, 95.0),
        "p99_ms": percentile(latencies, 99.0),
        "mean_ms": round(statistics.fmean(latencies), 2) if latencies else 0.0,
        "last_error": last_error,
    }


def run_benchmark(
    endpoints: list[tuple[str, str]],
    rounds: int = 4,
    wallet: str = "",
    timeout: float = 8.0,
    workers: int = 4,
) -> dict[str, Any]:
    if wallet and not is_valid_solana_address(wallet):
        raise ValueError(f"Invalid Solana Base58 wallet address: {wallet!r}")

    t0 = time.perf_counter()
    raw_results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(endpoints) or 1))) as pool:
        futs = {
            pool.submit(benchmark_single_endpoint, name, url, rounds, wallet, timeout): (name, url)
            for name, url in endpoints
        }
        for fut in as_completed(futs):
            raw_results.append(fut.result())

    tip_slot = max((r["latest_slot"] for r in raw_results), default=0)
    metrics: list[EndpointMetrics] = []
    for r in raw_results:
        lag = (tip_slot - r["latest_slot"]) if (tip_slot > 0 and r["latest_slot"] > 0) else (999_999 if tip_slot > 0 else 0)
        score = compute_endpoint_score(r["success_rate_pct"], r["p50_ms"], r["p95_ms"], 0 if lag == 999_999 and r["ok_count"] == 0 else lag)
        metrics.append(EndpointMetrics(
            name=r["name"],
            url=r["url"],
            healthy=r["healthy"],
            samples=r["samples"],
            ok_count=r["ok_count"],
            error_count=r["error_count"],
            success_rate_pct=r["success_rate_pct"],
            latest_slot=r["latest_slot"],
            slot_lag=lag if r["latest_slot"] > 0 else -1,
            min_ms=r["min_ms"],
            p50_ms=r["p50_ms"],
            p95_ms=r["p95_ms"],
            p99_ms=r["p99_ms"],
            mean_ms=r["mean_ms"],
            score=score,
            last_error=r["last_error"],
        ))

    metrics.sort(key=lambda m: (-m.score, m.p50_ms if m.ok_count > 0 else float("inf")))
    return {
        "cluster_tip_slot": tip_slot,
        "rounds": rounds,
        "wallet_tested": wallet or None,
        "elapsed_sec": round(time.perf_counter() - t0, 3),
        "winner": metrics[0].name if metrics and metrics[0].ok_count > 0 else None,
        "endpoints": [asdict(m) for m in metrics],
    }


def format_markdown_table(report: dict[str, Any]) -> str:
    lines = [
        f"### Solana RPC Benchmark (Tip Slot: `{report['cluster_tip_slot']}` · Rounds: `{report['rounds']}`)",
        "",
        "| Rank | Endpoint | Status | Success | p50 (ms) | p95 (ms) | p99 (ms) | Slot Lag | Score |",
        "| ---: | :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for idx, ep in enumerate(report.get("endpoints") or [], start=1):
        status = "OK" if ep["healthy"] and ep["ok_count"] > 0 else "DEGRADED"
        if ep["ok_count"] == 0:
            status = "DOWN"
        lag_str = str(ep["slot_lag"]) if ep["slot_lag"] >= 0 else "N/A"
        lines.append(
            f"| {idx} | **{ep['name']}** | `{status}` | {ep['success_rate_pct']:.1f}% | "
            f"{ep['p50_ms']:.1f} | {ep['p95_ms']:.1f} | {ep['p99_ms']:.1f} | {lag_str} | **{ep['score']:.1f}** |"
        )
    return "\n".join(lines)


def parse_endpoint_arg(raw: str, idx: int) -> tuple[str, str]:
    if "=" in raw and not raw.startswith(("http://", "https://")):
        name, url = raw.split("=", 1)
        return name.strip(), url.strip()
    return f"Custom-RPC-{idx}", raw.strip()


def main() -> None:
    ap = argparse.ArgumentParser(description="solana-rpc-bench — Solana RPC Latency & Slot-Lag Benchmark")
    ap.add_argument("--network", default="mainnet", choices=["mainnet", "devnet"], help="Preset cluster endpoints")
    ap.add_argument("--rpc", action="append", default=[], help="Custom endpoint as Name=https://... or https://...")
    ap.add_argument("--rounds", type=int, default=3, help="Benchmark rounds per method (default: 3)")
    ap.add_argument("--wallet", default="", help="Optional Solana Base58 wallet to include getTokenAccountsByOwner")
    ap.add_argument("--timeout", type=float, default=8.0, help="Per-call timeout in seconds")
    ap.add_argument("--format", default="markdown", choices=["markdown", "json"], help="Output format")
    args = ap.parse_args()

    if args.rpc:
        endpoints = [parse_endpoint_arg(item, i + 1) for i, item in enumerate(args.rpc)]
    else:
        endpoints = list(DEFAULT_ENDPOINTS[args.network])

    report = run_benchmark(endpoints, rounds=args.rounds, wallet=args.wallet, timeout=args.timeout)
    if args.format == "json":
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(format_markdown_table(report))


if __name__ == "__main__":
    main()
