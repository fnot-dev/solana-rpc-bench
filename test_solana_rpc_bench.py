#!/usr/bin/env python3
"""Unit & local mock-RPC integration tests for solana-rpc-bench."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import solana_rpc_bench as srb


class _MockSolanaRpcHandler(BaseHTTPRequestHandler):
    slot_offset = 0
    delay_sec = 0.0
    fail_mode = False

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        if self.delay_sec > 0:
            time.sleep(self.delay_sec)
        if self.fail_mode:
            self.send_response(503)
            self.end_headers()
            return

        method = body.get("method")
        if method == "getHealth":
            result = "ok"
        elif method == "getSlot":
            result = 310_000_000 - self.slot_offset
        elif method == "getLatestBlockhash":
            result = {"value": {"blockhash": "11111111111111111111111111111111", "lastValidBlockHeight": 290_000_000}}
        elif method == "getEpochInfo":
            result = {"absoluteSlot": 310_000_000 - self.slot_offset, "epoch": 718}
        elif method == "getTokenAccountsByOwner":
            result = {"value": []}
        else:
            result = None

        raw = json.dumps({"jsonrpc": "2.0", "id": body.get("id", 1), "result": result}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def _start_mock_rpc(slot_offset: int = 0, delay_sec: float = 0.0, fail_mode: bool = False):
    cls = type(
        f"MockRpc_{slot_offset}_{fail_mode}",
        (_MockSolanaRpcHandler,),
        {"slot_offset": slot_offset, "delay_sec": delay_sec, "fail_mode": fail_mode},
    )
    srv = ThreadingHTTPServer(("127.0.0.1", 0), cls)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


class TestSolanaRpcBench(unittest.TestCase):
    def test_address_validation(self):
        self.assertTrue(srb.is_valid_solana_address("vines1vzrYbzLMRdu58ou5XTby4qAqVRLmqo36NKPTg"))
        self.assertFalse(srb.is_valid_solana_address("0xdeadbeef"))
        self.assertFalse(srb.is_valid_solana_address("O0Il_invalid_base58_chars_111111111111"))

    def test_percentile_interpolation(self):
        vals = [10.0, 20.0, 30.0, 40.0, 100.0]
        self.assertEqual(srb.percentile(vals, 50.0), 30.0)
        self.assertAlmostEqual(srb.percentile(vals, 95.0), 88.0, places=2)
        self.assertEqual(srb.percentile([], 50.0), 0.0)

    def test_score_penalizes_lag_and_downtime(self):
        fast_tip = srb.compute_endpoint_score(100.0, 25.0, 40.0, slot_lag=0)
        lagging = srb.compute_endpoint_score(100.0, 25.0, 40.0, slot_lag=12)
        down = srb.compute_endpoint_score(0.0, 0.0, 0.0, slot_lag=0)
        self.assertGreater(fast_tip, lagging)
        self.assertEqual(down, 0.0)

    def test_parse_endpoint_arg(self):
        self.assertEqual(srb.parse_endpoint_arg("Helius=https://rpc.example.com", 1), ("Helius", "https://rpc.example.com"))
        self.assertEqual(srb.parse_endpoint_arg("https://api.devnet.solana.com", 2), ("Custom-RPC-2", "https://api.devnet.solana.com"))

    def test_end_to_end_benchmark_ranks_fast_tip_over_lagging_and_down(self):
        s_fast, u_fast = _start_mock_rpc(slot_offset=0, delay_sec=0.002)
        s_lag, u_lag = _start_mock_rpc(slot_offset=18, delay_sec=0.020)
        s_down, u_down = _start_mock_rpc(fail_mode=True)
        try:
            report = srb.run_benchmark(
                [("Lagging-Node", u_lag), ("Dead-Node", u_down), ("Fast-Tip-Node", u_fast)],
                rounds=2,
                wallet="vines1vzrYbzLMRdu58ou5XTby4qAqVRLmqo36NKPTg",
                timeout=2.0,
            )
            self.assertEqual(report["cluster_tip_slot"], 310_000_000)
            self.assertEqual(report["winner"], "Fast-Tip-Node")
            names = [e["name"] for e in report["endpoints"]]
            self.assertEqual(names, ["Fast-Tip-Node", "Lagging-Node", "Dead-Node"])
            self.assertEqual(report["endpoints"][1]["slot_lag"], 18)
            md = srb.format_markdown_table(report)
            self.assertIn("Fast-Tip-Node", md)
            self.assertIn("DOWN", md)
        finally:
            for s in (s_fast, s_lag, s_down):
                s.shutdown()
                s.server_close()


if __name__ == "__main__":
    unittest.main()
