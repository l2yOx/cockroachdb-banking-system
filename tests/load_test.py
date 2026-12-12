"""
Async Load & Stress Test Suite for the Distributed Banking Transfer System.

Verifies:
  1. Concurrent Insertions Stress Test (bulk POST /accounts simultaneously)
  2. Concurrent Idempotency Verification (10 parallel sends with same Idempotency-Key)
  3. Concurrent Transfers + Hot-Account Serialization Contention (40001 retry triggers)
  4. Exact Total System Balance Conservation
  5. Multi-Node Utilization across roach1, roach2, and roach3 (CockroachDB + HAProxy)
"""
import argparse
import asyncio
import csv
import io
import json
import random
import statistics
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List
from uuid import uuid4

import httpx


def _percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return round(ordered[idx], 2)


async def fetch_haproxy_stats(client: httpx.AsyncClient, stats_url: str) -> Dict[str, Any]:
    """Fetch HAProxy CSV stats for the cockroach_nodes backend."""
    try:
        resp = await client.get(stats_url, timeout=5.0)
        resp.raise_for_status()
        reader = csv.DictReader(io.StringIO(resp.text.lstrip("# ")))
        servers: List[Dict[str, Any]] = []
        for row in reader:
            if row.get("pxname") == "cockroach_nodes" and row.get("svname") not in ("BACKEND", "FRONTEND", None):
                servers.append({
                    "server": row.get("svname"),
                    "status": row.get("status"),
                    "total_sessions": int(row.get("stot") or 0),
                    "bytes_in": int(row.get("bin") or 0),
                    "bytes_out": int(row.get("bout") or 0),
                })
        return {"available": True, "servers": servers}
    except Exception as exc:
        return {"available": False, "error": str(exc), "servers": []}


async def run_load_test(args: argparse.Namespace) -> Dict[str, Any]:
    limits = httpx.Limits(max_connections=max(50, args.concurrency * 2), max_keepalive_connections=50)
    async with httpx.AsyncClient(base_url=args.base_url, timeout=30.0, limits=limits) as client:
        # Baseline total balance
        baseline_resp = await client.get("/accounts")
        baseline_resp.raise_for_status()
        baseline_total = Decimal(str(baseline_resp.json()["total_balance"]))

        # ------------------------------------------------------------------
        # Phase 1: Concurrent Account Insertions
        # ------------------------------------------------------------------
        initial_deposit = Decimal("1000.00")
        sem = asyncio.Semaphore(args.concurrency)
        created_accounts: List[str] = []
        insert_latencies_ms: List[float] = []
        insert_errors: List[str] = []

        async def create_one(idx: int) -> None:
            async with sem:
                t0 = time.perf_counter()
                try:
                    resp = await client.post(
                        "/accounts",
                        headers={"Idempotency-Key": f"load-acct-{uuid4()}"},
                        json={
                            "owner_name": f"LoadUser-{idx}",
                            "initial_balance": str(initial_deposit),
                        },
                    )
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    insert_latencies_ms.append(elapsed_ms)
                    if resp.status_code in (200, 201):
                        created_accounts.append(resp.json()["id"])
                    else:
                        insert_errors.append(f"HTTP {resp.status_code}: {resp.text}")
                except Exception as exc:
                    insert_errors.append(str(exc))

        t_insert_start = time.perf_counter()
        await asyncio.gather(*(create_one(i) for i in range(args.accounts)))
        insert_duration = time.perf_counter() - t_insert_start

        expected_total = baseline_total + (initial_deposit * len(created_accounts))

        # ------------------------------------------------------------------
        # Phase 2: Concurrent Idempotent Send Verification
        # ------------------------------------------------------------------
        idem_key = f"idem-burst-{uuid4()}"
        idem_amount = Decimal("25.00")
        from_acct = created_accounts[0]
        to_acct = created_accounts[1]

        before_from = Decimal((await client.get(f"/accounts/{from_acct}")).json()["balance"])
        before_to = Decimal((await client.get(f"/accounts/{to_acct}")).json()["balance"])

        async def send_duplicate() -> Dict[str, Any]:
            r = await client.post(
                "/transfers",
                headers={"Idempotency-Key": idem_key},
                json={
                    "from_account_id": from_acct,
                    "to_account_id": to_acct,
                    "amount": str(idem_amount),
                },
            )
            return {"status_code": r.status_code, "body": r.json()}

        dup_results = await asyncio.gather(*(send_duplicate() for _ in range(10)))
        created_count = sum(1 for r in dup_results if r["status_code"] == 201 and not r["body"].get("idempotent_replay"))
        replay_count = sum(1 for r in dup_results if r["status_code"] == 200 and r["body"].get("idempotent_replay"))

        after_from = Decimal((await client.get(f"/accounts/{from_acct}")).json()["balance"])
        after_to = Decimal((await client.get(f"/accounts/{to_acct}")).json()["balance"])
        idempotency_passed = (
            created_count == 1
            and replay_count == 9
            and (before_from - after_from) == idem_amount
            and (after_to - before_to) == idem_amount
        )

        # ------------------------------------------------------------------
        # Phase 3: Concurrent Transfers + Hot-Account Contention
        # ------------------------------------------------------------------
        transfer_latencies_ms: List[float] = []
        transfer_errors: List[str] = []
        transfer_successes = 0
        serving_nodes: Dict[int, int] = {}

        async def execute_transfer(src: str, dst: str, amt: Decimal) -> None:
            nonlocal transfer_successes
            async with sem:
                t0 = time.perf_counter()
                try:
                    resp = await client.post(
                        "/transfers",
                        headers={"Idempotency-Key": f"load-tx-{uuid4()}"},
                        json={
                            "from_account_id": src,
                            "to_account_id": dst,
                            "amount": str(amt),
                        },
                    )
                    transfer_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                    if resp.status_code in (200, 201):
                        transfer_successes += 1
                        node_id = resp.json().get("served_by_node")
                        if node_id is not None:
                            serving_nodes[node_id] = serving_nodes.get(node_id, 0) + 1
                    elif resp.status_code == 400 and "Insufficient funds" in resp.text:
                        # Expected occasionally under random contention
                        pass
                    else:
                        transfer_errors.append(f"HTTP {resp.status_code}: {resp.text}")
                except Exception as exc:
                    transfer_errors.append(str(exc))

        tasks = []
        for _ in range(args.transfers):
            a, b = random.sample(created_accounts, 2)
            tasks.append(execute_transfer(a, b, Decimal("5.00")))

        # Intentional hot-pair contention to exercise 40001 serialization retries
        hot_a, hot_b = created_accounts[0], created_accounts[1]
        for i in range(args.hot_transfers):
            src, dst = (hot_a, hot_b) if i % 2 == 0 else (hot_b, hot_a)
            tasks.append(execute_transfer(src, dst, Decimal("1.00")))

        t_tx_start = time.perf_counter()
        await asyncio.gather(*tasks)
        tx_duration = time.perf_counter() - t_tx_start

        # ------------------------------------------------------------------
        # Phase 4: Balance Conservation & Multi-Node Utilization
        # ------------------------------------------------------------------
        final_accounts_resp = await client.get("/accounts")
        final_accounts_resp.raise_for_status()
        final_total = Decimal(str(final_accounts_resp.json()["total_balance"]))
        balance_conserved = final_total == expected_total

        cluster_resp = await client.get("/cluster/stats")
        cluster_resp.raise_for_status()
        cluster_stats = cluster_resp.json()
        haproxy_stats = await fetch_haproxy_stats(client, args.haproxy_stats)

        results: Dict[str, Any] = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "config": {
                "accounts": args.accounts,
                "transfers": args.transfers,
                "hot_transfers": args.hot_transfers,
                "concurrency": args.concurrency,
            },
            "concurrent_insertions": {
                "requested": args.accounts,
                "succeeded": len(created_accounts),
                "errors": len(insert_errors),
                "duration_sec": round(insert_duration, 3),
                "throughput_rps": round(len(created_accounts) / max(insert_duration, 0.001), 2),
                "latency_p50_ms": _percentile(insert_latencies_ms, 50),
                "latency_p95_ms": _percentile(insert_latencies_ms, 95),
            },
            "idempotency_test": {
                "passed": idempotency_passed,
                "created_responses": created_count,
                "replay_responses": replay_count,
            },
            "concurrent_transfers": {
                "requested": args.transfers + args.hot_transfers,
                "succeeded": transfer_successes,
                "unexpected_errors": len(transfer_errors),
                "duration_sec": round(tx_duration, 3),
                "throughput_rps": round(transfer_successes / max(tx_duration, 0.001), 2),
                "latency_mean_ms": round(statistics.mean(transfer_latencies_ms), 2) if transfer_latencies_ms else 0.0,
                "latency_p50_ms": _percentile(transfer_latencies_ms, 50),
                "latency_p95_ms": _percentile(transfer_latencies_ms, 95),
                "serving_nodes_distribution": serving_nodes,
            },
            "balance_conservation": {
                "expected_total": str(expected_total),
                "actual_total": str(final_total),
                "conserved": balance_conserved,
            },
            "retry_metrics": cluster_stats.get("retry_metrics", {}),
            "statement_executions_by_node": cluster_stats.get("statement_executions_by_node", []),
            "haproxy_stats": haproxy_stats,
        }

        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
        print(json.dumps(results, indent=2))

        if not balance_conserved or not idempotency_passed or insert_errors or transfer_errors:
            raise SystemExit(1)
        return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Load test the Distributed Banking Transfer API")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--haproxy-stats", default="http://localhost:8404/;csv")
    parser.add_argument("--accounts", type=int, default=50)
    parser.add_argument("--transfers", type=int, default=200)
    parser.add_argument("--hot-transfers", type=int, default=40)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--output", default="docs/test_results.json")
    args = parser.parse_args()
    asyncio.run(run_load_test(args))


if __name__ == "__main__":
    main()
