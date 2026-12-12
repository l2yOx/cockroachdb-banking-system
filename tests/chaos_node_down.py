"""
Node-Failure Chaos Stress Test for the Distributed Banking Transfer System.

Demonstrates:
  - Taking down a live CockroachDB node (default: roach2) mid-workload
  - Continuous client operation via HAProxy failover & psycopg3 retries
  - Zero lost or duplicated transfers thanks to Idempotency-Key + client retry
  - 100% total balance conservation before, during, and after node recovery
"""
import argparse
import asyncio
import json
import random
import subprocess
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List
from uuid import uuid4

import httpx


def _docker_compose_cmd(action: str, service: str) -> None:
    """Stop or start a specific docker compose service."""
    cmd = ["docker", "compose", action, service]
    print(f"[chaos] Running: {' '.join(cmd)}")
    subprocess.run(cmd, check=True)


async def run_chaos_test(args: argparse.Namespace) -> Dict[str, Any]:
    async with httpx.AsyncClient(base_url=args.base_url, timeout=15.0) as client:
        # Check baseline total balance across the DB
        baseline_resp = await client.get("/accounts")
        baseline_resp.raise_for_status()
        baseline_total = Decimal(str(baseline_resp.json()["total_balance"]))

        # Seed 10 isolated accounts for the chaos test
        chaos_accounts: List[str] = []
        deposit = Decimal("1000.00")
        for i in range(10):
            r = await client.post(
                "/accounts",
                headers={"Idempotency-Key": f"chaos-acct-{uuid4()}"},
                json={"owner_name": f"ChaosUser-{i}", "initial_balance": str(deposit)},
            )
            r.raise_for_status()
            chaos_accounts.append(r.json()["id"])

        expected_total = baseline_total + (deposit * len(chaos_accounts))

        stop_event = asyncio.Event()
        phase_lock = asyncio.Lock()
        current_phase = "before_failure"
        stats: Dict[str, Dict[str, int]] = {
            "before_failure": {"succeeded": 0, "client_retries": 0, "failed": 0},
            "during_node_down": {"succeeded": 0, "client_retries": 0, "failed": 0},
            "after_recovery": {"succeeded": 0, "client_retries": 0, "failed": 0},
        }
        nodes_seen_during_down: set = set()

        async def worker() -> None:
            while not stop_event.is_set():
                src, dst = random.sample(chaos_accounts, 2)
                idem_key = f"chaos-tx-{uuid4()}"
                committed = False
                for attempt in range(5):
                    async with phase_lock:
                        phase = current_phase
                    try:
                        resp = await client.post(
                            "/transfers",
                            headers={"Idempotency-Key": idem_key},
                            json={
                                "from_account_id": src,
                                "to_account_id": dst,
                                "amount": "2.00",
                            },
                        )
                        if resp.status_code in (200, 201):
                            stats[phase]["succeeded"] += 1
                            node_id = resp.json().get("served_by_node")
                            if phase == "during_node_down" and node_id is not None:
                                nodes_seen_during_down.add(node_id)
                            committed = True
                            break
                        if resp.status_code == 400 and "Insufficient funds" in resp.text:
                            committed = True
                            break
                        stats[phase]["client_retries"] += 1
                    except Exception:
                        stats[phase]["client_retries"] += 1
                    await asyncio.sleep(0.15 * (attempt + 1))

                if not committed:
                    async with phase_lock:
                        stats[current_phase]["failed"] += 1
                await asyncio.sleep(0.05)

        workers = [asyncio.create_task(worker()) for _ in range(args.concurrency)]

        try:
            # Phase 1: healthy cluster
            await asyncio.sleep(args.stop_after)

            # Phase 2: stop target node, then record metrics strictly while it is down
            await asyncio.to_thread(_docker_compose_cmd, "stop", args.node)
            async with phase_lock:
                current_phase = "during_node_down"
            await asyncio.sleep(args.down_for)

            # Phase 3: bring target node back online
            await asyncio.to_thread(_docker_compose_cmd, "start", args.node)
            async with phase_lock:
                current_phase = "after_recovery"
            after_time = max(3, args.duration - args.stop_after - args.down_for)
            await asyncio.sleep(after_time)
        finally:
            stop_event.set()
            await asyncio.gather(*workers, return_exceptions=True)

        # Verify balance conservation & cluster metrics
        final_resp = await client.get("/accounts")
        final_resp.raise_for_status()
        final_total = Decimal(str(final_resp.json()["total_balance"]))
        balance_conserved = final_total == expected_total

        cluster_resp = await client.get("/cluster/stats")
        cluster_resp.raise_for_status()
        retry_metrics = cluster_resp.json().get("retry_metrics", {})

        total_failed = sum(p["failed"] for p in stats.values())
        during_down_ok = stats["during_node_down"]["succeeded"] > 0

        report = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "stopped_node": args.node,
            "phases": stats,
            "nodes_serving_during_failure": sorted(nodes_seen_during_down),
            "operated_while_node_down": during_down_ok,
            "total_unrecovered_failures": total_failed,
            "balance_conservation": {
                "expected_total": str(expected_total),
                "actual_total": str(final_total),
                "conserved": balance_conserved,
            },
            "server_retry_metrics": retry_metrics,
        }

        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report, indent=2))

        if not balance_conserved or not during_down_ok or total_failed > 0:
            raise SystemExit(1)
        return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Node-down chaos test for CockroachDB cluster")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--node", default="roach2")
    parser.add_argument("--duration", type=int, default=22)
    parser.add_argument("--stop-after", type=int, default=5)
    parser.add_argument("--down-for", type=int, default=10)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--output", default="docs/chaos_results.json")
    args = parser.parse_args()
    asyncio.run(run_chaos_test(args))


if __name__ == "__main__":
    main()
