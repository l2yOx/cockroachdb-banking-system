"""
Unit & Integration Tests for the Distributed Banking Transfer System.

Runs completely offline (no Docker required) using an in-memory thread-safe
CockroachDB simulator with injectable SQLSTATE 40001 / 40003 / connection faults.
"""
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional
from uuid import uuid4

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import errors

import app.api as api_module
import app.db as db_module


# ---------------------------------------------------------------------------
# In-Memory CockroachDB Simulator
# ---------------------------------------------------------------------------
class _FakeResult:
    def __init__(self, rows: List[Dict[str, Any]]):
        self._rows = rows

    def fetchone(self) -> Optional[Dict[str, Any]]:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> List[Dict[str, Any]]:
        return list(self._rows)


class _FakeTransaction:
    def __init__(self, conn: "_FakeConnection"):
        self._conn = conn

    def __enter__(self) -> "_FakeTransaction":
        self._conn._snapshot = {
            "accounts": {k: dict(v) for k, v in self._conn._store["accounts"].items()},
            "transfers": {k: dict(v) for k, v in self._conn._store["transfers"].items()},
        }
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        if exc_type is not None:
            # Rollback uncommitted state unless post-commit fault was injected
            if not self._conn._commit_before_fault:
                self._conn._store["accounts"].clear()
                self._conn._store["accounts"].update(self._conn._snapshot["accounts"])
                self._conn._store["transfers"].clear()
                self._conn._store["transfers"].update(self._conn._snapshot["transfers"])
            self._conn._commit_before_fault = False
            return False
        # Commit succeeded, check if an ambiguous commit fault is queued after commit
        if self._conn._post_commit_faults:
            fault = self._conn._post_commit_faults.pop(0)
            raise fault
        return False


class _FakeConnection:
    def __init__(
        self,
        store: Dict[str, Dict[str, Dict[str, Any]]],
        node_id: int,
        executed_sql: List[str],
        post_commit_faults: List[BaseException],
    ):
        self._store = store
        self._node_id = node_id
        self._executed_sql = executed_sql
        self._post_commit_faults = post_commit_faults
        self._snapshot: Dict[str, Any] = {}
        self._commit_before_fault = False

    def __enter__(self) -> "_FakeConnection":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        return False

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self)

    def execute(self, sql: str, params: Any = None) -> _FakeResult:
        normalized = " ".join(sql.split())
        self._executed_sql.append(normalized)

        if "SELECT crdb_internal.node_id() AS node_id, version()" in normalized:
            return _FakeResult([{"node_id": self._node_id, "version": "CockroachDB CCL v23.1.28"}])

        if "SELECT crdb_internal.node_id() AS node_id" in normalized:
            return _FakeResult([{"node_id": self._node_id}])

        if "INSERT INTO accounts" in normalized:
            if "VALUES (%s, %s, %s, %s)" in normalized:
                acct_id, idem_key, owner_name, balance = params
            else:
                acct_id, owner_name, balance = params
                idem_key = None

            if "ON CONFLICT (idempotency_key) DO NOTHING" in normalized and idem_key is not None:
                for row in self._store["accounts"].values():
                    if row["idempotency_key"] == idem_key:
                        return _FakeResult([])
            if "ON CONFLICT (id) DO NOTHING" in normalized and str(acct_id) in self._store["accounts"]:
                return _FakeResult([])

            row = {
                "id": str(acct_id),
                "idempotency_key": idem_key,
                "owner_name": owner_name,
                "balance": Decimal(str(balance)),
                "created_at": datetime.now(timezone.utc),
            }
            self._store["accounts"][str(acct_id)] = row
            return _FakeResult([dict(row)])

        if "FROM accounts WHERE idempotency_key = %s" in normalized:
            key = params[0]
            matches = [dict(r) for r in self._store["accounts"].values() if r["idempotency_key"] == key]
            return _FakeResult(matches)

        if "FROM accounts WHERE id = %s" in normalized:
            row = self._store["accounts"].get(str(params[0]))
            return _FakeResult([dict(row)] if row else [])

        if "FROM accounts WHERE id IN (%s, %s) ORDER BY id FOR UPDATE" in normalized:
            ids = {str(params[0]), str(params[1])}
            rows = [dict(r) for k, r in self._store["accounts"].items() if k in ids]
            rows.sort(key=lambda r: r["id"])
            return _FakeResult(rows)

        if "FROM accounts ORDER BY created_at ASC" in normalized:
            rows = [dict(r) for r in self._store["accounts"].values()]
            rows.sort(key=lambda r: r["created_at"])
            return _FakeResult(rows)

        if "UPDATE accounts SET balance = balance - %s WHERE id = %s" in normalized:
            amt, acct_id = params
            self._store["accounts"][str(acct_id)]["balance"] -= Decimal(str(amt))
            return _FakeResult([])

        if "UPDATE accounts SET balance = balance + %s WHERE id = %s" in normalized:
            amt, acct_id = params
            self._store["accounts"][str(acct_id)]["balance"] += Decimal(str(amt))
            return _FakeResult([])

        if "FROM transfers WHERE idempotency_key = %s" in normalized:
            key = params[0]
            matches = [dict(r) for r in self._store["transfers"].values() if r["idempotency_key"] == key]
            return _FakeResult(matches)

        if "INSERT INTO transfers" in normalized:
            idem_key, from_id, to_id, amt = params
            for r in self._store["transfers"].values():
                if r["idempotency_key"] == idem_key:
                    return _FakeResult([])
            tx_id = str(uuid4())
            row = {
                "id": tx_id,
                "idempotency_key": idem_key,
                "from_account_id": str(from_id),
                "to_account_id": str(to_id),
                "amount": Decimal(str(amt)),
                "status": "completed",
                "created_at": datetime.now(timezone.utc),
            }
            self._store["transfers"][tx_id] = row
            return _FakeResult([dict(row)])

        if "FROM transfers ORDER BY created_at DESC LIMIT %s" in normalized:
            limit = int(params[0])
            rows = [dict(r) for r in self._store["transfers"].values()]
            rows.sort(key=lambda r: r["created_at"], reverse=True)
            return _FakeResult(rows[:limit])

        if "FROM crdb_internal.gossip_nodes" in normalized or "FROM crdb_internal.kv_node_status" in normalized:
            return _FakeResult([
                {"node_id": 1, "address": "roach1:26257", "sql_address": "roach1:26257", "is_live": True},
                {"node_id": 2, "address": "roach2:26257", "sql_address": "roach2:26257", "is_live": True},
                {"node_id": 3, "address": "roach3:26257", "sql_address": "roach3:26257", "is_live": True},
            ])

        if "FROM crdb_internal.node_statement_statistics" in normalized:
            return _FakeResult([
                {"node_id": 1, "total_executions": 120},
                {"node_id": 2, "total_executions": 118},
                {"node_id": 3, "total_executions": 122},
            ])

        if "SHOW RANGES FROM TABLE" in normalized:
            return _FakeResult([{"range_id": 42, "replicas": [1, 2, 3], "lease_holder": 1}])

        raise AssertionError(f"Unhandled SQL in FakeConnection: {normalized}")


class _FakePool:
    def __init__(self):
        self.store: Dict[str, Dict[str, Dict[str, Any]]] = {"accounts": {}, "transfers": {}}
        self.executed_sql: List[str] = []
        self.post_commit_faults: List[BaseException] = []
        self._rr = 0

    def open(self, wait: bool = True, timeout: int = 30) -> None:
        return None

    def close(self) -> None:
        return None

    def connection(self) -> _FakeConnection:
        self._rr = (self._rr % 3) + 1
        return _FakeConnection(
            self.store,
            node_id=self._rr,
            executed_sql=self.executed_sql,
            post_commit_faults=self.post_commit_faults,
        )


@pytest.fixture()
def client(monkeypatch):
    fake_pool = _FakePool()
    db_module.reset_retry_metrics()
    monkeypatch.setattr(db_module, "pool", fake_pool)
    monkeypatch.setattr(api_module, "open_pool", lambda: None)
    monkeypatch.setattr(api_module, "close_pool", lambda: None)
    with TestClient(api_module.app) as tc:
        tc.fake_pool = fake_pool  # type: ignore[attr-defined]
        yield tc


# ---------------------------------------------------------------------------
# Retry & Failover Engine Tests (app/db.py)
# ---------------------------------------------------------------------------
def test_run_transaction_retries_40001_40003_and_failover():
    db_module.reset_retry_metrics()
    fake_pool = _FakePool()
    faults = [
        errors.SerializationFailure("restart transaction: 40001"),
        errors.StatementCompletionUnknown("ambiguous commit: 40003"),
        psycopg.OperationalError("connection lost to roach2"),
        psycopg.InterfaceError("connection closed"),
    ]
    attempts = {"count": 0}

    def flaky_op(_conn):
        attempts["count"] += 1
        if faults:
            raise faults.pop(0)
        return "committed"

    result = db_module.run_transaction(
        flaky_op, max_retries=6, base_delay=0.001, max_delay=0.002, pool_override=fake_pool
    )
    assert result == "committed"
    assert attempts["count"] == 5

    metrics = db_module.get_retry_metrics()
    assert metrics["total_transactions"] == 1
    assert metrics["successful_transactions"] == 1
    assert metrics["serialization_retries"] == 1
    assert metrics["ambiguous_commit_retries"] == 1
    assert metrics["connection_failover_retries"] == 2
    assert metrics["exhausted_failures"] == 0


def test_run_transaction_does_not_retry_non_retryable_error():
    db_module.reset_retry_metrics()
    fake_pool = _FakePool()
    attempts = {"count": 0}

    def bad_op(_conn):
        attempts["count"] += 1
        raise ValueError("business logic error")

    with pytest.raises(ValueError):
        db_module.run_transaction(bad_op, max_retries=5, base_delay=0.001, pool_override=fake_pool)

    assert attempts["count"] == 1
    assert db_module.get_retry_metrics()["serialization_retries"] == 0


def test_run_transaction_exhausts_max_retries():
    db_module.reset_retry_metrics()
    fake_pool = _FakePool()

    def always_conflict(_conn):
        raise errors.SerializationFailure("40001 persistent conflict")

    with pytest.raises(errors.SerializationFailure):
        db_module.run_transaction(
            always_conflict, max_retries=2, base_delay=0.001, max_delay=0.002, pool_override=fake_pool
        )

    metrics = db_module.get_retry_metrics()
    assert metrics["serialization_retries"] == 2
    assert metrics["exhausted_failures"] == 1


# ---------------------------------------------------------------------------
# API Functional & Idempotency Tests (app/api.py)
# ---------------------------------------------------------------------------
def test_account_creation_and_idempotency(client):
    r1 = client.post(
        "/accounts",
        headers={"Idempotency-Key": "acct-key-1"},
        json={"owner_name": "Alice", "initial_balance": "500.00"},
    )
    assert r1.status_code == 201
    data1 = r1.json()
    assert data1["owner_name"] == "Alice"
    assert Decimal(data1["balance"]) == Decimal("500.00")
    assert data1["idempotent_replay"] is False

    # Replay with same Idempotency-Key returns 200 without duplicating account
    r2 = client.post(
        "/accounts",
        headers={"Idempotency-Key": "acct-key-1"},
        json={"owner_name": "Alice", "initial_balance": "500.00"},
    )
    assert r2.status_code == 200
    data2 = r2.json()
    assert data2["id"] == data1["id"]
    assert data2["idempotent_replay"] is True

    listing = client.get("/accounts").json()
    assert listing["count"] == 1
    assert Decimal(str(listing["total_balance"])) == Decimal("500.00")


def test_transfer_idempotency_and_ambiguous_commit_recovery(client):
    a1 = client.post("/accounts", json={"owner_name": "Alice", "initial_balance": "300.00"}).json()["id"]
    a2 = client.post("/accounts", json={"owner_name": "Bob", "initial_balance": "100.00"}).json()["id"]

    # Inject a post-commit StatementCompletionUnknown (40003) to simulate a dropped
    # response after the transaction already committed on CockroachDB.
    client.fake_pool.post_commit_faults.append(
        errors.StatementCompletionUnknown("40003 ambiguous commit")
    )

    tx_resp = client.post(
        "/transfers",
        headers={"Idempotency-Key": "tx-ambiguous-1"},
        json={"from_account_id": a1, "to_account_id": a2, "amount": "75.00"},
    )
    # Retry succeeds and replays cleanly without double-debiting!
    assert tx_resp.status_code == 200
    assert tx_resp.json()["idempotent_replay"] is True

    bal_a1 = Decimal(client.get(f"/accounts/{a1}").json()["balance"])
    bal_a2 = Decimal(client.get(f"/accounts/{a2}").json()["balance"])
    assert bal_a1 == Decimal("225.00")
    assert bal_a2 == Decimal("175.00")

    # Verify deterministic UUID ordering was used for row locks
    assert any("ORDER BY id FOR UPDATE" in q for q in client.fake_pool.executed_sql)


def test_transfer_validation_and_conflict_guards(client):
    a1 = client.post("/accounts", json={"owner_name": "Alice", "initial_balance": "50.00"}).json()["id"]
    a2 = client.post("/accounts", json={"owner_name": "Bob", "initial_balance": "50.00"}).json()["id"]

    # Missing Idempotency-Key
    no_key = client.post("/transfers", json={"from_account_id": a1, "to_account_id": a2, "amount": "10.00"})
    assert no_key.status_code == 400

    # Insufficient funds
    low_funds = client.post(
        "/transfers",
        headers={"Idempotency-Key": "tx-too-big"},
        json={"from_account_id": a1, "to_account_id": a2, "amount": "999.00"},
    )
    assert low_funds.status_code == 400

    # Valid transfer
    ok = client.post(
        "/transfers",
        headers={"Idempotency-Key": "tx-valid-1"},
        json={"from_account_id": a1, "to_account_id": a2, "amount": "20.00"},
    )
    assert ok.status_code == 201

    # Reusing same Idempotency-Key with different amount returns 409 Conflict
    mismatch = client.post(
        "/transfers",
        headers={"Idempotency-Key": "tx-valid-1"},
        json={"from_account_id": a1, "to_account_id": a2, "amount": "25.00"},
    )
    assert mismatch.status_code == 409


def test_health_and_cluster_stats_endpoints(client):
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    stats = client.get("/cluster/stats")
    assert stats.status_code == 200
    body = stats.json()
    assert len(body["nodes"]) == 3
    assert len(body["statement_executions_by_node"]) == 3


# ---------------------------------------------------------------------------
# Static Verification of Infrastructure & SQL Files
# ---------------------------------------------------------------------------
def test_project_deliverables_and_config_alignment():
    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "cockroachdb/cockroach:v23.1.28" in compose
    assert "haproxy:3.4" in compose
    assert "8404:8404" in compose

    haproxy_cfg = (PROJECT_ROOT / "haproxy" / "haproxy.cfg").read_text(encoding="utf-8")
    assert "balance roundrobin" in haproxy_cfg
    assert "/health?ready=1" in haproxy_cfg
    assert "bind :8404" in haproxy_cfg

    schema = (PROJECT_ROOT / "db" / "schema.sql").read_text(encoding="utf-8")
    assert "gen_random_uuid()" in schema
    assert "USING HASH" in schema
    assert "idempotency_key STRING UNIQUE" in schema

    seed = (PROJECT_ROOT / "db" / "seed.sql").read_text(encoding="utf-8")
    assert "ON CONFLICT (id) DO NOTHING" in seed
