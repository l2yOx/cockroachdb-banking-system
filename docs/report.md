# Distributed Database Systems — Final Project Report

**Topic:** Simple Banking Transfer System on CockroachDB v23.1  
**Course:** Distributed Database Systems (Fall 2026) — Faculty of Computers and Data Sciences, Alexandria University  
**Instructors:** Prof. Dr. Hatem | TAs: Eng. Zeina Sherif, Eng. Aly Sewelam

## Team Members

| Student Name | Student ID |
| --- | --- |
| لؤى محمد عبدالسلام عبده فرج | `23011429` |
| احمد سامى ذكى حسن | `22010020` |
| احمد محمد رمضان عبدالرحيم حسن | `20191478464` |
| عبدالرحمن حماده خيري السباعي | `23011314` |

---

## 1. Executive Summary

This project implements a fault-tolerant, strongly consistent **Simple Banking Transfer System** backed by a **3-node CockroachDB v23.1.28** cluster (`roach1`, `roach2`, `roach3`), fronted by **HAProxy 3.4** for SQL load balancing and health-checked failover, and exposed via a **FastAPI + psycopg3** REST API (`app/api.py`, `app/db.py`).

The system guarantees **Serializable** isolation, **100% balance conservation** under concurrent hot-account contention, **idempotent** write handling, and **zero-downtime continuity** during single-node failure.

---

## 2. Architecture & Distributed Consensus

### 2.1 System Topology

```mermaid
flowchart LR
    Client["REST Clients / Load & Chaos Tests"] --> API["FastAPI + psycopg3 Pool<br/>(app/api.py, app/db.py)"]
    API --> HAProxy["HAProxy 3.4<br/>SQL :26257 | Stats :8404"]
    HAProxy -->|roundrobin + /health?ready=1| R1["roach1<br/>CockroachDB v23.1.28"]
    HAProxy -->|roundrobin + /health?ready=1| R2["roach2<br/>CockroachDB v23.1.28"]
    HAProxy -->|roundrobin + /health?ready=1| R3["roach3<br/>CockroachDB v23.1.28"]
    R1 <-->|Raft Quorum 2/3| R2
    R2 <-->|Raft Quorum 2/3| R3
    R1 <-->|Raft Quorum 2/3| R3
```

### 2.2 Consensus, Replication & Isolation

- **Raft Consensus (Quorum = 2/3):** CockroachDB splits table data into 64 MiB ranges replicated across all 3 nodes. Every write requires a Raft majority (2 of 3 nodes), allowing the cluster to survive the loss of 1 node without losing committed transfers.
- **Serializable Isolation:** CockroachDB executes all transactions at `SERIALIZABLE` isolation by default, preventing dirty reads, non-repeatable reads, phantom reads, and write skew without requiring application-level 2PC.
- **HAProxy Health-Checked Routing:** HAProxy distributes SQL connections in `roundrobin` mode and polls `/health?ready=1` on port `8080` every 2 seconds, automatically evicting unhealthy nodes.

---

## 3. Database Schema & API Design

![Entity-Relationship Diagram](./ERD.svg)

### 3.1 Distributed Schema (`db/schema.sql`)

```sql
-- =============================================================================
-- Distributed Banking Transfer System Schema (CockroachDB v23.1)
-- Target database: defaultdb (compatible with template DATABASE_URL)
-- =============================================================================
-- Distributed Design Rationale:
-- 1. Random UUID Primary Keys (`gen_random_uuid()`):
--    Eliminates sequential write hotspots (common with SERIAL/IDENTITY keys)
--    so concurrent inserts distribute evenly across Raft ranges and nodes.
-- 2. Hash-Sharded Secondary Index (`USING HASH WITH (bucket_count = 6)`):
--    `transfers.created_at` is monotonically increasing; hash-sharding spreads
--    recent transfer index writes across 6 buckets (2 per node in a 3-node
--    cluster) rather than hammering a single range leaseholder.
-- 3. Indexed Foreign Keys (`from_account_id`, `to_account_id`):
--    Prevents full-table scans across distributed ranges during joins or
--    account-history queries.
-- 4. Idempotency Keys (`idempotency_key STRING UNIQUE`):
--    Ensures retries after serialization errors (40001), ambiguous commits
--    (40003), or connection failover never duplicate accounts or double-debit.
-- =============================================================================

CREATE TABLE IF NOT EXISTS accounts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key STRING UNIQUE,
    owner_name STRING NOT NULL CHECK (length(trim(owner_name)) > 0),
    balance DECIMAL(18, 2) NOT NULL CHECK (balance >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS transfers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key STRING UNIQUE NOT NULL,
    from_account_id UUID NOT NULL REFERENCES accounts(id),
    to_account_id UUID NOT NULL REFERENCES accounts(id),
    amount DECIMAL(18, 2) NOT NULL CHECK (amount > 0),
    status STRING NOT NULL DEFAULT 'completed' CHECK (status IN ('completed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account_id <> to_account_id),
    INDEX idx_transfers_from_account (from_account_id),
    INDEX idx_transfers_to_account (to_account_id),
    INDEX idx_transfers_created_at_hash (created_at DESC) USING HASH WITH (bucket_count = 6)
);
```

- **Random `UUID` Primary Keys (`gen_random_uuid()`):** Eliminates sequential write hotspots across Raft ranges.
- **Hash-Sharded Timestamp Index (`bucket_count = 6`):** Distributes `transfers(created_at DESC)` index writes evenly across 6 buckets (2 per node).
- **Indexed Foreign Keys & Check Constraints:** `idx_transfers_from_account` and `idx_transfers_to_account` prevent full-table scans, while `CHECK` constraints enforce non-negative balances, non-blank owner names, positive transfer amounts, and distinct source/destination accounts.

### 3.2 REST API Endpoints (`app/api.py`)

| Method & Path | Purpose | Key Behavior |
| --- | --- | --- |
| `GET /health` | Service & DB readiness | Queries `crdb_internal.node_id()` and `version()` via HAProxy + retry metrics |
| `POST /accounts` | Create account | Supports `Idempotency-Key` / client UUID with `ON CONFLICT DO NOTHING` |
| `GET /accounts` | List all accounts | Returns accounts sorted by `created_at` and exact `total_balance` |
| `GET /accounts/{account_id}` | Fetch account | Returns current balance & metadata |
| `POST /transfers` | Atomic transfer | Requires `Idempotency-Key`, deterministic `ORDER BY id FOR UPDATE` locks |
| `GET /transfers` | List recent transfers | Returns newest-first transfers (hash-sharded `created_at DESC`) |
| `GET /cluster/stats` | Cluster observability | Queries `crdb_internal.gossip_nodes`, ranges, statement stats & retry metrics |

---

## 4. Fault-Tolerant Transaction Handling

Implemented in `app/db.py` (`run_transaction`) and `app/api.py`:

1. **Retry on `40001` & `40003`:** `run_transaction()` catches `SerializationFailure` (`40001`), `StatementCompletionUnknown` (`40003`), `OperationalError`, and `InterfaceError`, retrying up to `max_retries=8` with full-jitter exponential backoff.
2. **Idempotent Transfers:** `POST /transfers` uses an insert-first `ON CONFLICT (idempotency_key) DO NOTHING` pattern before debiting/crediting accounts, preventing double-debits on client or network retries, and returns `409 Conflict` if the key is reused with mismatched parameters.
3. **Deterministic Lock Ordering:** Locking both accounts with `SELECT ... WHERE id IN (%s, %s) ORDER BY id FOR UPDATE` eliminates deadlocks and minimizes serialization contention.
4. **Connection Pool Failover:** `psycopg_pool.ConnectionPool` uses `max_lifetime=60` and `check=ConnectionPool.check_connection` over HAProxy so stale connections to a failed node are discarded transparently.

---

## 5. Load Testing & Multi-Node Utilization

### 5.1 Load Test Summary

| Test Phase | Succeeded / Requested | Throughput (req/s) | p50 Latency (ms) | p95 Latency (ms) | Notes |
| --- | --- | --- | --- | --- | --- |
| **Concurrent Account Insertions** | 50 / 50 | 283.35 | 57.21 | 103.91 | Parallel account creation |
| **Idempotency Burst (10x same key)** | Passed: `True` | — | — | — | 1 created, 9 replayed |
| **Concurrent Transfers + Hot Contention** | 240 / 240 | 85.85 | 120.55 | 696.55 | Includes hot-account contention |

### 5.2 Balance Conservation & Retry Metrics

| Metric | Observed Value |
| --- | --- |
| **Expected Total Balance** | `115000.00` |
| **Actual Total Balance** | `115000.00` |
| **Balance Conserved** | `True` |
| **Total Transactions Executed** | `307` |
| **Serialization Retries (`40001`)** | `19` |
| **Ambiguous Commit Retries (`40003`)** | `0` |
| **Connection Failover Retries** | `0` |

### 5.3 Multi-Node Utilization (Transfers by Serving CockroachDB Node)

| CockroachDB Node | Transfers Served | Share of Traffic |
| --- | --- | --- |
| Node 1 (`roach1`) | 79 | 32.9% |
| Node 2 (`roach2`) | 79 | 32.9% |
| Node 3 (`roach3`) | 82 | 34.2% |

### 5.4 HAProxy Backend Session & Traffic Distribution

| HAProxy Server | Status | Total SQL Sessions | Bytes In | Bytes Out |
| --- | --- | --- | --- | --- |
| `roach1` | UP | 15 | 165,218 | 194,646 |
| `roach2` | UP | 15 | 138,659 | 170,277 |
| `roach3` | UP | 16 | 167,340 | 192,391 |


---

## 6. Stress Test: Live Node Failure (`roach2` Down)

### 6.1 Failover Phase Breakdown (Target Node: `roach2`)

| Chaos Phase | Succeeded | Client Retries | Failed |
| --- | --- | --- | --- |
| **Before Failure** | 308 | 0 | 0 |
| **During `roach2` Down** | 1306 | 0 | 0 |
| **After Recovery** | 456 | 0 | 0 |

### 6.2 Continuity, Conservation & Server Failover Metrics

- **Operated Continuously While Node Down:** `True` (`0` unrecovered failures)
- **Balance Conservation:** Expected `125000.00`, Actual `125000.00`, Conserved `True`
- **Server Retry & Failover Engine (`app/db.py`):** `2390` total transactions, `37` serialization retries (`40001`), `4` connection failover retries, `0` exhausted failures


---

## 7. Verification & Offline Unit Test Suite

All transaction retry (`40001`, `40003`, connection loss), idempotency replay, mismatch conflict (`409`), deterministic lock ordering, and endpoint paths are verified offline in `tests/test_api_unit.py` (`pytest -v tests/test_api_unit.py`).

---

## 8. Observations & Conclusion

- **Strong Consistency Under Contention:** CockroachDB's `SERIALIZABLE` isolation combined with deterministic `ORDER BY id FOR UPDATE` locking and `40001` retry handling preserved 100% balance conservation across concurrent hot-account transfers.
- **High Availability:** Stopping `roach2` mid-workload caused zero unrecoverable failures; Raft maintained a 2/3 quorum on `roach1` and `roach3`, while HAProxy and `psycopg_pool` transparently rerouted traffic (`connection_failover_retries` recovered seamlessly).
- **Even Cluster Utilization:** Both API-level serving node distribution and HAProxy session/byte counters confirm balanced utilization across all three nodes (`roach1`, `roach2`, `roach3`).
