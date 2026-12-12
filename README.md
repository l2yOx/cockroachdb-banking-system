# Distributed Banking Transfer System (CockroachDB v23.1)

A fault-tolerant distributed banking transfer application built with **CockroachDB v23.1.28** (3-node Raft cluster), **HAProxy 3.4**, **FastAPI**, and **psycopg3**, aligned with the Distributed Database Systems final project specification and `LinlyBoi/dist-db-template`.

## Team Members

| Student Name | Student ID |
| --- | --- |
| لؤى محمد عبدالسلام عبده فرج | `23011429` |
| احمد سامى ذكى حسن | `22010020` |
| احمد محمد رمضان عبدالرحيم حسن | `20191478464` |
| عبدالرحمن حماده خيري السباعي | `23011314` |

## Architecture

```mermaid
flowchart LR
    Client["Client / Load & Chaos Tests (asyncio + httpx)"] --> API["FastAPI REST API (app/api.py)"]
    API --> Pool["psycopg3 ConnectionPool + Retries (app/db.py)"]
    Pool --> HAProxy["HAProxy 3.4 (SQL :26257 | Stats :8404)"]
    HAProxy --> R1["roach1 (v23.1.28, UI :8080)"]
    HAProxy --> R2["roach2 (v23.1.28, UI :8081)"]
    HAProxy --> R3["roach3 (v23.1.28, UI :8082)"]
```

## Key Features

- **3-Node CockroachDB v23.1 Cluster + HAProxy 3.4**: Survives 1 node failure while preserving 2/3 Raft quorum.
- **Distributed Schema Design (`db/schema.sql`)**:
  - Random `UUID` primary keys (`gen_random_uuid()`) to avoid sequential write hotspots.
  - Hash-sharded index (`USING HASH WITH (bucket_count = 6)`) on `transfers(created_at DESC)`.
  - Indexed foreign keys and `CHECK` constraints (`balance >= 0`, `amount > 0`, `from_account_id <> to_account_id`).
- **Transaction Resilience (`app/db.py`, `app/api.py`)**:
  - Automatic retries with full-jitter exponential backoff on `40001` (`SerializationFailure`), `40003` (`StatementCompletionUnknown`), and connection drops (`OperationalError` / `InterfaceError`).
  - Idempotent writes (`Idempotency-Key` + `ON CONFLICT DO NOTHING` insert-first pattern) on `POST /transfers` and `POST /accounts`.
  - Deterministic UUID row-lock ordering (`ORDER BY id FOR UPDATE`) to avoid deadlocks.

---

## Quickstart

### 1. Start the 3-Node Cluster & HAProxy

```bash
docker compose up -d
```

Wait ~10 seconds for `init` and node health checks, then apply the schema and seed data:

```bash
docker exec -i $(docker compose ps -q roach1) ./cockroach sql --insecure < db/schema.sql
docker exec -i $(docker compose ps -q roach1) ./cockroach sql --insecure < db/seed.sql
```

**Dashboards & Ports:**

- **HAProxy SQL Endpoint:** `postgresql://root@localhost:26257/defaultdb?sslmode=disable`
- **HAProxy Stats:** http://localhost:8404
- **CockroachDB Admin UIs:** http://localhost:8080 (`roach1`), http://localhost:8081 (`roach2`), http://localhost:8082 (`roach3`)

### 2. Install Python Dependencies & Run the API

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
pip install -r app/requirements.txt

uvicorn app.api:app --host 0.0.0.0 --port 8000
```

---

## API Endpoints

- `GET /health` — Connectivity check + serving CockroachDB node ID + retry metrics
- `POST /accounts` — Create account (supports `Idempotency-Key` header or client `id`)
- `GET /accounts` — List accounts and total system balance
- `GET /accounts/{id}` — Get account by UUID
- `POST /transfers` — Atomic, idempotent money transfer (requires `Idempotency-Key` header or `idempotency_key` field)
- `GET /transfers` — List recent transfers
- `GET /cluster/stats` — Live nodes, per-node statement executions, table ranges, and retry metrics

---

## Testing & Report Generation

### Offline Unit & Integration Tests (No Docker Required)

```bash
pytest -v tests/test_api_unit.py
```

### Live Load Test & Concurrent Insertions (Requires Running Cluster + API)

```bash
python tests/load_test.py --accounts 50 --transfers 200 --hot-transfers 40 --concurrency 20
```

### Live Node-Down Failover Stress Test (Requires Running Cluster + API)

```bash
python tests/chaos_node_down.py --node roach2
```

### Rebuild PDF Report (`docs/report.pdf`)

After running `load_test.py` and `chaos_node_down.py`, regenerate the report with live metrics:

```bash
python docs/build_report.py
```

---

## Deliverables Checklist

- [X] **Schema:** [db/schema.sql](db/schema.sql) & [db/seed.sql](db/seed.sql)
- [X] **ERD:** [docs/ERD.svg](docs/ERD.svg) & [docs/ERD.md](docs/ERD.md)
- [X] **Application & Tests:** [app/db.py](app/db.py), [app/api.py](app/api.py), [tests/load_test.py](tests/load_test.py), [tests/chaos_node_down.py](tests/chaos_node_down.py), [tests/test_api_unit.py](tests/test_api_unit.py)
- [X] **PDF Report:** [docs/report.pdf](docs/report.pdf) (generated from [docs/report.md](docs/report.md) / [docs/build_report.py](docs/build_report.py))


---

## Windows + WSL Guide (All Commands Inside WSL)

If you are running on **Windows with WSL2**, run all commands inside your **WSL** terminal so Docker, FastAPI, and the chaos tests share the same Linux environment and `localhost`.

### 1. Start Docker & the 3-Node Cluster
If you installed Docker Engine directly inside WSL, start the daemon first:
```bash
sudo service docker start
```
*(If you use **Docker Desktop** on Windows instead, make sure it is running with **Settings → Resources → WSL Integration** enabled for your distro.)*

Start the cluster and load the schema and seed data:
```bash
docker compose up -d
# Wait ~10 seconds for nodes to initialize, then:
docker exec -i $(docker compose ps -q roach1) ./cockroach sql --insecure < db/schema.sql
docker exec -i $(docker compose ps -q roach1) ./cockroach sql --insecure < db/seed.sql
```

### 2. Set Up `.venv_wsl` & Start FastAPI
Use a separate `.venv_wsl` so it doesn't conflict with a Windows `.venv`:
```bash
python3 -m venv .venv_wsl
source .venv_wsl/bin/activate
pip install -r app/requirements.txt

uvicorn app.api:app --host 0.0.0.0 --port 8000
```

### 3. Run Tests & Rebuild the Report (Second WSL Terminal)
Open a second WSL terminal in the project root:
```bash
source .venv_wsl/bin/activate
python3 tests/load_test.py --accounts 50 --transfers 200 --hot-transfers 40 --concurrency 20
python3 tests/chaos_node_down.py --node roach2
python3 docs/build_report.py
```

### 4. Opening Dashboards in Your Windows Browser
If `http://localhost:8080` or `http://localhost:8404` doesn't load in your Windows browser, get your WSL IP:
```bash
hostname -I
```
Use the first IP printed (e.g. `172.22.117.242`):
- **HAProxy Stats:** `http://<WSL_IP>:8404`
- **CockroachDB Admin UIs:** `http://<WSL_IP>:8080` (`roach1`), `:8081` (`roach2`), `:8082` (`roach3`)
- **FastAPI Swagger UI:** `http://<WSL_IP>:8000/docs`
