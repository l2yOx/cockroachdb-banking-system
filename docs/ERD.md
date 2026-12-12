# Entity-Relationship Diagram (ERD)

![Distributed Banking ERD](./ERD.svg)

## Mermaid Diagram

```mermaid
erDiagram
    ACCOUNTS ||--o{ TRANSFERS : "from_account_id (sends)"
    ACCOUNTS ||--o{ TRANSFERS : "to_account_id (receives)"

    ACCOUNTS {
        UUID id PK "DEFAULT gen_random_uuid()"
        STRING idempotency_key UK "Nullable unique key"
        STRING owner_name "NOT NULL"
        DECIMAL balance "DECIMAL(18,2) CHECK (balance >= 0)"
        TIMESTAMPTZ created_at "DEFAULT now()"
    }

    TRANSFERS {
        UUID id PK "DEFAULT gen_random_uuid()"
        STRING idempotency_key UK "NOT NULL"
        UUID from_account_id FK "REFERENCES accounts(id)"
        UUID to_account_id FK "REFERENCES accounts(id)"
        DECIMAL amount "DECIMAL(18,2) CHECK (amount > 0)"
        STRING status "DEFAULT 'completed'"
        TIMESTAMPTZ created_at "Hash-sharded index (6 buckets)"
    }
```

## Distributed Schema Design Rationale (CockroachDB v23.1)

1. **Random UUID Primary Keys (`gen_random_uuid()`)**: Avoids monotonic sequential hotspots (`SERIAL` / `IDENTITY`) so inserts scatter evenly across Raft ranges on all 3 nodes (`roach1`, `roach2`, `roach3`).
2. **Hash-Sharded Secondary Index on `transfers(created_at DESC)`**: Uses `USING HASH WITH (bucket_count = 6)` so time-ordered transfer queries stay fast without overloading a single range leaseholder on `created_at` writes.
3. **Indexed Foreign Keys**: `idx_transfers_from_account` and `idx_transfers_to_account` prevent distributed full-table scans when querying account histories or enforcing foreign keys.
4. **Idempotency Keys**: `idempotency_key STRING UNIQUE` guarantees that retries caused by serialization errors (`40001`), ambiguous commits (`40003`), or node failover never duplicate rows or double-debit accounts.
5. **Exact Monetary Types**: `DECIMAL(18, 2)` with `CHECK (balance >= 0)` and `CHECK (amount > 0)` prevents floating-point rounding drift and enforces balance invariants at the storage layer.
