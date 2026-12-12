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
