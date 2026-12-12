-- =============================================================================
-- Idempotent Sample Seed Data for Distributed Banking Transfer System
-- Safe to run multiple times without creating duplicate accounts.
-- =============================================================================

INSERT INTO accounts (id, idempotency_key, owner_name, balance)
VALUES
    ('11111111-1111-4111-8111-111111111111', 'seed-alice',   'Alice',   1000.00),
    ('22222222-2222-4222-8222-222222222222', 'seed-bob',     'Bob',     1000.00),
    ('33333333-3333-4333-8333-333333333333', 'seed-charlie', 'Charlie', 1000.00),
    ('44444444-4444-4444-8444-444444444444', 'seed-diana',   'Diana',   1000.00),
    ('55555555-5555-4555-8555-555555555555', 'seed-eve',     'Eve',     1000.00)
ON CONFLICT (id) DO NOTHING;
