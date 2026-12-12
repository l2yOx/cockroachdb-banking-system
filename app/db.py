"""
Database access helpers for the Distributed Banking Transfer System.

Aligned with LinlyBoi/dist-db-template:
  - ConnectionPool pointing at HAProxy (so node failures are survivable)
  - run_transaction(): retries on serialization conflicts (40001),
    ambiguous commits (40003), and dropped connections / failover
  - Thread-safe retry and failover metrics for observability & reporting
"""
import logging
import os
import random
import threading
import time
from typing import Any, Callable, Dict, Optional, TypeVar

import psycopg
from psycopg import errors
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

logger = logging.getLogger("bank.db")

DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://root@localhost:26257/defaultdb?sslmode=disable",
)

# Short max_lifetime and a health check make the pool drop connections to a
# node that has died instead of handing them to application code, while also
# allowing connections to rebalance across recovered nodes via HAProxy.
pool = ConnectionPool(
    DSN,
    min_size=3,
    max_size=20,
    max_lifetime=60,
    check=ConnectionPool.check_connection,
    kwargs={"row_factory": dict_row},
    open=False,
)


def open_pool() -> None:
    """Open the global connection pool and wait until initial connections are ready."""
    pool.open(wait=True, timeout=30)


def close_pool() -> None:
    """Close the global connection pool gracefully."""
    pool.close()


# SQLSTATE 40001: serialization failure (CockroachDB asks client to retry).
# SQLSTATE 40003: statement completion unknown (ambiguous commit during node/network failure).
# Connection-level errors happen when a node dies mid-request.
RETRYABLE = (
    errors.SerializationFailure,
    errors.StatementCompletionUnknown,
    psycopg.OperationalError,
    psycopg.InterfaceError,
)

_metrics_lock = threading.Lock()
_metrics: Dict[str, int] = {
    "total_transactions": 0,
    "successful_transactions": 0,
    "serialization_retries": 0,
    "ambiguous_commit_retries": 0,
    "connection_failover_retries": 0,
    "exhausted_failures": 0,
}

T = TypeVar("T")


def get_retry_metrics() -> Dict[str, int]:
    """Return a snapshot of transaction retry and failover counters."""
    with _metrics_lock:
        return dict(_metrics)


def reset_retry_metrics() -> None:
    """Reset all transaction retry and failover counters to zero."""
    with _metrics_lock:
        for key in _metrics:
            _metrics[key] = 0


def _record_retry(exc: BaseException) -> None:
    """Increment the specific retry counter matching the exception type."""
    with _metrics_lock:
        if isinstance(exc, errors.SerializationFailure):
            _metrics["serialization_retries"] += 1
        elif isinstance(exc, errors.StatementCompletionUnknown):
            _metrics["ambiguous_commit_retries"] += 1
        else:
            _metrics["connection_failover_retries"] += 1


def run_transaction(
    fn: Callable[[Any], T],
    max_retries: int = 8,
    base_delay: float = 0.05,
    max_delay: float = 2.0,
    pool_override: Optional[Any] = None,
) -> T:
    """
    Run fn(conn) inside a transaction, retrying on retryable CockroachDB/connection errors.

    fn must be idempotent/safe to execute more than once: each attempt receives
    a fresh connection and transaction, and nothing from a failed attempt is kept.
    """
    active_pool = pool_override if pool_override is not None else pool
    with _metrics_lock:
        _metrics["total_transactions"] += 1

    attempt = 0
    while True:
        try:
            with active_pool.connection() as conn:
                with conn.transaction():
                    result = fn(conn)
                    with _metrics_lock:
                        _metrics["successful_transactions"] += 1
                    return result
        except RETRYABLE as exc:
            attempt += 1
            if attempt > max_retries:
                with _metrics_lock:
                    _metrics["exhausted_failures"] += 1
                raise
            _record_retry(exc)
            # Exponential backoff with full jitter
            delay = min(max_delay, base_delay * (2 ** attempt))
            time.sleep(random.uniform(0, delay))
            logger.warning(
                "[retry %d/%d] %s: %s",
                attempt,
                max_retries,
                type(exc).__name__,
                exc,
            )


if __name__ == "__main__":
    open_pool()
    try:
        row = run_transaction(lambda c: c.execute("SELECT version() AS version").fetchone())
        print(row)
    finally:
        close_pool()
