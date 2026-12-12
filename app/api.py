"""
FastAPI REST API for the Distributed Banking Transfer System.

Demonstrates:
  - Automatic transaction retries on serialization failures (40001)
  - Ambiguous commit recovery (40003) and HAProxy connection failover
  - Idempotent writes on POST /transfers and POST /accounts
  - Deterministic row-lock ordering to minimize deadlock/contention
  - Cluster utilization and range distribution inspection (/cluster/stats)
"""
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from fastapi import FastAPI, Header, HTTPException, Query, Response, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator, model_validator

from app.db import close_pool, get_retry_metrics, open_pool, run_transaction


# ---------------------------------------------------------------------------
# Domain Exceptions
# ---------------------------------------------------------------------------
class AccountNotFoundError(Exception):
    """Raised when a referenced account UUID does not exist."""


class InsufficientFundsError(Exception):
    """Raised when the source account lacks enough balance for a transfer."""


class IdempotencyConflictError(Exception):
    """Raised when an idempotency key is reused with different parameters."""


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
def _quantize_money(value: Decimal) -> Decimal:
    """Validate at most 2 decimal places and normalize to 2 decimal places."""
    if value.as_tuple().exponent < -2:
        raise ValueError("Monetary amount may have at most 2 decimal places")
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


class AccountCreate(BaseModel):
    owner_name: str = Field(..., min_length=1, max_length=120)
    initial_balance: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0.00"))
    id: Optional[UUID] = None
    idempotency_key: Optional[str] = Field(default=None, min_length=1, max_length=128)

    @field_validator("owner_name")
    @classmethod
    def validate_owner_name(cls, v: str) -> str:
        stripped = v.strip()
        if not stripped:
            raise ValueError("owner_name cannot be blank")
        return stripped

    @field_validator("initial_balance")
    @classmethod
    def validate_initial_balance(cls, v: Decimal) -> Decimal:
        return _quantize_money(v)


class AccountResponse(BaseModel):
    id: UUID
    owner_name: str
    balance: Decimal
    created_at: datetime
    idempotent_replay: bool = False


class AccountsListResponse(BaseModel):
    count: int
    total_balance: Decimal
    accounts: List[AccountResponse]


class TransferCreate(BaseModel):
    from_account_id: UUID
    to_account_id: UUID
    amount: Decimal = Field(..., gt=Decimal("0.00"))
    idempotency_key: Optional[str] = Field(default=None, min_length=1, max_length=128)

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: Decimal) -> Decimal:
        return _quantize_money(v)

    @model_validator(mode="after")
    def validate_distinct_accounts(self) -> "TransferCreate":
        if self.from_account_id == self.to_account_id:
            raise ValueError("from_account_id and to_account_id must be different")
        return self


class TransferResponse(BaseModel):
    id: UUID
    idempotency_key: str
    from_account_id: UUID
    to_account_id: UUID
    amount: Decimal
    status: str
    created_at: datetime
    served_by_node: Optional[int] = None
    idempotent_replay: bool = False


# ---------------------------------------------------------------------------
# FastAPI Lifespan & App
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_app: FastAPI):
    open_pool()
    try:
        yield
    finally:
        close_pool()


app = FastAPI(
    title="Distributed Banking Transfer API",
    description="CockroachDB v23.1 + HAProxy + psycopg3 distributed banking system",
    version="1.0.0",
    lifespan=lifespan,
)


def _extract_node_id(conn: Any) -> int:
    row = conn.execute("SELECT crdb_internal.node_id() AS node_id").fetchone()
    return int(row["node_id"]) if row and row.get("node_id") is not None else 0


def _build_account_response(row: Dict[str, Any], replay: bool = False) -> Dict[str, Any]:
    return {
        "id": str(row["id"]),
        "owner_name": row["owner_name"],
        "balance": str(_quantize_money(Decimal(str(row["balance"])))),
        "created_at": row["created_at"].isoformat() if isinstance(row["created_at"], datetime) else str(row["created_at"]),
        "idempotent_replay": replay,
    }


def _build_transfer_response(
    row: Dict[str, Any],
    node_id: Optional[int],
    replay: bool = False,
) -> Dict[str, Any]:
    return {
        "id": str(row["id"]),
        "idempotency_key": row["idempotency_key"],
        "from_account_id": str(row["from_account_id"]),
        "to_account_id": str(row["to_account_id"]),
        "amount": str(_quantize_money(Decimal(str(row["amount"])))),
        "status": row["status"],
        "created_at": row["created_at"].isoformat() if isinstance(row["created_at"], datetime) else str(row["created_at"]),
        "served_by_node": node_id,
        "idempotent_replay": replay,
    }


def _assert_transfer_matches(existing: Dict[str, Any], payload: TransferCreate) -> None:
    if (
        str(existing["from_account_id"]) != str(payload.from_account_id)
        or str(existing["to_account_id"]) != str(payload.to_account_id)
        or _quantize_money(Decimal(str(existing["amount"]))) != payload.amount
    ):
        raise IdempotencyConflictError(
            "Idempotency-Key was already used with different transfer parameters"
        )


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------
@app.get("/health")
def health_check() -> Dict[str, Any]:
    """Verify database connectivity and return the serving CockroachDB node."""
    def _query(conn: Any) -> Dict[str, Any]:
        row = conn.execute(
            "SELECT crdb_internal.node_id() AS node_id, version() AS version"
        ).fetchone()
        return {
            "status": "ok",
            "node_id": int(row["node_id"]),
            "version": row["version"],
        }

    info = run_transaction(_query)
    info["retry_metrics"] = get_retry_metrics()
    return info


@app.post("/accounts", status_code=status.HTTP_201_CREATED)
def create_account(
    payload: AccountCreate,
    idempotency_key_header: Optional[str] = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    """Create a new bank account idempotently using Idempotency-Key or client-generated id."""
    idem_key = (idempotency_key_header or payload.idempotency_key or "").strip() or None
    client_id = payload.id
    account_id = str(client_id or uuid4())

    def _create(conn: Any):
        if idem_key is not None:
            inserted = conn.execute(
                """
                INSERT INTO accounts (id, idempotency_key, owner_name, balance)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, idempotency_key, owner_name, balance, created_at
                """,
                (account_id, idem_key, payload.owner_name, payload.initial_balance),
            ).fetchone()
            if inserted is not None:
                return inserted, False

            existing = conn.execute(
                """
                SELECT id, idempotency_key, owner_name, balance, created_at
                FROM accounts
                WHERE idempotency_key = %s
                """,
                (idem_key,),
            ).fetchone()
            if existing is None:
                raise IdempotencyConflictError("Account id already exists with a different key")
            if (
                existing["owner_name"] != payload.owner_name
                or _quantize_money(Decimal(str(existing["balance"]))) != payload.initial_balance
            ):
                raise IdempotencyConflictError(
                    "Idempotency-Key was already used with different account parameters"
                )
            return existing, True

        if client_id is not None:
            inserted = conn.execute(
                """
                INSERT INTO accounts (id, idempotency_key, owner_name, balance)
                VALUES (%s, NULL, %s, %s)
                ON CONFLICT (id) DO NOTHING
                RETURNING id, idempotency_key, owner_name, balance, created_at
                """,
                (account_id, payload.owner_name, payload.initial_balance),
            ).fetchone()
            if inserted is not None:
                return inserted, False

            existing = conn.execute(
                """
                SELECT id, idempotency_key, owner_name, balance, created_at
                FROM accounts
                WHERE id = %s
                """,
                (account_id,),
            ).fetchone()
            return existing, True

        inserted = conn.execute(
            """
            INSERT INTO accounts (id, idempotency_key, owner_name, balance)
            VALUES (%s, NULL, %s, %s)
            RETURNING id, idempotency_key, owner_name, balance, created_at
            """,
            (account_id, payload.owner_name, payload.initial_balance),
        ).fetchone()
        return inserted, False

    try:
        row, replay = run_transaction(_create)
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    body = _build_account_response(row, replay=replay)
    code = status.HTTP_200_OK if replay else status.HTTP_201_CREATED
    return JSONResponse(status_code=code, content=body)


@app.get("/accounts", response_model=AccountsListResponse)
def list_accounts() -> Dict[str, Any]:
    """List all accounts and compute total system balance for conservation checks."""
    def _list(conn: Any) -> Dict[str, Any]:
        rows = conn.execute(
            "SELECT id, owner_name, balance, created_at FROM accounts ORDER BY created_at ASC"
        ).fetchall()
        total = sum((Decimal(str(r["balance"])) for r in rows), Decimal("0.00"))
        return {
            "count": len(rows),
            "total_balance": _quantize_money(total),
            "accounts": [
                {
                    "id": r["id"],
                    "owner_name": r["owner_name"],
                    "balance": _quantize_money(Decimal(str(r["balance"]))),
                    "created_at": r["created_at"],
                    "idempotent_replay": False,
                }
                for r in rows
            ],
        }

    return run_transaction(_list)


@app.get("/accounts/{account_id}", response_model=AccountResponse)
def get_account(account_id: UUID) -> Dict[str, Any]:
    """Fetch a single account by UUID."""
    def _get(conn: Any):
        return conn.execute(
            "SELECT id, owner_name, balance, created_at FROM accounts WHERE id = %s",
            (str(account_id),),
        ).fetchone()

    row = run_transaction(_get)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")
    return {
        "id": row["id"],
        "owner_name": row["owner_name"],
        "balance": _quantize_money(Decimal(str(row["balance"]))),
        "created_at": row["created_at"],
        "idempotent_replay": False,
    }


@app.get("/transfers")
def list_transfers(limit: int = Query(default=50, ge=1, le=500)) -> Dict[str, Any]:
    """Return recent transfers ordered newest-first."""
    def _list(conn: Any) -> List[Dict[str, Any]]:
        return conn.execute(
            """
            SELECT id, idempotency_key, from_account_id, to_account_id, amount, status, created_at
            FROM transfers
            ORDER BY created_at DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()

    rows = run_transaction(_list)
    return {
        "count": len(rows),
        "transfers": [_build_transfer_response(r, node_id=None, replay=False) for r in rows],
    }


@app.post("/transfers", status_code=status.HTTP_201_CREATED)
def create_transfer(
    payload: TransferCreate,
    idempotency_key_header: Optional[str] = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    """
    Execute an atomic, idempotent transfer between two accounts.

    Uses:
      1. Idempotency check & race-free insert-first ON CONFLICT DO NOTHING
      2. Deterministic UUID lock ordering (ORDER BY id FOR UPDATE)
      3. Automatic retry on 40001/40003/connection loss via run_transaction()
    """
    idem_key = (idempotency_key_header or payload.idempotency_key or "").strip()
    if not idem_key:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Idempotency-Key header or idempotency_key field is required",
        )

    from_id = str(payload.from_account_id)
    to_id = str(payload.to_account_id)

    def _transfer(conn: Any):
        node_id = _extract_node_id(conn)

        # Fast-path idempotency check before acquiring row locks
        existing = conn.execute(
            """
            SELECT id, idempotency_key, from_account_id, to_account_id, amount, status, created_at
            FROM transfers
            WHERE idempotency_key = %s
            """,
            (idem_key,),
        ).fetchone()
        if existing is not None:
            _assert_transfer_matches(existing, payload)
            return existing, node_id, True

        # Lock both accounts in deterministic UUID order to prevent deadlocks
        locked = conn.execute(
            """
            SELECT id, balance
            FROM accounts
            WHERE id IN (%s, %s)
            ORDER BY id
            FOR UPDATE
            """,
            (from_id, to_id),
        ).fetchall()
        balances = {str(r["id"]): Decimal(str(r["balance"])) for r in locked}

        if from_id not in balances:
            raise AccountNotFoundError(f"Source account {from_id} not found")
        if to_id not in balances:
            raise AccountNotFoundError(f"Destination account {to_id} not found")
        if balances[from_id] < payload.amount:
            raise InsufficientFundsError("Insufficient funds in source account")

        # Insert-first with ON CONFLICT DO NOTHING guarantees no double-debit
        # even under concurrent identical retries or ambiguous commits (40003).
        inserted = conn.execute(
            """
            INSERT INTO transfers (idempotency_key, from_account_id, to_account_id, amount, status)
            VALUES (%s, %s, %s, %s, 'completed')
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING id, idempotency_key, from_account_id, to_account_id, amount, status, created_at
            """,
            (idem_key, from_id, to_id, payload.amount),
        ).fetchone()

        if inserted is None:
            raced = conn.execute(
                """
                SELECT id, idempotency_key, from_account_id, to_account_id, amount, status, created_at
                FROM transfers
                WHERE idempotency_key = %s
                """,
                (idem_key,),
            ).fetchone()
            _assert_transfer_matches(raced, payload)
            return raced, node_id, True

        conn.execute(
            "UPDATE accounts SET balance = balance - %s WHERE id = %s",
            (payload.amount, from_id),
        )
        conn.execute(
            "UPDATE accounts SET balance = balance + %s WHERE id = %s",
            (payload.amount, to_id),
        )
        return inserted, node_id, False

    try:
        row, node_id, replay = run_transaction(_transfer)
    except AccountNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except InsufficientFundsError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    body = _build_transfer_response(row, node_id=node_id, replay=replay)
    code = status.HTTP_200_OK if replay else status.HTTP_201_CREATED
    return JSONResponse(status_code=code, content=body)


@app.get("/cluster/stats")
def cluster_stats() -> Dict[str, Any]:
    """Return node status, per-node statement execution counts, range distribution, and retry metrics."""
    def _stats(conn: Any) -> Dict[str, Any]:
        serving_node = _extract_node_id(conn)
        nodes = conn.execute(
            """
            SELECT node_id, address, sql_address, started_at, is_live
            FROM crdb_internal.gossip_nodes
            ORDER BY node_id
            """
        ).fetchall()
        stmt_stats = conn.execute(
            """
            SELECT node_id, COALESCE(SUM(count), 0) AS total_executions
            FROM crdb_internal.node_statement_statistics
            WHERE database_name = current_database()
            GROUP BY node_id
            ORDER BY node_id
            """
        ).fetchall()
        account_ranges = conn.execute("SHOW RANGES FROM TABLE accounts").fetchall()
        transfer_ranges = conn.execute("SHOW RANGES FROM TABLE transfers").fetchall()
        return {
            "serving_node": serving_node,
            "nodes": nodes,
            "statement_executions_by_node": stmt_stats,
            "accounts_range_count": len(account_ranges),
            "transfers_range_count": len(transfer_ranges),
            "accounts_ranges": account_ranges,
            "transfers_ranges": transfer_ranges,
        }

    stats = run_transaction(_stats)
    stats["retry_metrics"] = get_retry_metrics()
    return stats
