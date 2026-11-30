"""Real PostgreSQL 16 chaos script: reproduces FOR UPDATE row-lock contention & idle-in-transaction.

Connects as a dedicated non-superuser role (`target_order_user`) with
`application_name='target_order_svc'` on an isolated table (`chaos_pg_lock_orders`)
so the AIOps control plane can safely detect and terminate ONLY whitelisted sessions.

Usage:
    python scripts/chaos_pg_lock.py --duration 30
    python scripts/chaos_pg_lock.py --cleanup
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
from urllib.parse import urlparse

import asyncpg

TARGET_APP_NAME = "target_order_svc"
TARGET_ROLE = "target_order_user"
TARGET_PASSWORD = "target_order_pwd_82"
CHAOS_TABLE = "chaos_pg_lock_orders"


def _parse_pg_url(raw_url: str) -> dict[str, object]:
    cleaned = raw_url.replace("postgresql+asyncpg://", "postgresql://")
    parsed = urlparse(cleaned)
    return {
        "host": parsed.hostname or "127.0.0.1",
        "port": parsed.port or 5436,
        "user": parsed.username or "aiops",
        "password": parsed.password or "aiops_dev_pwd",
        "database": (parsed.path or "/aiops_mesh").lstrip("/") or "aiops_mesh",
    }


async def ensure_chaos_prerequisites(admin_params: dict[str, object]) -> None:
    """Provision non-superuser role `target_order_user` and isolated chaos table."""
    conn = await asyncpg.connect(**admin_params)
    try:
        role_exists = await conn.fetchval(
            "SELECT 1 FROM pg_roles WHERE rolname = $1", TARGET_ROLE
        )
        if not role_exists:
            await conn.execute(
                f"CREATE ROLE {TARGET_ROLE} WITH LOGIN PASSWORD '{TARGET_PASSWORD}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
            )
        await conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {CHAOS_TABLE} (
                id INT PRIMARY KEY,
                order_no TEXT NOT NULL,
                status TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        await conn.execute(
            f"""
            INSERT INTO {CHAOS_TABLE} (id, order_no, status)
            VALUES (1, 'ORD-CHAOS-001', 'PENDING')
            ON CONFLICT (id) DO UPDATE SET status = 'PENDING', updated_at = now()
            """
        )
        await conn.execute(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {CHAOS_TABLE} TO {TARGET_ROLE}"
        )
    finally:
        await conn.close()


async def cleanup_chaos(admin_params: dict[str, object]) -> None:
    """Terminate any lingering `target_order_svc` sessions and reset the chaos table."""
    conn = await asyncpg.connect(**admin_params)
    try:
        pids = await conn.fetch(
            """
            SELECT pid FROM pg_stat_activity
            WHERE application_name = $1 AND pid <> pg_backend_pid()
            """,
            TARGET_APP_NAME,
        )
        for row in pids:
            await conn.execute("SELECT pg_terminate_backend($1)", row["pid"])
        await conn.execute(f"DROP TABLE IF EXISTS {CHAOS_TABLE}")
        print(f"[chaos_pg_lock] Cleaned up {len(pids)} session(s) and dropped {CHAOS_TABLE}.")
    finally:
        await conn.close()


async def run_chaos(raw_url: str, duration: float) -> None:
    admin_params = _parse_pg_url(raw_url)
    await ensure_chaos_prerequisites(admin_params)

    target_params = {
        **admin_params,
        "user": TARGET_ROLE,
        "password": TARGET_PASSWORD,
        "server_settings": {"application_name": TARGET_APP_NAME},
    }

    blocker = await asyncpg.connect(**target_params)
    waiter = await asyncpg.connect(**target_params)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        blocker_pid = await blocker.fetchval("SELECT pg_backend_pid()")
        waiter_pid = await waiter.fetchval("SELECT pg_backend_pid()")

        # 1. Blocker acquires exclusive row lock and stays `idle in transaction`.
        await blocker.execute("BEGIN")
        await blocker.fetchrow(f"SELECT * FROM {CHAOS_TABLE} WHERE id = 1 FOR UPDATE")
        print(
            f"[chaos_pg_lock] Blocker PID={blocker_pid} (app={TARGET_APP_NAME}, role={TARGET_ROLE}) "
            f"holding FOR UPDATE row lock (idle in transaction)."
        )

        # 2. Waiter attempts to update the same row and blocks waiting on Blocker.
        async def _run_waiter() -> None:
            try:
                await waiter.execute("BEGIN")
                await waiter.execute(
                    f"UPDATE {CHAOS_TABLE} SET status = 'PAID', updated_at = now() WHERE id = 1"
                )
                await waiter.execute("COMMIT")
                print(f"[chaos_pg_lock] Waiter PID={waiter_pid} unblocked and committed!")
            except Exception as exc:
                print(f"[chaos_pg_lock] Waiter PID={waiter_pid} exited: {exc}")

        waiter_task = asyncio.create_task(_run_waiter())
        await asyncio.sleep(0.3)
        print(
            f"[chaos_pg_lock] Waiter PID={waiter_pid} is now blocked on Blocker PID={blocker_pid}. "
            f"Holding for up to {duration:.0f}s (or until remediated)..."
        )

        try:
            await asyncio.wait_for(
                asyncio.gather(waiter_task, return_exceptions=True),
                timeout=duration,
            )
        except TimeoutError:
            print(f"[chaos_pg_lock] Duration ({duration:.0f}s) elapsed; releasing locks...")
    finally:
        for conn in (blocker, waiter):
            if not conn.is_closed():
                try:
                    await conn.execute("ROLLBACK")
                except Exception:
                    pass
                await conn.close()
        print("[chaos_pg_lock] Connections closed cleanly.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Real PG16 FOR UPDATE row-lock chaos generator")
    parser.add_argument(
        "--database-url",
        default=os.environ.get(
            "DATABASE_URL", "postgresql+asyncpg://aiops:aiops_dev_pwd@127.0.0.1:5436/aiops_mesh"
        ),
        help="PostgreSQL connection URL",
    )
    parser.add_argument("--duration", type=float, default=30.0, help="Seconds to hold row lock")
    parser.add_argument("--cleanup", action="store_true", help="Terminate target sessions and drop table")
    args = parser.parse_args()

    if args.cleanup:
        asyncio.run(cleanup_chaos(_parse_pg_url(args.database_url)))
    else:
        asyncio.run(run_chaos(args.database_url, args.duration))


if __name__ == "__main__":
    main()
