"""Configure logical replication on a source database; never resets a slot."""
import os
import sys
from pathlib import Path

from psycopg import sql
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.ingestion.extract_postgres import get_connection

load_dotenv(ROOT / ".env", override=False, interpolate=False)


def main():
    user = os.environ.get("CDC_PGUSER", "finflow_cdc")
    password = os.environ.get("CDC_PGPASSWORD")
    if not password or user == os.environ.get("PGUSER"):
        raise SystemExit("Set a separate CDC_PGUSER and CDC_PGPASSWORD.")
    with get_connection() as conn:
        if conn.execute("SHOW wal_level").fetchone()[0] != "logical":
            raise RuntimeError("PostgreSQL must have wal_level=logical.")
        exists = conn.execute(
            "SELECT 1 FROM pg_roles WHERE rolname=%s", (user,)
        ).fetchone()
        command = "ALTER ROLE {} WITH LOGIN REPLICATION PASSWORD {}" if exists else "CREATE ROLE {} WITH LOGIN REPLICATION PASSWORD {}"
        # Literals are escaped; credentials are never printed.
        conn.execute(sql.SQL(command).format(sql.Identifier(user), sql.Literal(password)))
        conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
            sql.Identifier(os.environ["PGDATABASE"]), sql.Identifier(user)))
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA sparkov_source TO {}").format(sql.Identifier(user)))
        conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA sparkov_source TO {}").format(sql.Identifier(user)))
        conn.execute((ROOT / "sql/02_configure_cdc.sql").read_text())
    print("Publication and replication login configured; existing slots preserved.")


if __name__ == "__main__":
    main()
